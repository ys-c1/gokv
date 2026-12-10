package engine

import (
	"container/heap"
	"os"
	"path/filepath"
	"time"
)

// ExportOpts 控制导出行为。
type ExportOpts struct {
	// PauseEvery/Pause 仅用于故障注入演示：每处理 N 条记录停顿一次，
	// 用于在并发写入下暴露“边导边读当前值”的位点漂移问题。
	PauseEvery int
	Pause      time.Duration
}

// ExportResult 描述一次导出。
type ExportResult struct {
	Path    string
	LSN     uint64
	Records int
	Bytes   int64
	Sources int
}

// Export 把当前位点的快照导出为按键有序的段格式文件。
//
// 一致性：先钉住位点并取不可变的内存表/段视图，所有来源只保留
// LSN<=位点 的版本，每个键取位点处的最新版本，墓碑不导出。导出期间
// 的并发写入只影响更晚的位点，不会改变本次结果。
//
// 资源：每个来源只有一段顺序读缓冲，归并只用一个小顶堆；记录流式写出，
// 内存与数据规模无关，耗时为 O(N log S)。
func (db *DB) Export(path string, opts ExportOpts) (*ExportResult, error) {
	snap, err := db.Snapshot()
	if err != nil {
		return nil, err
	}
	defer snap.Close()
	return db.exportSnapshot(snap, path, opts)
}

// exportSnapshot 导出指定快照；调用方保留快照所有权。
func (db *DB) exportSnapshot(snap *Snapshot, path string, opts ExportOpts) (*ExportResult, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return nil, err
	}
	tmp := path + ".tmp"
	sw, err := newSegWriter(tmp)
	if err != nil {
		return nil, err
	}
	res := &ExportResult{Path: path, LSN: snap.lsn}
	write := func(r Record) error {
		if err := sw.add(r); err != nil {
			return err
		}
		res.Records++
		res.Bytes += int64(recHeaderLen + len(r.Key) + len(r.Val))
		return nil
	}
	processed := 0
	err = snap.stream(write, func() {
		processed++
		if opts.PauseEvery > 0 && opts.Pause > 0 && processed%opts.PauseEvery == 0 {
			time.Sleep(opts.Pause)
		}
	})
	if err != nil {
		sw.abort()
		return nil, err
	}
	if err := sw.finish(); err != nil {
		sw.abort()
		return nil, err
	}
	if err := os.Rename(tmp, path); err != nil {
		os.Remove(tmp)
		return nil, err
	}
	res.Sources = snap.sourcesCount()
	return res, nil
}

// stream 按 (key,lsn) 归并所有来源，把每个键在位点处的最新版本
// （墓碑除外）交给 emit。tick 在每条被处理的版本后调用。
func (s *Snapshot) stream(emit func(Record) error, tick func()) error {
	s.db.sg.RLock()
	flushErr := s.db.flushErr
	s.db.sg.RUnlock()
	if flushErr != nil {
		return flushErr
	}
	// 来源各建一次迭代器：既用于归并，也用于统一检查读错误
	// （点查/导出绝不能把损坏的段静默当成年到头）。
	srcs := s.newSources()
	defer func() {
		for _, src := range srcs {
			if ss, ok := src.(*segSource); ok {
				ss.it.close()
			}
		}
	}()
	h := &recHeap{}
	for i, src := range srcs {
		if src.ok() {
			*src.orderPtr() = i
			heap.Push(h, src)
		}
	}
	var curKey string
	var last Record
	have := false
	var lastLSN uint64
	flush := func() error {
		if have && !last.Del {
			return emit(last)
		}
		return nil
	}
	for h.Len() > 0 {
		if err := sourceErr(srcs); err != nil {
			return err
		}
		top := (*h)[0]
		r := top.cur()
		// 同键同 lsn 的重复版本（刷盘后 WAL 重放边界可能出现）只取其一。
		if !have || r.Key != curKey {
			if err := flush(); err != nil {
				return err
			}
			curKey = r.Key
			have = false
		}
		if !have || r.LSN >= lastLSN {
			last = r
			lastLSN = r.LSN
			have = true
		}
		top.advance()
		if top.ok() {
			heap.Fix(h, 0)
		} else {
			heap.Pop(h)
		}
		if tick != nil {
			tick()
		}
	}
	if err := sourceErr(srcs); err != nil {
		return err
	}
	return flush()
}

// sourceErr 返回任何来源在顺序读取中遇到的错误。归并堆只会在来源被
// 弹出后不再读取它，因此需要在主循环与结束时都检查一次。
func sourceErr(srcs []streamSource) error {
	for _, src := range srcs {
		if ss, ok := src.(*segSource); ok && ss.it.err != nil {
			return ss.it.err
		}
	}
	return nil
}

// --- 来源统一为 (key,lsn) 递增的流 ---

type streamSource interface {
	ok() bool
	cur() Record
	advance()
	orderPtr() *int
}

func (s *Snapshot) newSources() []streamSource {
	var out []streamSource
	if s.mem != nil && s.mem.len() > 0 {
		out = append(out, newMemSource(s.mem, s.lsn))
	}
	if s.imm != nil && s.imm.len() > 0 {
		out = append(out, newMemSource(s.imm, s.lsn))
	}
	for _, seg := range s.segs {
		if seg.count > 0 {
			out = append(out, newSegSource(seg, s.lsn))
		}
	}
	return out
}

func (s *Snapshot) sourcesCount() int {
	n := 0
	if s.mem != nil && s.mem.len() > 0 {
		n++
	}
	if s.imm != nil && s.imm.len() > 0 {
		n++
	}
	for _, seg := range s.segs {
		if seg.count > 0 {
			n++
		}
	}
	return n
}

type memSource struct {
	snap   *memSnapshot
	maxLSN uint64
	ei     int
	vi     int
	curR   Record
	valid  bool
	ord    int
}

func newMemSource(m *memSnapshot, maxLSN uint64) *memSource {
	s := &memSource{snap: m, maxLSN: maxLSN}
	s.advance()
	return s
}

func (m *memSource) orderPtr() *int { return &m.ord }
func (m *memSource) ok() bool       { return m.valid }
func (m *memSource) cur() Record    { return m.curR }

func (m *memSource) advance() {
	for {
		if m.ei >= len(m.snap.entries) {
			m.valid = false
			return
		}
		e := &m.snap.entries[m.ei]
		if m.vi >= len(e.vers) {
			m.ei++
			m.vi = 0
			continue
		}
		v := e.vers[m.vi]
		m.vi++
		if v.lsn > m.maxLSN {
			continue
		}
		m.curR = Record{Key: e.key, LSN: v.lsn, Del: v.del, Val: v.val}
		m.valid = true
		return
	}
}

type segSource struct {
	it     *segIter
	maxLSN uint64
	curR   Record
	valid  bool
	ord    int
	err    error // 段内读取错误，必须让导出失败而不是静默截断
}

func newSegSource(seg *segment, maxLSN uint64) *segSource {
	s := &segSource{it: seg.newIter(), maxLSN: maxLSN}
	s.advance()
	return s
}

func (s *segSource) orderPtr() *int { return &s.ord }
func (s *segSource) ok() bool       { return s.valid }
func (s *segSource) cur() Record    { return s.curR }

func (s *segSource) advance() {
	for {
		r, ok, err := s.it.current()
		if err != nil {
			s.err = err
			s.valid = false
			return
		}
		if !ok {
			s.valid = false
			return
		}
		s.it.next()
		if r.LSN <= s.maxLSN {
			s.curR = r
			s.valid = true
			return
		}
	}
}

type recHeap []streamSource

func (h recHeap) Len() int { return len(h) }
func (h recHeap) Less(i, j int) bool {
	a, b := h[i].cur(), h[j].cur()
	if a.Key != b.Key {
		return a.Key < b.Key
	}
	if a.LSN != b.LSN {
		return a.LSN < b.LSN
	}
	return *h[i].orderPtr() < *h[j].orderPtr()
}
func (h recHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }
func (h *recHeap) Push(x any)   { *h = append(*h, x.(streamSource)) }
func (h *recHeap) Pop() any {
	old := *h
	n := len(old)
	x := old[n-1]
	*h = old[:n-1]
	return x
}
