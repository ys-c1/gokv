package engine

import (
	"container/heap"
	"os"
	"path/filepath"
)

// 压缩把全部现有段归并成一个新段，只保留每个 key 在“最小存活快照位点
// 之前最近的版本”与“该位点之后的所有版本”。这样：
//   - 仍在存活的快照总能找到正确的基线版本；
//   - 段数始终有界，长期写入不会让点查线性变慢；
//   - 归并且流式，内存占用与数据量无关。
func (db *DB) compactAll() error {
	db.sg.Lock()
	segs := make([]*segment, len(db.segments))
	copy(segs, db.segments)
	for _, s := range segs {
		if !s.acquire() {
			db.sg.Unlock()
			return nil
		}
	}
	// 与 Snapshot/SnapshotAt 在同一把写锁里取 oldest 并发布 pin：
	// 若在锁外读 oldest，一个刚创建、位点更早的快照可能被本轮压缩
	// 回收掉它需要的基线版本。这里只读取，不创建快照。
	oldest := db.pins.OldestLSN()
	if db.opts.NoHistory {
		oldest = -1
	}
	n := db.nextSeg
	db.nextSeg++
	dir := db.opts.Dir
	db.sg.Unlock()

	releaseAll := func() {
		for _, s := range segs {
			s.release()
		}
	}

	if len(segs) == 0 {
		releaseAll()
		return nil
	}
	if len(segs) == 1 {
		// 单个段仍可能有旧版本可回收，交给 gcSingle。
		defer releaseAll()
		return db.gcSingle(segs[0], oldest)
	}

	tmp := filepath.Join(dir, "tmp.compact")
	w, err := newSegWriter(tmp)
	if err != nil {
		releaseAll()
		return err
	}
	merged, err := db.mergeSegments(segs, oldest, w)
	if err != nil {
		w.abort()
		releaseAll()
		return err
	}
	if err := w.finish(); err != nil {
		w.abort()
		releaseAll()
		return err
	}
	final := segPath(dir, n)
	if err := os.Rename(tmp, final); err != nil {
		os.Remove(tmp)
		releaseAll()
		return err
	}
	newSeg, err := openSegment(final)
	if err != nil {
		releaseAll()
		return err
	}

	db.sg.Lock()
	// 只移除仍然在版本里的旧段；如果期间又有刷盘加入，保留新段。
	keep := make([]*segment, 0, len(db.segments))
	mergedSet := map[*segment]bool{}
	for _, s := range segs {
		mergedSet[s] = true
	}
	removed := make([]*segment, 0, len(segs))
	for _, s := range db.segments {
		if mergedSet[s] {
			removed = append(removed, s)
			continue
		}
		keep = append(keep, s)
	}
	keep = append(keep, newSeg)
	db.segments = keep
	names := db.segmentNamesLocked()
	db.stats.Compactions++
	db.sg.Unlock()

	for _, s := range removed {
		s.markGone()
	}
	releaseAll()

	if err := db.writeManifest(names); err != nil {
		return err
	}
	for _, s := range removed {
		os.Remove(s.path)
	}
	_ = merged
	return nil
}

// gcSingle 在只有一个段时，把可回收的旧版本重写掉。
func (db *DB) gcSingle(s *segment, oldest int) error {
	if db.opts.NoHistory {
		oldest = -1
	}
	db.sg.Lock()
	n := db.nextSeg
	db.nextSeg++
	dir := db.opts.Dir
	db.sg.Unlock()
	tmp := filepath.Join(dir, "tmp.gc")
	w, err := newSegWriter(tmp)
	if err != nil {
		return err
	}
	if err := filterSegment(s, oldest, w.add); err != nil {
		w.abort()
		return err
	}
	if err := w.finish(); err != nil {
		w.abort()
		return err
	}
	if w.count == s.count {
		// 没有任何版本被回收，保留原段避免无谓重写。
		os.Remove(tmp)
		return nil
	}
	final := segPath(dir, n)
	if err := os.Rename(tmp, final); err != nil {
		os.Remove(tmp)
		return err
	}
	newSeg, err := openSegment(final)
	if err != nil {
		return err
	}
	db.sg.Lock()
	keep := make([]*segment, 0, len(db.segments)+1)
	for _, x := range db.segments {
		if x != s {
			keep = append(keep, x)
		}
	}
	keep = append(keep, newSeg)
	db.segments = keep
	names := db.segmentNamesLocked()
	db.stats.Compactions++
	db.sg.Unlock()
	s.markGone()
	if err := db.writeManifest(names); err != nil {
		return err
	}
	os.Remove(s.path)
	return nil
}

// filterSegment 流式过滤单个段的版本，策略见 pruneVersions。
func filterSegment(s *segment, oldest int, emit func(Record) error) error {
	it := s.newIter()
	var curKey string
	var vers []Record
	started := false
	flush := func() error {
		if !started {
			return nil
		}
		kept := pruneVersions(vers, oldest)
		for _, r := range kept {
			if err := emit(r); err != nil {
				return err
			}
		}
		return nil
	}
	for {
		r, ok, err := it.current()
		if err != nil {
			return err
		}
		if !ok {
			break
		}
		if !started || r.Key != curKey {
			if err := flush(); err != nil {
				return err
			}
			curKey = r.Key
			vers = vers[:0]
			started = true
		}
		vers = append(vers, r)
		it.next()
	}
	return flush()
}

// pruneVersions 返回需要保留的版本：
//   - 若没有快照钉住（oldest<0），每个键只留最新一条；
//   - 否则保留 lsn>=oldest 的全部版本，外加 lsn<oldest 的最新一条作为基线。
//
// 版本切片按 lsn 递增，因此基线是第一个 lsn>=oldest 版本的前一条。
func pruneVersions(vers []Record, oldest int) []Record {
	if len(vers) == 0 {
		return nil
	}
	last := len(vers) - 1
	if oldest < 0 {
		return vers[last:]
	}
	cut := -1
	for i := last; i >= 0; i-- {
		if vers[i].LSN < uint64(oldest) {
			cut = i
			break
		}
	}
	if cut < 0 || cut == last {
		return vers
	}
	return vers[cut:]
}

// mergeSegments 多路流式归并多个段，并按 pruneVersions 回收版本。
func (db *DB) mergeSegments(segs []*segment, oldest int, w *segWriter) (int, error) {
	h := make(segHeap, 0, len(segs))
	for _, s := range segs {
		it := s.newIter()
		r, ok, err := it.current()
		if err != nil {
			return 0, err
		}
		if !ok {
			continue
		}
		h = append(h, &heapItem{rec: r, it: it})
	}
	heap.Init(&h)
	written := 0
	var curKey string
	var vers []Record
	started := false
	seen := map[uint64]bool{} // 同键同 lsn 来自多个段的重复版本只保留一份
	flush := func() error {
		if !started {
			return nil
		}
		for _, r := range pruneVersions(vers, oldest) {
			if err := w.add(r); err != nil {
				return err
			}
			written++
		}
		return nil
	}
	for h.Len() > 0 {
		top := h[0]
		r := top.rec
		top.it.next()
		next, ok, err := top.it.current()
		if err != nil {
			return written, err
		}
		if ok {
			top.rec = next
			heap.Fix(&h, 0)
		} else {
			heap.Pop(&h)
		}
		if !started || r.Key != curKey {
			if err := flush(); err != nil {
				return written, err
			}
			curKey = r.Key
			vers = vers[:0]
			started = true
			clear(seen)
		}
		if !seen[r.LSN] {
			seen[r.LSN] = true
			vers = append(vers, r)
		}
	}
	return written, flush()
}

type heapItem struct {
	rec Record
	it  *segIter
}

type segHeap []*heapItem

func (h segHeap) Len() int { return len(h) }
func (h segHeap) Less(i, j int) bool {
	if h[i].rec.Key != h[j].rec.Key {
		return h[i].rec.Key < h[j].rec.Key
	}
	return h[i].rec.LSN < h[j].rec.LSN
}
func (h segHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }
func (h *segHeap) Push(x any)   { *h = append(*h, x.(*heapItem)) }
func (h *segHeap) Pop() any {
	old := *h
	n := len(old)
	x := old[n-1]
	*h = old[:n-1]
	return x
}
