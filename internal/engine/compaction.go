package engine

import (
	"container/heap"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"gokv/internal/manifest"
	"gokv/internal/sstable"
)

// heapItem 是 k 路归并堆中的一个当前记录。
type heapItem struct {
	rec sstable.Record
	src int
}

type mergeHeap []heapItem

func (h mergeHeap) Len() int { return len(h) }
func (h mergeHeap) Less(i, j int) bool {
	if h[i].rec.Key != h[j].rec.Key {
		return h[i].rec.Key < h[j].rec.Key
	}
	return h[i].rec.Seq > h[j].rec.Seq
}
func (h mergeHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }
func (h *mergeHeap) Push(x any)   { *h = append(*h, x.(heapItem)) }
func (h *mergeHeap) Pop() any {
	old := *h
	n := len(old)
	x := old[n-1]
	old[n-1] = heapItem{}
	*h = old[:n-1]
	return x
}

// outputFile 管理一个正在写出的整理输出分片（先写 .tmp，全部归并完成后再统一 rename）。
type outputFile struct {
	id        uint64
	tmpPath   string
	finalPath string
	f         *os.File
	sink      *pacedSink
	w         *sstable.V2Writer
	written   int64
	minKey    string
	maxKey    string
	records   uint64
	maxSeq    uint64
}

func (o *outputFile) closeTmp() (*FileMeta, error) {
	if err := o.w.Finish(); err != nil {
		return nil, err
	}
	if err := o.f.Sync(); err != nil {
		return nil, err
	}
	if err := o.f.Close(); err != nil {
		return nil, err
	}
	st, err := os.Stat(o.tmpPath)
	if err != nil {
		return nil, err
	}
	return &FileMeta{
		ID: o.id, Level: 1, Path: o.finalPath,
		MinKey: o.minKey, MaxKey: o.maxKey, Records: o.records,
		Bytes: st.Size(), MaxSeq: o.maxSeq,
	}, nil
}

// CompactOnce 执行一次后台整理：
//  1. 选择全部 L0 与其键区间重叠的 L1（重叠感知，避免无关文件重写）；
//  2. 单 L0 且无重叠 L1 时直接提升层级（仅清单元数据变更，零数据重写）；
//  3. 否则分块流式 k 路归并，同键取最大 Seq，底层丢弃墓碑；
//  4. 输出经限流器/自适应节拍小块写出到 .tmp；
//  5. 全部输出落盘并 rename 后，用一条清单 Compact 编辑原子提交；
//  6. 提交后删除输入文件；任何一步被强杀，重启按清单+孤儿回收恢复。
func (db *DB) CompactOnce(ctx context.Context) (*CompactReport, error) {
	db.compMu.Lock()
	defer db.compMu.Unlock()
	if db.closed.Load() {
		return nil, errClosed
	}
	start := time.Now()
	waitStart := db.pacer.waitNs.Load()
	chunkStart := db.pacer.chunks.Load()
	rep := &CompactReport{}

	db.pointerMu.RLock()
	ver := db.ver
	db.pointerMu.RUnlock()
	if len(ver.L0) == 0 {
		rep.Noop = true
		rep.Duration = time.Since(start)
		return rep, nil
	}

	// --- 选层：全部 L0 + 与任一 L0 区间重叠的 L1 ---
	chosen := map[uint64]*FileMeta{}
	for _, f := range ver.L0 {
		chosen[f.ID] = f
	}
	for _, l0 := range ver.L0 {
		for _, l1 := range ver.L1 {
			if rangesOverlap(l0, l1) {
				chosen[l1.ID] = l1
			}
		}
	}
	inputs := make([]*FileMeta, 0, len(chosen))
	for _, f := range chosen {
		inputs = append(inputs, f)
	}
	sortFileMetaByID(inputs)
	rep.Inputs = make([]uint64, 0, len(inputs))
	for _, f := range inputs {
		rep.Inputs = append(rep.Inputs, f.ID)
		rep.InputBytes += f.Bytes
	}

	// --- 提升：只有一个 L0 且没有卷入任何 L1，无需重写数据 ---
	if len(inputs) == 1 && inputs[0].Level == 0 {
		promoted := *inputs[0]
		promoted.Level = 1
		edit := manifest.Edit{
			Kind:    manifest.KindCompact,
			Inputs:  []uint64{promoted.ID},
			Outputs: []manifest.FileEdit{fileEdit(&promoted)},
		}
		if err := db.appendEdit(edit); err != nil {
			return rep, err
		}
		db.pointerMu.Lock()
		db.ver = db.ver.withCompact([]uint64{promoted.ID}, []*FileMeta{&promoted})
		db.pointerMu.Unlock()
		db.metrics.CompactRuns.Add(1)
		rep.Promoted = true
		rep.Outputs = []*FileMeta{&promoted}
		rep.Duration = time.Since(start)
		rep.PacerWait = time.Duration(db.pacer.waitNs.Load() - waitStart)
		rep.Chunks = db.pacer.chunks.Load() - chunkStart
		return rep, nil
	}

	// --- 打开输入迭代器并建立归并堆 ---
	its := make([]*sstable.Iterator, len(inputs))
	h := &mergeHeap{}
	heap.Init(h)
	var mergeErr error
	for i, f := range inputs {
		t, err := db.tableFor(f)
		if err != nil {
			return rep, err
		}
		it := t.NewIterator()
		its[i] = it
		if it.Next() {
			heap.Push(h, heapItem{rec: it.Current(), src: i})
		} else if err := it.Err(); err != nil {
			return rep, err
		}
	}
	advance := func(i int) {
		if mergeErr != nil {
			return
		}
		it := its[i]
		if it.Next() {
			heap.Push(h, heapItem{rec: it.Current(), src: i})
			return
		}
		if err := it.Err(); err != nil {
			mergeErr = err
		}
	}

	// --- 流式归并 + 分片输出 ---
	var cur *outputFile
	var outMetas []*FileMeta
	cleanupOutputs := func() {
		if cur != nil {
			_ = cur.f.Close()
			_ = os.Remove(cur.tmpPath)
		}
		for _, m := range outMetas {
			// 已 closeTmp 的输出仍是 .tmp 路径（meta.Path 指向最终名）；
			// 失败时按 id 清理 tmp。
			_ = os.Remove(sstTmpPath(db.dir, m.ID))
		}
	}

	finishCur := func() error {
		if cur == nil {
			return nil
		}
		meta, err := cur.closeTmp()
		if err != nil {
			return err
		}
		outMetas = append(outMetas, meta)
		cur = nil
		return nil
	}

	startOutput := func() error {
		id := db.nextFileID.Add(1) - 1
		tmpPath := sstTmpPath(db.dir, id)
		finalPath := sstPath(db.dir, id)
		f, err := os.Create(tmpPath)
		if err != nil {
			return err
		}
		sink := &pacedSink{dst: f, db: db, ctx: ctx, stage: "compact", written: 0}
		w := sstable.NewV2Writer(sink, sstable.V2Options{BlockTarget: db.opts.BlockTarget})
		cur = &outputFile{id: id, tmpPath: tmpPath, finalPath: finalPath, f: f, sink: sink, w: w}
		return nil
	}

	for h.Len() > 0 && mergeErr == nil {
		select {
		case <-ctx.Done():
			mergeErr = ctx.Err()
		default:
		}
		if mergeErr != nil {
			break
		}
		top := heap.Pop(h).(heapItem)
		key := top.rec.Key
		winner := top.rec
		rep.RecordsIn++

		// 合并同键的所有版本，Seq 最大者获胜（Seq 相同为幂等重复）。
		for h.Len() > 0 && (*h)[0].rec.Key == key {
			x := heap.Pop(h).(heapItem)
			rep.RecordsIn++
			if x.rec.Seq > winner.Seq {
				winner = x.rec
			}
			advance(x.src)
		}
		advance(top.src)
		if mergeErr != nil {
			break
		}
		if winner.Deleted {
			// 底层 L1 归并：所有可能的旧版本都在输入集合中，墓碑可安全丢弃。
			continue
		}

		if cur == nil || cur.written >= db.opts.MaxOutputBytes {
			if err := finishCur(); err != nil {
				cleanupOutputs()
				return rep, err
			}
			if err := startOutput(); err != nil {
				cleanupOutputs()
				return rep, err
			}
		}
		sr := sstable.Record{Seq: winner.Seq, Key: winner.Key, Value: winner.Value, Deleted: false}
		if err := cur.w.Add(sr); err != nil {
			cleanupOutputs()
			return rep, err
		}
		cur.written = cur.sink.written
		cur.records++
		cur.maxSeq = maxUint64(cur.maxSeq, winner.Seq)
		if cur.minKey == "" {
			cur.minKey = winner.Key
		}
		cur.maxKey = winner.Key
		rep.RecordsOut++
	}

	if mergeErr != nil {
		cleanupOutputs()
		return rep, mergeErr
	}
	if err := finishCur(); err != nil {
		cleanupOutputs()
		return rep, err
	}
	if len(outMetas) == 0 {
		// 全部是墓碑且被丢弃：没有输出。仍需提交“删除输入”的版本变更，
		// 否则旧文件与墓碑会一直残留。
		edit := manifest.Edit{Kind: manifest.KindCompact, Inputs: rep.Inputs}
		if err := db.appendEdit(edit); err != nil {
			return rep, err
		}
		db.pointerMu.Lock()
		db.ver = db.ver.withCompact(rep.Inputs, nil)
		db.pointerMu.Unlock()
		for _, f := range inputs {
			_ = removeFile(f.Path)
		}
		db.metrics.CompactRuns.Add(1)
		db.metrics.CompactInputBytes.Add(rep.InputBytes)
		rep.Duration = time.Since(start)
		return rep, nil
	}

	// --- 全部输出 rename 到最终路径并持久化目录 ---
	sstDir := filepath.Join(db.dir, sstDirName)
	for _, m := range outMetas {
		tmp := sstTmpPath(db.dir, m.ID)
		final := sstPath(db.dir, m.ID)
		if err := os.Rename(tmp, final); err != nil {
			return rep, err
		}
		m.Path = final
		m.Level = 1
	}
	if err := syncDir(sstDir); err != nil {
		return rep, err
	}

	// --- 原子提交点：一条清单编辑包含全部输入与全部输出 ---
	ed := manifest.Edit{Kind: manifest.KindCompact, Inputs: rep.Inputs}
	for i := range outMetas {
		ed.Outputs = append(ed.Outputs, fileEdit(outMetas[i]))
	}
	if err := db.appendEdit(ed); err != nil {
		return rep, err
	}

	// --- 切换版本（COW），随后删除输入文件；崩溃残留由重启 GC/重放处理 ---
	db.pointerMu.Lock()
	db.ver = db.ver.withCompact(rep.Inputs, outMetas)
	db.pointerMu.Unlock()
	for _, m := range outMetas {
		t, err := sstable.OpenV2(m.Path)
		if err == nil {
			db.tableMu.Lock()
			db.tables[m.ID] = t
			db.tableMu.Unlock()
		}
	}
	for _, f := range inputs {
		_ = removeFile(f.Path)
	}
	_ = syncDir(filepath.Dir(inputs[0].Path))

	// --- 指标与报告 ---
	var outBytes int64
	for _, m := range outMetas {
		outBytes += m.Bytes
		rep.Outputs = append(rep.Outputs, m)
	}
	rep.OutputBytes = outBytes
	db.metrics.CompactRuns.Add(1)
	db.metrics.CompactInputBytes.Add(rep.InputBytes)
	db.metrics.CompactBytesWritten.Add(outBytes)
	db.metrics.CompactWaitNs.Add(db.pacer.waitNs.Load() - waitStart)
	rep.PacerWait = time.Duration(db.pacer.waitNs.Load() - waitStart)
	rep.Chunks = db.pacer.chunks.Load() - chunkStart
	rep.Duration = time.Since(start)
	return rep, nil
}

func maxUint64(a, b uint64) uint64 {
	if a > b {
		return a
	}
	return b
}

// Dump 归并所有来源（active/imm/版本文件），返回每个键的最终记录（含墓碑），
// 主要用于崩溃恢复后的全量核对。
func (db *DB) Dump() ([]record, error) {
	db.pointerMu.RLock()
	active, imm, ver := db.active, db.imm, db.ver
	db.pointerMu.RUnlock()

	var sources []recordSource
	sources = append(sources, &memSource{recs: active.flushRecords()})
	if imm != nil {
		sources = append(sources, &memSource{recs: imm.flushRecords()})
	}
	var files []*FileMeta
	files = append(files, ver.L0...)
	files = append(files, ver.L1...)
	for _, f := range files {
		t, err := db.tableFor(f)
		if err != nil {
			return nil, err
		}
		sources = append(sources, &sstSource{it: t.NewIterator()})
	}

	h := &mergeHeap{}
	heap.Init(h)
	for i, s := range sources {
		if s.Next() {
			heap.Push(h, heapItem{rec: s.Current(), src: i})
		} else if err := s.Err(); err != nil {
			return nil, err
		}
	}
	var out []record
	var mergeErr error
	advance := func(i int) {
		if mergeErr != nil {
			return
		}
		if sources[i].Next() {
			heap.Push(h, heapItem{rec: sources[i].Current(), src: i})
			return
		}
		if err := sources[i].Err(); err != nil {
			mergeErr = err
		}
	}
	for h.Len() > 0 && mergeErr == nil {
		top := heap.Pop(h).(heapItem)
		winner := top.rec
		for h.Len() > 0 && (*h)[0].rec.Key == winner.Key {
			x := heap.Pop(h).(heapItem)
			if x.rec.Seq > winner.Seq {
				winner = x.rec
			}
			advance(x.src)
		}
		advance(top.src)
		out = append(out, record{Seq: winner.Seq, Key: winner.Key, Value: winner.Value, Deleted: winner.Deleted})
	}
	if mergeErr != nil {
		return nil, mergeErr
	}
	return out, nil
}

// recordSource 是归并所需的有序记录源。
type recordSource interface {
	Next() bool
	Current() sstable.Record
	Err() error
}

type memSource struct {
	recs []record
	i    int
	cur  sstable.Record
}

func (m *memSource) Next() bool {
	if m.i >= len(m.recs) {
		return false
	}
	r := m.recs[m.i]
	m.i++
	m.cur = sstable.Record{Seq: r.Seq, Key: r.Key, Value: r.Value, Deleted: r.Deleted}
	return true
}
func (m *memSource) Current() sstable.Record { return m.cur }
func (m *memSource) Err() error              { return nil }

type sstSource struct {
	it *sstable.Iterator
}

func (s *sstSource) Next() bool { return s.it.Next() }
func (s *sstSource) Current() sstable.Record {
	return s.it.Current()
}
func (s *sstSource) Err() error { return s.it.Err() }

// FsckReport 是离线校验结果。
type FsckReport struct {
	ManifestEdits int
	FilesChecked  int
	Records       uint64
	Bytes         int64
}

// Fsck 重放清单并全量校验所有被引用 SST 的 CRC 与键序。
func (db *DB) Fsck() (*FsckReport, error) {
	edits, err := db.man.Replay()
	if err != nil {
		return nil, fmt.Errorf("清单损坏: %w", err)
	}
	rep := &FsckReport{ManifestEdits: len(edits)}
	db.pointerMu.RLock()
	files := db.allFiles()
	db.pointerMu.RUnlock()
	for _, f := range files {
		t, err := db.tableFor(f)
		if err != nil {
			return rep, err
		}
		st, err := t.Verify()
		if err != nil {
			return rep, fmt.Errorf("SST %s 校验失败: %w", f.Path, err)
		}
		rep.FilesChecked++
		rep.Records += st.Records
		rep.Bytes += st.Bytes
	}
	return rep, nil
}
