package engine

import (
	"container/heap"
	"path/filepath"
	"sort"

	"gokv/internal/table"
)

// sstName 返回文件号对应的 SST 文件名。
func sstName(fid uint64) string { return sprintfSST(fid) }

// levelTargetBytes 返回某层的字节目标：L1=Base，L_i=Base*10^(i-1)。
func levelTargetBytes(base int64, level int) int64 {
	if level <= 1 {
		return base
	}
	mul := int64(1)
	for i := 1; i < level; i++ {
		if mul > (1<<62)/10 {
			return 1 << 62
		}
		mul *= 10
	}
	return base * mul
}

func rangesOverlap(aMin, aMax, bMin, bMax string) bool {
	return aMin <= bMax && bMin <= aMax
}

func rangeOfFiles(fs []*File) (lo, hi string) {
	for i, f := range fs {
		if i == 0 || f.meta.MinKey < lo {
			lo = f.meta.MinKey
		}
		if i == 0 || f.meta.MaxKey > hi {
			hi = f.meta.MaxKey
		}
	}
	return
}

func sortFilesByKey(fs []*File) {
	sort.SliceStable(fs, func(i, j int) bool { return fs[i].meta.MinKey < fs[j].meta.MinKey })
}

// maybeCompact 执行一轮分层选择；每次最多处理一个触发层，
// 由后台循环反复调用直到稳定。
func (s *Store) maybeCompact() {
	v := s.cur.Load()
	if v == nil {
		return
	}
	if len(v.levels[0]) >= s.opt.L0Trigger {
		s.compactL0(v)
		return
	}
	for li := 1; li < len(v.levels); li++ {
		lvl := v.levels[li]
		if len(lvl) == 0 {
			continue
		}
		var bytes int64
		for _, f := range lvl {
			bytes += f.meta.Bytes
		}
		if bytes > levelTargetBytes(s.opt.LevelBaseBytes, li) || len(lvl) > s.opt.LevelMaxFiles {
			s.compactLevel(v, li)
			return
		}
	}
}

// compactL0 合并全部 L0 与键范围重叠的 L1 文件，输出到 L1。
func (s *Store) compactL0(cur *Version) {
	l0 := append([]*File(nil), cur.levels[0]...) // 已按 FID 降序（新→旧）
	lo, hi := rangeOfFiles(l0)

	var l1Overlap []*File
	for _, f := range cur.levels[1] {
		if rangesOverlap(f.meta.MinKey, f.meta.MaxKey, lo, hi) {
			l1Overlap = append(l1Overlap, f)
		}
	}
	sort.SliceStable(l1Overlap, func(i, j int) bool { return l1Overlap[i].meta.FID > l1Overlap[j].meta.FID })

	inputs := make([]*File, 0, len(l0)+len(l1Overlap))
	inputs = append(inputs, l0...)
	inputs = append(inputs, l1Overlap...)

	// 更深层若无数据，归并后胜出的墓碑可以安全丢弃。
	dropTomb := true
	for li := 2; li < len(cur.levels); li++ {
		if len(cur.levels[li]) > 0 {
			dropTomb = false
			break
		}
	}

	outs, err := s.mergeToLevel(inputs, 1, dropTomb, s.opt.LevelBaseBytes)
	if err != nil {
		return // 下轮重试；输入文件仍在版本中，数据不受影响
	}
	s.installCompaction(cur, 0, 1, l0, l1Overlap, outs)
	s.compactions.Add(1)
}

// compactLevel 把指定层全部文件与下一层重叠文件合并到下一层；
// 最深层则原地合并并清理墓碑。
func (s *Store) compactLevel(cur *Version, li int) {
	src := append([]*File(nil), cur.levels[li]...)
	dst := li + 1
	if dst >= len(cur.levels) {
		outs, err := s.mergeToLevel(src, li, true, s.opt.LevelBaseBytes)
		if err != nil {
			return
		}
		s.installCompaction(cur, li, li, src, nil, outs)
		s.compactions.Add(1)
		return
	}

	var overlap []*File
	lo, hi := rangeOfFiles(src)
	for _, f := range cur.levels[dst] {
		if rangesOverlap(f.meta.MinKey, f.meta.MaxKey, lo, hi) {
			overlap = append(overlap, f)
		}
	}
	sort.SliceStable(overlap, func(i, j int) bool { return overlap[i].meta.FID > overlap[j].meta.FID })

	inputs := make([]*File, 0, len(src)+len(overlap))
	inputs = append(inputs, src...) // 源层比目标层新，优先级在前
	inputs = append(inputs, overlap...)

	dropTomb := true
	for k := dst + 1; k < len(cur.levels); k++ {
		if len(cur.levels[k]) > 0 {
			dropTomb = false
			break
		}
	}
	outs, err := s.mergeToLevel(inputs, dst, dropTomb, s.opt.LevelBaseBytes)
	if err != nil {
		return
	}
	s.installCompaction(cur, li, dst, src, overlap, outs)
	s.compactions.Add(1)
}

// installCompaction 用合并结果替换被选中的输入文件，其余文件保留所有权。
func (s *Store) installCompaction(cur *Version, srcLevel, dstLevel int, srcFiles, dstOverlap, outs []*File) {
	remove := map[*File]bool{}
	for _, f := range srcFiles {
		remove[f] = true
	}
	for _, f := range dstOverlap {
		remove[f] = true
	}
	nv := &Version{levels: make([][]*File, s.opt.MaxLevels)}
	for li := range nv.levels {
		for _, f := range cur.levels[li] {
			if remove[f] {
				f.obsolete.Store(true) // 旧版本释放后关闭并删除
				continue
			}
			f.retainOwner()
			nv.levels[li] = append(nv.levels[li], f)
		}
	}
	nv.levels[dstLevel] = append(nv.levels[dstLevel], outs...)
	sortFilesByKey(nv.levels[dstLevel])
	if err := s.installVersion(nv, true); err != nil {
		for _, f := range outs {
			_ = f.r.Close()
		}
	}
}

// --- 多路归并 ---

type mergeSource struct {
	it    *table.BlockIterator
	rank  int
	entry table.Entry
}

type heapItem struct {
	entry table.Entry
	rank  int
	src   int
}

type mergeHeap []*heapItem

func (h mergeHeap) Len() int { return len(h) }
func (h mergeHeap) Less(i, j int) bool {
	if h[i].entry.Key != h[j].entry.Key {
		return h[i].entry.Key < h[j].entry.Key
	}
	return h[i].rank < h[j].rank // 同键取更新的来源
}
func (h mergeHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }
func (h *mergeHeap) Push(x any)   { *h = append(*h, x.(*heapItem)) }
func (h *mergeHeap) Pop() any {
	old := *h
	n := len(old)
	it := old[n-1]
	old[n-1] = nil
	*h = old[:n-1]
	return it
}

// outputWriter 是一个正在写的归并输出文件。
type outputWriter struct {
	w   *table.Writer
	fid uint64
}

// mergeToLevel 流式归并多个有序 SST，按目标大小切分输出文件。
// inputs 的顺序即新旧优先级（下标越小越新）；dropTombstones 时丢弃胜出墓碑。
func (s *Store) mergeToLevel(inputs []*File, outLevel int, dropTombstones bool, targetBytes int64) ([]*File, error) {
	if targetBytes <= 0 {
		targetBytes = s.opt.LevelBaseBytes
	}
	srcs := make([]*mergeSource, 0, len(inputs))
	mh := &mergeHeap{}
	heap.Init(mh)
	for rank, f := range inputs {
		it := f.r.NewIterator()
		ms := &mergeSource{it: it, rank: rank}
		if it.Next() {
			ms.entry = it.Entry()
			heap.Push(mh, &heapItem{entry: ms.entry, rank: rank, src: rank})
		} else if it.Err() != nil {
			return nil, it.Err()
		}
		srcs = append(srcs, ms)
	}

	var outs []*File
	var cur *outputWriter
	closeCur := func() error {
		if cur == nil {
			return nil
		}
		ow := cur
		cur = nil
		f, err := s.finishOutput(ow, outLevel)
		if err != nil {
			return err
		}
		outs = append(outs, f)
		return nil
	}
	abortAll := func() {
		if cur != nil {
			cur.w.Abort()
			cur = nil
		}
		for _, o := range outs {
			_ = o.r.Close()
		}
	}
	ensureWriter := func() error {
		if cur != nil {
			return nil
		}
		fid := s.allocFID()
		w, err := table.NewWriter(filepath.Join(s.opt.Dir, sstName(fid)),
			table.WithBlockSize(s.opt.BlockSize),
			table.WithBloomFPRate(s.opt.BloomFPRate))
		if err != nil {
			return err
		}
		cur = &outputWriter{w: w, fid: fid}
		return nil
	}

	for mh.Len() > 0 {
		top := heap.Pop(mh).(*heapItem)
		key := top.entry.Key
		best := top.entry
		bestRank := top.rank

		if err := s.advanceSource(srcs[top.src], mh); err != nil {
			abortAll()
			return nil, err
		}
		// 收集所有同键来源，选优先级最高（rank 最小）的版本。
		for mh.Len() > 0 && (*mh)[0].entry.Key == key {
			it := heap.Pop(mh).(*heapItem)
			if it.rank < bestRank {
				best = it.entry
				bestRank = it.rank
			}
			if err := s.advanceSource(srcs[it.src], mh); err != nil {
				abortAll()
				return nil, err
			}
		}

		if best.Deleted && dropTombstones {
			continue
		}
		if err := ensureWriter(); err != nil {
			abortAll()
			return nil, err
		}
		if err := cur.w.Add(best.Key, best.Value, best.Deleted); err != nil {
			abortAll()
			return nil, err
		}
		if cur.w.Size() >= targetBytes {
			if err := closeCur(); err != nil {
				abortAll()
				return nil, err
			}
		}
	}
	for _, ms := range srcs {
		if ms.it.Err() != nil {
			abortAll()
			return nil, ms.it.Err()
		}
	}
	if err := closeCur(); err != nil {
		abortAll()
		return nil, err
	}
	return outs, nil
}

func (s *Store) advanceSource(ms *mergeSource, mh *mergeHeap) error {
	if ms.it.Next() {
		ms.entry = ms.it.Entry()
		heap.Push(mh, &heapItem{entry: ms.entry, rank: ms.rank, src: ms.rank})
		return nil
	}
	return ms.it.Err()
}

// finishOutput 完成一个归并输出 SST 并打开 reader。
func (s *Store) finishOutput(ow *outputWriter, level int) (*File, error) {
	info, err := ow.w.Finish()
	if err != nil {
		return nil, err
	}
	r, err := table.Open(info.Path, ow.fid, s.io, s.cache)
	if err != nil {
		return nil, err
	}
	meta := fileMeta{
		FID:     ow.fid,
		Level:   level,
		Name:    filepath.Base(info.Path),
		Bytes:   info.Bytes,
		Entries: info.NumEntries,
		MinKey:  info.MinKey,
		MaxKey:  info.MaxKey,
	}
	return newFile(s.opt.Dir, meta, r), nil
}

// --- 批量导入（数据集初始化，直接写 L1 顺序文件，不经 WAL） ---

// BulkLoader 把严格递增的键流切成约 targetBytes 一个 SST，
// Finish 时一次性安装为 L1（要求键区间互不重叠且有序）。
type BulkLoader struct {
	s           *Store
	targetBytes int64
	cur         *table.Writer
	fid         uint64
	files       []*File
}

// NewBulkLoader 创建批量导入器。targetBytes<=0 用 LevelBaseBytes。
func (s *Store) NewBulkLoader(targetBytes int64) *BulkLoader {
	if targetBytes <= 0 {
		targetBytes = s.opt.LevelBaseBytes
	}
	return &BulkLoader{s: s, targetBytes: targetBytes}
}

// Add 加入一条存活记录，key 必须严格递增。
func (b *BulkLoader) Add(key string, value []byte) error {
	if b.cur == nil {
		if err := b.startChunk(); err != nil {
			return err
		}
	}
	if err := b.cur.Add(key, value, false); err != nil {
		return err
	}
	if b.cur.Size() >= b.targetBytes {
		return b.finishChunk()
	}
	return nil
}

func (b *BulkLoader) startChunk() error {
	b.fid = b.s.allocFID()
	w, err := table.NewWriter(filepath.Join(b.s.opt.Dir, sstName(b.fid)),
		table.WithBlockSize(b.s.opt.BlockSize),
		table.WithBloomFPRate(b.s.opt.BloomFPRate))
	if err != nil {
		return err
	}
	b.cur = w
	return nil
}

func (b *BulkLoader) finishChunk() error {
	if b.cur == nil {
		return nil
	}
	w := b.cur
	b.cur = nil
	info, err := w.Finish()
	if err != nil {
		return err
	}
	r, err := table.Open(info.Path, b.fid, b.s.io, b.s.cache)
	if err != nil {
		return err
	}
	meta := fileMeta{
		FID:     b.fid,
		Level:   1,
		Name:    filepath.Base(info.Path),
		Bytes:   info.Bytes,
		Entries: info.NumEntries,
		MinKey:  info.MinKey,
		MaxKey:  info.MaxKey,
	}
	b.files = append(b.files, newFile(b.s.opt.Dir, meta, r))
	return nil
}

// Finish 安装全部块为 L1 并持久化清单。
func (b *BulkLoader) Finish() error {
	if b.cur != nil {
		if err := b.finishChunk(); err != nil {
			return err
		}
	}
	if len(b.files) == 0 {
		return nil
	}
	nv := b.s.versionWithFiles(1, b.files, nil)
	return b.s.installVersion(nv, true)
}

// Abort 放弃导入并删除已写文件。
func (b *BulkLoader) Abort() {
	if b.cur != nil {
		b.cur.Abort()
		b.cur = nil
	}
	for _, f := range b.files {
		_ = f.r.Close()
		_ = removeFile(filepath.Join(b.s.opt.Dir, f.meta.Name))
	}
	b.files = nil
}
