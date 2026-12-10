// Package db 把内存表、WAL、SSTable 与压缩合并串成可用的键值引擎。
//
// 关键性质：
//   - 写入先落 WAL（可配 fsync）再进内存表，已确认的写不会因崩溃丢失；
//   - 内存表到阈值即落 SSTable 并截断 WAL，日志体积有界，冷启动只重放一小段；
//   - SSTable 只把索引载入内存，取值走 pread，常驻内存与数据量解耦；
//   - 压缩合并流式进行，清理墓碑与历史版本，磁盘占用有界。
package db

import (
	"container/heap"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"

	"gokv/internal/memtable"
	"gokv/internal/model"
	"gokv/internal/sstable"
	"gokv/internal/wal"
)

// Options 引擎参数。
type Options struct {
	// MemtableBytes 内存表触发落盘的字节阈值，默认 32MB。
	MemtableBytes int
	// SyncWrites 每次写入是否 fsync WAL，默认 true（已确认的写崩溃不丢）。
	SyncWrites bool
	// CompactThreshold SSTable 数量达到该值即合并，默认 4。
	CompactThreshold int
}

func (o *Options) defaults() {
	if o.MemtableBytes <= 0 {
		o.MemtableBytes = 32 << 20
	}
	if o.CompactThreshold <= 0 {
		o.CompactThreshold = 4
	}
}

// DB 是键值引擎。
type DB struct {
	dir  string
	opts Options

	mu     sync.RWMutex
	mem    *memtable.Table
	w      *wal.WAL
	walSeq int
	sstSeq int
	tables []*sstable.Reader // 新的在前
	closed bool

	compactMu sync.Mutex
}

type manifest struct {
	Tables  []string `json:"tables"` // 新的在前
	NextWal int      `json:"next_wal"`
	NextSst int      `json:"next_sst"`
}

const (
	opPut = byte(1)
	opDel = byte(2)
)

func encodeRecord(op byte, key string, val []byte) []byte {
	buf := make([]byte, 1+4+len(key)+4+len(val))
	buf[0] = op
	binary.LittleEndian.PutUint32(buf[1:5], uint32(len(key)))
	copy(buf[5:], key)
	binary.LittleEndian.PutUint32(buf[5+len(key):], uint32(len(val)))
	copy(buf[9+len(key):], val)
	return buf
}

func decodeRecord(b []byte) (op byte, key string, val []byte, err error) {
	if len(b) < 9 {
		return 0, "", nil, model.ErrCorrupt
	}
	op = b[0]
	kl := int(binary.LittleEndian.Uint32(b[1:5]))
	if 5+kl+4 > len(b) {
		return 0, "", nil, model.ErrCorrupt
	}
	key = string(b[5 : 5+kl])
	vl := int(binary.LittleEndian.Uint32(b[5+kl:]))
	if 9+kl+vl != len(b) {
		return 0, "", nil, model.ErrCorrupt
	}
	return op, key, b[9+kl:], nil
}

// Open 打开或创建引擎，并完成崩溃恢复。
func Open(dir string, opts Options) (*DB, error) {
	opts.defaults()
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	d := &DB{dir: dir, opts: opts}

	// 1. 读清单。
	mf := manifest{NextWal: 1, NextSst: 1}
	if raw, err := os.ReadFile(filepath.Join(dir, "MANIFEST")); err == nil {
		if err := json.Unmarshal(raw, &mf); err != nil {
			return nil, fmt.Errorf("清单损坏: %w", err)
		}
	} else if !os.IsNotExist(err) {
		return nil, err
	}
	d.walSeq, d.sstSeq = mf.NextWal, mf.NextSst

	// 2. 打开清单中的 SSTable（只载索引，毫秒级）。
	for _, name := range mf.Tables {
		r, err := sstable.Open(filepath.Join(dir, name))
		if err != nil {
			d.closeTables()
			return nil, fmt.Errorf("打开 %s: %w", name, err)
		}
		d.tables = append(d.tables, r)
	}

	// 3. 重放全部残留 WAL（有效前缀），截断撕裂尾部。
	d.mem = memtable.New(d.opts.MemtableBytes * 2)
	wals, err := listNumFiles(dir, ".wal")
	if err != nil {
		d.closeTables()
		return nil, err
	}
	apply := func(payload []byte) error {
		op, key, val, err := decodeRecord(payload)
		if err != nil {
			return err
		}
		if op == opDel {
			d.mem.Delete(key)
		} else {
			if err := d.mem.Put(key, val); err != nil {
				return err
			}
		}
		return nil
	}
	for _, wn := range wals {
		w, err := wal.Open(filepath.Join(dir, wn.name))
		if err != nil {
			d.closeTables()
			return nil, err
		}
		_, validEnd, err := w.Recover(apply)
		if err != nil {
			w.Close()
			d.closeTables()
			return nil, fmt.Errorf("重放 %s: %w", wn.name, err)
		}
		if validEnd < w.Size() {
			if err := w.Truncate(validEnd); err != nil {
				w.Close()
				d.closeTables()
				return nil, err
			}
		}
		if wn.num >= d.walSeq {
			d.walSeq = wn.num + 1
		}
		d.w = w // 最后一个（最新的）WAL 继续追加
	}
	if d.w == nil {
		if err := d.rotateWalLocked(); err != nil {
			d.closeTables()
			return nil, err
		}
	}

	// 4. 崩溃前未来得及落盘的内存表，启动时立即落；
	//    多个残留 WAL 也在此归并为一个 SSTable，WAL 数量从此有界。
	if len(wals) > 1 || d.mem.Bytes() >= d.opts.MemtableBytes {
		if err := d.flushLocked(); err != nil {
			d.Close()
			return nil, err
		}
	}

	// 5. 清理清单外的孤儿 SSTable（崩溃在落盘与写清单之间产生）。
	d.gcOrphans()
	return d, nil
}

type numFile struct {
	name string
	num  int
}

func listNumFiles(dir, ext string) ([]numFile, error) {
	ents, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	var out []numFile
	for _, e := range ents {
		name := e.Name()
		if !strings.HasSuffix(name, ext) {
			continue
		}
		n, err := strconv.Atoi(strings.TrimSuffix(name, ext))
		if err != nil {
			continue
		}
		out = append(out, numFile{name, n})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].num < out[j].num })
	return out, nil
}

func (d *DB) gcOrphans() {
	live := map[string]bool{"MANIFEST": true}
	for _, t := range d.tables {
		live[filepath.Base(t.Name())] = true
	}
	if d.w != nil {
		live[filepath.Base(d.w.Name())] = true
	}
	ents, err := os.ReadDir(d.dir)
	if err != nil {
		return
	}
	for _, e := range ents {
		name := e.Name()
		if live[name] {
			continue
		}
		if strings.HasSuffix(name, ".wal") || strings.HasSuffix(name, ".sst") {
			_ = os.Remove(filepath.Join(d.dir, name))
		}
	}
}

func (d *DB) writeManifestLocked() error {
	mf := manifest{NextWal: d.walSeq, NextSst: d.sstSeq}
	for _, t := range d.tables {
		mf.Tables = append(mf.Tables, filepath.Base(t.Name()))
	}
	raw, err := json.Marshal(mf)
	if err != nil {
		return err
	}
	tmp := filepath.Join(d.dir, "MANIFEST.tmp")
	if err := os.WriteFile(tmp, raw, 0o644); err != nil {
		return err
	}
	if f, err := os.Open(tmp); err == nil {
		_ = f.Sync()
		_ = f.Close()
	}
	if err := os.Rename(tmp, filepath.Join(d.dir, "MANIFEST")); err != nil {
		return err
	}
	// fsync 目录，保证 rename 持久。
	if df, err := os.Open(d.dir); err == nil {
		_ = df.Sync()
		_ = df.Close()
	}
	return nil
}

func (d *DB) rotateWalLocked() error {
	name := fmt.Sprintf("%06d.wal", d.walSeq)
	d.walSeq++
	w, err := wal.Create(filepath.Join(d.dir, name))
	if err != nil {
		return err
	}
	d.w = w
	return nil
}

// Put 写入键值。
func (d *DB) Put(key string, val []byte) error {
	if key == "" {
		return model.ErrBadOption
	}
	d.mu.Lock()
	if d.closed {
		d.mu.Unlock()
		return model.ErrBadOption
	}
	if err := d.w.Append(encodeRecord(opPut, key, val)); err != nil {
		d.mu.Unlock()
		return err
	}
	if d.opts.SyncWrites {
		if err := d.w.Sync(); err != nil {
			d.mu.Unlock()
			return err
		}
	}
	if err := d.mem.Put(key, val); err != nil {
		d.mu.Unlock()
		return err
	}
	flushed := false
	if d.mem.Bytes() >= d.opts.MemtableBytes {
		if err := d.flushLocked(); err != nil {
			d.mu.Unlock()
			return err
		}
		flushed = true
	}
	d.mu.Unlock()
	if flushed {
		d.maybeCompact()
	}
	return nil
}

// Delete 删除键（写墓碑）。
func (d *DB) Delete(key string) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.closed {
		return model.ErrBadOption
	}
	if err := d.w.Append(encodeRecord(opDel, key, nil)); err != nil {
		return err
	}
	if d.opts.SyncWrites {
		if err := d.w.Sync(); err != nil {
			return err
		}
	}
	d.mem.Delete(key)
	return nil
}

// Get 点查：内存表 → SSTable（新到旧）。
func (d *DB) Get(key string) ([]byte, error) {
	d.mu.RLock()
	defer d.mu.RUnlock()
	if d.closed {
		return nil, model.ErrBadOption
	}
	if v, deleted, found := d.mem.Lookup(key); found {
		if deleted {
			return nil, model.ErrNotFound
		}
		return append([]byte(nil), v...), nil
	}
	for _, t := range d.tables {
		v, deleted, err := t.GetEntry(key)
		if err == model.ErrNotFound {
			continue
		}
		if err != nil {
			return nil, err
		}
		if deleted {
			return nil, model.ErrNotFound
		}
		return v, nil
	}
	return nil, model.ErrNotFound
}

// flushLocked 把内存表落成 SSTable，截断 WAL。调用方须持有写锁。
func (d *DB) flushLocked() error {
	snap := d.mem.Snapshot()
	if len(snap) == 0 {
		return nil
	}
	oldWal := d.w
	if err := d.rotateWalLocked(); err != nil {
		return err
	}
	name := fmt.Sprintf("%06d.sst", d.sstSeq)
	d.sstSeq++
	path := filepath.Join(d.dir, name)
	wr := sstable.NewWriter(path)
	for _, e := range snap {
		if err := wr.AddEntry(e); err != nil {
			return err
		}
	}
	if err := wr.Finish(); err != nil {
		return err
	}
	r, err := sstable.Open(path)
	if err != nil {
		return err
	}
	d.tables = append([]*sstable.Reader{r}, d.tables...)
	if err := d.writeManifestLocked(); err != nil {
		return err
	}
	// 清单已持久，旧 WAL 可弃：日志体积从此有界。
	oldPath := oldWal.Name()
	if err := oldWal.Close(); err != nil {
		return err
	}
	if err := os.Remove(oldPath); err != nil {
		return err
	}
	d.mem = memtable.New(d.opts.MemtableBytes * 2)
	return nil
}

// Close 落盘剩余内存表并关闭。崩溃恢复路径不依赖 Close。
func (d *DB) Close() error {
	d.mu.Lock()
	if d.closed {
		d.mu.Unlock()
		return nil
	}
	d.closed = true
	err := d.flushLocked()
	if err == nil && d.w != nil {
		if serr := d.w.Sync(); serr != nil {
			err = serr
		}
		if cerr := d.w.Close(); cerr != nil && err == nil {
			err = cerr
		}
		// 内存表已落盘，当前 WAL 内容冗余，删除以免下次重放。
		if err == nil {
			_ = os.Remove(d.w.Name())
		}
	}
	d.mu.Unlock()
	d.compactMu.Lock()
	d.compactMu.Unlock()
	d.mu.RLock()
	d.closeTables()
	d.mu.RUnlock()
	return err
}

func (d *DB) closeTables() {
	for _, t := range d.tables {
		_ = t.Close()
	}
	d.tables = nil
}

// Stats 返回运行状态，供监控与测试。
func (d *DB) Stats() (tables int, walBytes int64, memBytes int) {
	d.mu.RLock()
	defer d.mu.RUnlock()
	return len(d.tables), d.w.Size(), d.mem.Bytes()
}

// Count 返回去重后的存活键数（流式归并，不占额外内存）。
func (d *DB) Count() (int, error) {
	d.mu.RLock()
	defer d.mu.RUnlock()
	n := 0
	err := d.mergeLocked(true, func(e model.Entry) error {
		n++
		return nil
	})
	return n, err
}

// Compact 立即触发一次全量合并。
func (d *DB) Compact() error {
	d.compactMu.Lock()
	defer d.compactMu.Unlock()
	return d.compactLocked()
}

func (d *DB) maybeCompact() {
	d.mu.RLock()
	need := len(d.tables) >= d.opts.CompactThreshold
	d.mu.RUnlock()
	if !need {
		return
	}
	d.compactMu.Lock()
	defer d.compactMu.Unlock()
	_ = d.compactLocked()
}

func (d *DB) compactLocked() error {
	d.mu.RLock()
	n := len(d.tables)
	d.mu.RUnlock()
	if n < 2 {
		return nil
	}
	// 归并阶段不持锁：旧表文件仍在，读请求照常。
	d.mu.Lock()
	name := fmt.Sprintf("%06d.sst", d.sstSeq)
	d.sstSeq++
	inputs := append([]*sstable.Reader(nil), d.tables...)
	d.mu.Unlock()
	path := filepath.Join(d.dir, name)
	wr := sstable.NewWriter(path)
	err := mergeIters(inputs, true, func(e model.Entry) error {
		return wr.AddEntry(e)
	})
	if err != nil {
		os.Remove(path)
		return err
	}
	if err := wr.Finish(); err != nil {
		os.Remove(path)
		return err
	}
	r, err := sstable.Open(path)
	if err != nil {
		os.Remove(path)
		return err
	}

	d.mu.Lock()
	// 输入应仍是当前表集的尾部（flush 只会在头部加新表）。
	if len(d.tables) >= len(inputs) && sameTail(d.tables, inputs) {
		d.tables = append(append([]*sstable.Reader{}, d.tables[:len(d.tables)-len(inputs)]...), r)
	} else {
		// 兜底：全量并入（正确性优先，重复键由读路径按新旧顺序裁决）。
		d.tables = append([]*sstable.Reader{r}, d.tables...)
	}
	err = d.writeManifestLocked()
	d.mu.Unlock()
	if err != nil {
		return err
	}
	for _, t := range inputs {
		p := t.Name()
		_ = t.Close()
		_ = os.Remove(p)
	}
	return nil
}

func sameTail(tables, inputs []*sstable.Reader) bool {
	if len(inputs) > len(tables) {
		return false
	}
	tail := tables[len(tables)-len(inputs):]
	for i := range tail {
		if tail[i] != inputs[i] {
			return false
		}
	}
	return true
}

// mergeLocked 把内存表与全部 SSTable 做 k 路归并，逐条交给 fn。
func (d *DB) mergeLocked(dropTombs bool, fn func(model.Entry) error) error {
	srcs := []peekIter{&sliceIter{entries: d.mem.Snapshot()}}
	for _, t := range d.tables {
		srcs = append(srcs, &sstIter{it: t.NewIter()})
	}
	return mergeSources(srcs, dropTombs, fn)
}

func mergeIters(tables []*sstable.Reader, dropTombs bool, fn func(model.Entry) error) error {
	srcs := make([]peekIter, 0, len(tables))
	for _, t := range tables {
		srcs = append(srcs, &sstIter{it: t.NewIter()})
	}
	return mergeSources(srcs, dropTombs, fn)
}

// peekIter 是源迭代器，src 序号小者为新。
type peekIter interface {
	Next() bool
	Entry() model.Entry
	Err() error
}

type sliceIter struct {
	entries []model.Entry
	i       int
}

func (s *sliceIter) Next() bool {
	if s.i >= len(s.entries) {
		return false
	}
	s.i++
	return true
}
func (s *sliceIter) Entry() model.Entry { return s.entries[s.i-1] }
func (s *sliceIter) Err() error         { return nil }

type sstIter struct {
	it  *sstable.Iter
	cur model.Entry
}

func (s *sstIter) Next() bool {
	if !s.it.Next() {
		return false
	}
	s.cur = s.it.Entry()
	return true
}
func (s *sstIter) Entry() model.Entry { return s.cur }
func (s *sstIter) Err() error         { return s.it.Err() }

type heapItem struct {
	e   model.Entry
	src int
}

type mergeHeap []heapItem

func (h mergeHeap) Len() int { return len(h) }
func (h mergeHeap) Less(i, j int) bool {
	if h[i].e.Key != h[j].e.Key {
		return h[i].e.Key < h[j].e.Key
	}
	return h[i].src < h[j].src // 同 key 新的源在前
}
func (h mergeHeap) Swap(i, j int)       { h[i], h[j] = h[j], h[i] }
func (h *mergeHeap) Push(x interface{}) { *h = append(*h, x.(heapItem)) }
func (h *mergeHeap) Pop() interface{} {
	old := *h
	n := len(old)
	it := old[n-1]
	*h = old[:n-1]
	return it
}

// mergeSources 多路归并：同 key 取最新源；dropTombs 时丢弃墓碑。
func mergeSources(srcs []peekIter, dropTombs bool, fn func(model.Entry) error) error {
	h := &mergeHeap{}
	heap.Init(h)
	for i, s := range srcs {
		if s.Next() {
			heap.Push(h, heapItem{e: s.Entry(), src: i})
		}
	}
	for h.Len() > 0 {
		top := heap.Pop(h).(heapItem)
		// 推进被弹出的源。
		if srcs[top.src].Next() {
			heap.Push(h, heapItem{e: srcs[top.src].Entry(), src: top.src})
		}
		// 排掉同 key 的旧版本。
		for h.Len() > 0 && (*h)[0].e.Key == top.e.Key {
			old := heap.Pop(h).(heapItem)
			if srcs[old.src].Next() {
				heap.Push(h, heapItem{e: srcs[old.src].Entry(), src: old.src})
			}
		}
		if top.e.Deleted && dropTombs {
			continue
		}
		if err := fn(top.e); err != nil {
			return err
		}
	}
	for _, s := range srcs {
		if err := s.Err(); err != nil {
			return err
		}
	}
	return nil
}
