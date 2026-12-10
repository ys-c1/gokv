// Package sstable 是只读有序块文件。
//
// 文件布局：
//
//	[数据块 ...][索引块][布隆块][定长页脚 48B]
//
// 每个块 = 载荷 + 4 字节 CRC32(载荷)；页脚给出索引块/布隆块的偏移
// 与长度、条目数、magic/version。打开时只读取页脚、索引块与布隆块，
// 数据块按需读取并缓存，保证冷启动开销与数据量解耦。
//
// 写入走临时文件 + fsync + 原子 rename + 目录 fsync：Finish 失败不会
// 覆盖或破坏任何已存在的同名文件。
package sstable

import (
	"encoding/binary"
	"errors"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sort"
	"syscall"

	"gokv/internal/bloom"
	"gokv/internal/model"
)

const (
	footerSize = 48
	magicSST2  = 0x53535432 // "SST2"
	version2   = 2
	crcSize    = 4
	// flagDeleted 标记墓碑条目。
	flagDeleted  byte = 0x01
	entryHdrSize      = 4 + 4 + 1 // klen + vlen + flags
	// DefaultBlockSize 是数据块的默认目标大小。
	DefaultBlockSize = 4 << 10
	defaultBlockSize = DefaultBlockSize
	// defaultCacheBytes 限制数据块缓存的内存占用。
	defaultCacheBytes = 8 << 20
)

// Writer 写出有序表。
type Writer struct {
	path      string
	blockSize int
	keys      []string
	// cur 是当前块的载荷缓冲
	cur    []byte
	blocks []blockMeta
	// payloads 与 blocks 对齐，保存已封块的完整磁盘字节（载荷+CRC）。
	payloads [][]byte
	bloom    *bloom.Filter
	entries  int
}

type blockMeta struct {
	offset  int64
	length  int64 // 含 CRC
	lastKey string
}

// NewWriter 建写入器，blockSize<=0 时用默认值。
func NewWriter(path string) *Writer {
	return &Writer{path: path, blockSize: defaultBlockSize}
}

// NewWriterSized 允许自定义块大小。
func NewWriterSized(path string, blockSize int) *Writer {
	if blockSize <= 0 {
		blockSize = defaultBlockSize
	}
	return &Writer{path: path, blockSize: blockSize}
}

func (w *Writer) checkOrder(key string) error {
	if len(w.keys) > 0 && key <= w.keys[len(w.keys)-1] {
		return model.ErrBadOption
	}
	return nil
}

// Add 追加活值，要求 key 严格递增。
func (w *Writer) Add(key string, val []byte) error {
	if err := w.checkOrder(key); err != nil {
		return err
	}
	w.keys = append(w.keys, key)
	if w.bloom == nil {
		w.bloom = bloom.New(1, 4)
	}
	w.bloom.Add(key)
	w.appendEntry(key, val, false)
	w.entries++
	return nil
}

// Delete 追加墓碑。
func (w *Writer) Delete(key string) error {
	if err := w.checkOrder(key); err != nil {
		return err
	}
	w.keys = append(w.keys, key)
	if w.bloom == nil {
		w.bloom = bloom.New(1, 4)
	}
	w.bloom.Add(key)
	w.appendEntry(key, nil, true)
	w.entries++
	return nil
}

func (w *Writer) appendEntry(key string, val []byte, deleted bool) {
	var hdr [entryHdrSize]byte
	binary.LittleEndian.PutUint32(hdr[0:4], uint32(len(key)))
	binary.LittleEndian.PutUint32(hdr[4:8], uint32(len(val)))
	if deleted {
		hdr[8] = flagDeleted
	}
	w.cur = append(w.cur, hdr[:]...)
	w.cur = append(w.cur, key...)
	w.cur = append(w.cur, val...)
	if len(w.cur) >= w.blockSize {
		w.finishBlock(key)
	}
}

func (w *Writer) finishBlock(lastKey string) {
	if len(w.cur) == 0 {
		return
	}
	off := w.dataSize()
	raw := withCRC(w.cur)
	w.blocks = append(w.blocks, blockMeta{
		offset:  off,
		length:  int64(len(raw)),
		lastKey: lastKey,
	})
	w.payloads = append(w.payloads, raw)
	w.cur = nil
}

func (w *Writer) dataSize() int64 {
	var n int64
	for _, b := range w.blocks {
		n += b.length
	}
	return n
}

// Finish 原子落盘。成功后文件可被 Open 打开；任何失败都不留半成品。
func (w *Writer) Finish() error {
	if w.entries == 0 {
		return model.ErrBadOption
	}
	if len(w.cur) > 0 {
		w.finishBlock(w.keys[len(w.keys)-1])
	}
	tmp := w.path + ".tmp"
	f, err := os.Create(tmp)
	if err != nil {
		return mapErr(err)
	}
	abort := func(cause error) error {
		_ = f.Close()
		_ = os.Remove(tmp)
		return cause
	}
	if err := w.writeAll(f); err != nil {
		return abort(err)
	}
	if err := f.Sync(); err != nil {
		return abort(mapErr(err))
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(tmp)
		return mapErr(err)
	}
	if err := os.Rename(tmp, w.path); err != nil {
		_ = os.Remove(tmp)
		return mapErr(err)
	}
	return syncDir(filepath.Dir(w.path))
}

// writeAll 按 数据块 → 索引块 → 布隆块 → 页脚 的顺序写临时文件。
func (w *Writer) writeAll(f *os.File) error {
	for _, b := range w.payloads {
		if _, err := f.Write(b); err != nil {
			return mapErr(err)
		}
	}
	// 索引块
	var idx []byte
	for _, b := range w.blocks {
		var n [4]byte
		binary.LittleEndian.PutUint32(n[:], uint32(len(b.lastKey)))
		idx = append(idx, n[:]...)
		idx = append(idx, b.lastKey...)
		var loc [16]byte
		binary.LittleEndian.PutUint64(loc[0:8], uint64(b.offset))
		binary.LittleEndian.PutUint64(loc[8:16], uint64(b.length))
		idx = append(idx, loc[:]...)
	}
	indexOff := w.dataSize()
	idxBlock := withCRC(idx)
	if _, err := f.Write(idxBlock); err != nil {
		return mapErr(err)
	}
	// 布隆块
	bloomOff := indexOff + int64(len(idxBlock))
	bloomBlock := withCRC(w.bloom.Marshal())
	if _, err := f.Write(bloomBlock); err != nil {
		return mapErr(err)
	}
	// 页脚
	var footer [footerSize]byte
	binary.LittleEndian.PutUint64(footer[0:8], uint64(indexOff))
	binary.LittleEndian.PutUint64(footer[8:16], uint64(len(idxBlock)))
	binary.LittleEndian.PutUint64(footer[16:24], uint64(bloomOff))
	binary.LittleEndian.PutUint64(footer[24:32], uint64(len(bloomBlock)))
	binary.LittleEndian.PutUint64(footer[32:40], uint64(w.entries))
	binary.LittleEndian.PutUint32(footer[40:44], magicSST2)
	binary.LittleEndian.PutUint32(footer[44:48], version2)
	if _, err := f.Write(footer[:]); err != nil {
		return mapErr(err)
	}
	return nil
}

// Estimate 估算给定条目数与原始键值字节数的落盘大小，供引擎做空间预留。
func Estimate(entries, rawBytes, blockSize int) int64 {
	if blockSize <= 0 {
		blockSize = defaultBlockSize
	}
	payload := rawBytes + entries*entryHdrSize
	if payload < 1 {
		payload = 1
	}
	blocks := (payload + blockSize - 1) / blockSize
	dataBytes := payload + blocks*crcSize
	// 索引：每块 lastKey 按 24B 保守估计
	indexBytes := blocks*(4+24+16) + crcSize
	// 布隆：每键 10 bit
	words := (entries*10 + 63) / 64
	if words < 1 {
		words = 1
	}
	bloomBytes := 12 + words*8 + crcSize
	return int64(dataBytes + indexBytes + bloomBytes + footerSize)
}

func withCRC(payload []byte) []byte {
	out := make([]byte, 0, len(payload)+crcSize)
	out = append(out, payload...)
	var c [crcSize]byte
	binary.LittleEndian.PutUint32(c[:], crcChecksum(payload))
	return append(out, c[:]...)
}

func crcChecksum(b []byte) uint32 { return crc32.ChecksumIEEE(b) }

func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

// mapErr 把系统空间错误统一映射成 model.ErrNoSpace，EOF 映射成损坏。
func mapErr(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, io.EOF) {
		return model.ErrCorrupt
	}
	if errors.Is(err, syscall.ENOSPC) || errors.Is(err, syscall.EDQUOT) {
		return model.ErrNoSpace
	}
	return err
}

// ---- Reader ----

type indexEntry struct {
	lastKey string
	offset  int64
	length  int64
}

// Reader 打开后只持有索引与布隆，数据块按需读入缓存。
type Reader struct {
	f          *os.File
	path       string
	index      []indexEntry
	filter     *bloom.Filter
	cache      map[int64][]parsedEntry
	cacheSize  map[int64]int64
	cacheOrder []int64
	cacheBytes int64
	cacheLimit int64
	entryCount int
}

type parsedEntry struct {
	key     string
	val     []byte
	deleted bool
}

// Open 打开并校验页脚、索引块、布隆块；不读数据块。
func Open(path string) (*Reader, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	r := &Reader{
		f:          f,
		path:       path,
		cache:      map[int64][]parsedEntry{},
		cacheSize:  map[int64]int64{},
		cacheLimit: defaultCacheBytes,
	}
	if err := r.loadMeta(); err != nil {
		_ = f.Close()
		return nil, err
	}
	return r, nil
}

func (r *Reader) loadMeta() error {
	fi, err := r.f.Stat()
	if err != nil {
		return err
	}
	size := fi.Size()
	if size < footerSize {
		return model.ErrCorrupt
	}
	footer := make([]byte, footerSize)
	if _, err := r.f.ReadAt(footer, size-footerSize); err != nil {
		return model.ErrCorrupt
	}
	indexOff := int64(binary.LittleEndian.Uint64(footer[0:8]))
	indexLen := int64(binary.LittleEndian.Uint64(footer[8:16]))
	bloomOff := int64(binary.LittleEndian.Uint64(footer[16:24]))
	bloomLen := int64(binary.LittleEndian.Uint64(footer[24:32]))
	r.entryCount = int(binary.LittleEndian.Uint64(footer[32:40]))
	if binary.LittleEndian.Uint32(footer[40:44]) != magicSST2 ||
		binary.LittleEndian.Uint32(footer[44:48]) != version2 {
		return model.ErrCorrupt
	}
	if indexOff <= 0 || indexLen <= crcSize || bloomOff <= 0 || bloomLen <= crcSize ||
		indexOff+indexLen > size-footerSize || bloomOff+bloomLen > size-footerSize {
		return model.ErrCorrupt
	}
	idxRaw := make([]byte, indexLen)
	if _, err := r.f.ReadAt(idxRaw, indexOff); err != nil {
		return model.ErrCorrupt
	}
	idxPayload, err := checkCRC(idxRaw)
	if err != nil {
		return err
	}
	for off := 0; off+4 <= len(idxPayload); {
		kl := int(binary.LittleEndian.Uint32(idxPayload[off : off+4]))
		off += 4
		if kl <= 0 || off+kl+16 > len(idxPayload) {
			return model.ErrCorrupt
		}
		last := string(idxPayload[off : off+kl])
		off += kl
		bOff := int64(binary.LittleEndian.Uint64(idxPayload[off : off+8]))
		bLen := int64(binary.LittleEndian.Uint64(idxPayload[off+8 : off+16]))
		off += 16
		r.index = append(r.index, indexEntry{lastKey: last, offset: bOff, length: bLen})
	}
	if len(r.index) == 0 {
		return model.ErrCorrupt
	}
	bloomRaw := make([]byte, bloomLen)
	if _, err := r.f.ReadAt(bloomRaw, bloomOff); err != nil {
		return model.ErrCorrupt
	}
	bloomPayload, err := checkCRC(bloomRaw)
	if err != nil {
		return err
	}
	flt, ok := bloom.Unmarshal(bloomPayload)
	if !ok {
		return model.ErrCorrupt
	}
	r.filter = flt
	return nil
}

func checkCRC(block []byte) ([]byte, error) {
	if len(block) <= crcSize {
		return nil, model.ErrCorrupt
	}
	payload := block[:len(block)-crcSize]
	want := binary.LittleEndian.Uint32(block[len(block)-crcSize:])
	if crcChecksum(payload) != want {
		return nil, model.ErrCorrupt
	}
	return payload, nil
}

// Lookup 返回条目；墓碑以 Deleted=true 返回；不存在返回 ErrNotFound。
func (r *Reader) Lookup(key string) (model.Entry, error) {
	if !r.filter.MayContain(key) {
		return model.Entry{}, model.ErrNotFound
	}
	i := sort.Search(len(r.index), func(i int) bool { return r.index[i].lastKey >= key })
	if i >= len(r.index) {
		return model.Entry{}, model.ErrNotFound
	}
	entries, err := r.readBlock(r.index[i])
	if err != nil {
		return model.Entry{}, err
	}
	j := sort.Search(len(entries), func(j int) bool { return entries[j].key >= key })
	if j >= len(entries) || entries[j].key != key {
		return model.Entry{}, model.ErrNotFound
	}
	return model.Entry{Key: key, Value: entries[j].val, Deleted: entries[j].deleted}, nil
}

// Get 兼容旧接口：墓碑与不存在都返回 ErrNotFound。
func (r *Reader) Get(key string) ([]byte, error) {
	e, err := r.Lookup(key)
	if err != nil {
		return nil, err
	}
	if e.Deleted {
		return nil, model.ErrNotFound
	}
	return e.Value, nil
}

func (r *Reader) readBlock(meta indexEntry) ([]parsedEntry, error) {
	if cached, ok := r.cache[meta.offset]; ok {
		return cached, nil
	}
	raw := make([]byte, meta.length)
	if _, err := r.f.ReadAt(raw, meta.offset); err != nil {
		return nil, model.ErrCorrupt
	}
	payload, err := checkCRC(raw)
	if err != nil {
		return nil, err
	}
	entries, err := parseEntries(payload)
	if err != nil {
		return nil, err
	}
	r.putCache(meta.offset, meta.length, entries)
	return entries, nil
}

func (r *Reader) putCache(offset int64, length int64, entries []parsedEntry) {
	r.cache[offset] = entries
	r.cacheSize[offset] = length
	r.cacheOrder = append(r.cacheOrder, offset)
	r.cacheBytes += length
	for r.cacheBytes > r.cacheLimit && len(r.cacheOrder) > 1 {
		old := r.cacheOrder[0]
		r.cacheOrder = r.cacheOrder[1:]
		if sz, ok := r.cacheSize[old]; ok {
			r.cacheBytes -= sz
			delete(r.cacheSize, old)
			delete(r.cache, old)
		}
	}
}

func parseEntries(payload []byte) ([]parsedEntry, error) {
	var out []parsedEntry
	for off := 0; off < len(payload); {
		if off+entryHdrSize > len(payload) {
			return nil, model.ErrCorrupt
		}
		kl := int(binary.LittleEndian.Uint32(payload[off : off+4]))
		vl := int(binary.LittleEndian.Uint32(payload[off+4 : off+8]))
		flags := payload[off+8]
		off += entryHdrSize
		if off+kl+vl > len(payload) {
			return nil, model.ErrCorrupt
		}
		key := string(payload[off : off+kl])
		off += kl
		val := payload[off : off+vl]
		off += vl
		cp := append([]byte(nil), val...)
		out = append(out, parsedEntry{key: key, val: cp, deleted: flags&flagDeleted != 0})
	}
	if len(out) == 0 {
		return nil, model.ErrCorrupt
	}
	return out, nil
}

// All 顺序读出全部条目（含墓碑），供压缩合并使用。
func (r *Reader) All() ([]model.Entry, error) {
	var out []model.Entry
	for _, meta := range r.index {
		entries, err := r.readBlock(meta)
		if err != nil {
			return nil, err
		}
		for _, e := range entries {
			out = append(out, model.Entry{Key: e.key, Value: e.val, Deleted: e.deleted})
		}
	}
	return out, nil
}

// Len 返回条目数（含墓碑）。
func (r *Reader) Len() int { return r.entryCount }

// Path 返回文件路径。
func (r *Reader) Path() string { return r.path }

// Close 关闭文件。
func (r *Reader) Close() error { return r.f.Close() }
