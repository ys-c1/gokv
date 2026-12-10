package engine

import (
	"encoding/binary"
	"hash/crc32"
	"os"
	"sort"

	"gokv/internal/model"
)

// SST 文件格式（engine 私有 v1，魔数 GOKVESS1）：
//
//	数据块帧序列（每帧 = u32 载荷长 | u32 CRC32 | 载荷）
//	索引帧（min/max key + 每块末键/帧偏移/载荷长）
//	布隆帧（Bloom.Marshal）
//	定长 56 字节页脚（偏移、长度、记录数、最大序号、页脚 CRC）
//
// 打开时只读页脚 + 索引帧 + 布隆帧（元数据），数据块一律按 pread 按需读，
// 因此冷启动与常驻内存都不随文件总大小线性增长。

const (
	sstMagic     = "GOKVESS1"
	sstVersion   = uint16(1)
	footerSize   = 56
	blockMaxSoft = 256 << 10
)

// SSTOptions 控制写出参数。
type SSTOptions struct {
	BlockTarget int
	BloomFPRate float64
	EstKeys     int
}

type indexEntry struct {
	LastKey    string
	Offset     int64
	PayloadLen uint32
}

type sstFooter struct {
	indexOffset uint64
	indexLen    uint32
	bloomOffset uint64
	bloomLen    uint32
	numRecords  uint64
	maxSeq      uint64
}

// SSTWriter 流式写一个 SST；所有字节经 sink 写出（可接限流器）。
type SSTWriter struct {
	sink        interface{ Write([]byte) (int, error) }
	off         int64
	block       []byte
	blockTarget int
	bloom       *Bloom
	entries     []indexEntry
	minKey      string
	maxKey      string
	lastKey     string
	n           uint64
	maxSeq      uint64
	finished    bool
}

// NewSSTWriter 创建写入器。
func NewSSTWriter(sink interface{ Write([]byte) (int, error) }, opts SSTOptions) *SSTWriter {
	bt := opts.BlockTarget
	if bt <= 0 {
		bt = DefaultBlockTarget
	}
	if bt > blockMaxSoft {
		bt = blockMaxSoft
	}
	return &SSTWriter{
		sink:        sink,
		blockTarget: bt,
		bloom:       newBloom(opts.EstKeys, opts.BloomFPRate),
	}
}

// BytesWritten 返回已写入 sink 的字节数（含帧头）。
func (w *SSTWriter) BytesWritten() int64 { return w.off }

// NumRecords 返回已写记录数。
func (w *SSTWriter) NumRecords() uint64 { return w.n }

// Add 追加一条记录；要求 Key 严格递增（调用方负责归并去重）。
func (w *SSTWriter) Add(r Record) error {
	if w.finished {
		return errCorrupt("SSTWriter 已 Finish")
	}
	if w.n > 0 && r.Key <= w.lastKey {
		return errCorrupt("SST 写入键非严格递增: " + r.Key)
	}
	w.block = encodeRecord(w.block, r)
	w.bloom.Add(r.Key)
	if w.minKey == "" {
		w.minKey = r.Key
	}
	w.maxKey = r.Key
	w.lastKey = r.Key
	if r.Seq > w.maxSeq {
		w.maxSeq = r.Seq
	}
	w.n++
	if len(w.block) >= w.blockTarget {
		return w.flushBlock()
	}
	return nil
}

func (w *SSTWriter) flushBlock() error {
	if len(w.block) == 0 {
		return nil
	}
	payload := w.block
	frame := appendFrame(nil, payload)
	ent := indexEntry{
		LastKey:    w.maxKey,
		Offset:     w.off,
		PayloadLen: uint32(len(payload)),
	}
	if _, err := w.sink.Write(frame); err != nil {
		return err
	}
	w.off += int64(len(frame))
	w.entries = append(w.entries, ent)
	w.block = w.block[:0]
	return nil
}

// Finish 写出索引、布隆与页脚。调用方负责 Sync 底层文件。
func (w *SSTWriter) Finish() error {
	if w.finished {
		return nil
	}
	if err := w.flushBlock(); err != nil {
		return err
	}

	idxPayload := encodeIndexPayload(w.minKey, w.maxKey, w.entries)
	idxFrame := appendFrame(nil, idxPayload)
	idxOff := w.off
	idxLen := uint32(len(idxFrame))
	if _, err := w.sink.Write(idxFrame); err != nil {
		return err
	}
	w.off += int64(len(idxFrame))

	bloomFrame := appendFrame(nil, w.bloom.Marshal())
	bloomOff := w.off
	bloomLen := uint32(len(bloomFrame))
	if _, err := w.sink.Write(bloomFrame); err != nil {
		return err
	}
	w.off += int64(len(bloomFrame))

	var footer [footerSize]byte
	copy(footer[0:8], sstMagic)
	binary.LittleEndian.PutUint16(footer[8:10], sstVersion)
	// [10:12] 保留
	binary.LittleEndian.PutUint64(footer[12:20], uint64(idxOff))
	binary.LittleEndian.PutUint32(footer[20:24], idxLen)
	binary.LittleEndian.PutUint64(footer[24:32], uint64(bloomOff))
	binary.LittleEndian.PutUint32(footer[32:36], bloomLen)
	binary.LittleEndian.PutUint64(footer[36:44], w.n)
	binary.LittleEndian.PutUint64(footer[44:52], w.maxSeq)
	crc := crc32.ChecksumIEEE(footer[:52])
	binary.LittleEndian.PutUint32(footer[52:56], crc)
	if _, err := w.sink.Write(footer[:]); err != nil {
		return err
	}
	w.off += footerSize
	w.finished = true
	return nil
}

// Table 是打开的 SST：元数据常驻，数据块 pread。
type Table struct {
	path    string
	f       *os.File
	footer  sstFooter
	entries []indexEntry
	minKey  string
	maxKey  string
	bloom   *Bloom
}

// OpenTable 打开并校验页脚、索引帧与布隆帧。
func OpenTable(path string) (*Table, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	st, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return nil, err
	}
	size := st.Size()
	if size < footerSize {
		_ = f.Close()
		return nil, errCorrupt("SST 小于页脚")
	}
	var fb [footerSize]byte
	if _, err := f.ReadAt(fb[:], size-footerSize); err != nil {
		_ = f.Close()
		return nil, err
	}
	if string(fb[0:8]) != sstMagic {
		_ = f.Close()
		return nil, errCorrupt("SST 魔数不匹配")
	}
	if binary.LittleEndian.Uint16(fb[8:10]) != sstVersion {
		_ = f.Close()
		return nil, errCorrupt("SST 版本不支持")
	}
	wantCRC := binary.LittleEndian.Uint32(fb[52:56])
	if crc32.ChecksumIEEE(fb[:52]) != wantCRC {
		_ = f.Close()
		return nil, errCorrupt("页脚 CRC 不匹配")
	}
	ft := sstFooter{
		indexOffset: uint64(binary.LittleEndian.Uint64(fb[12:20])),
		indexLen:    binary.LittleEndian.Uint32(fb[20:24]),
		bloomOffset: uint64(binary.LittleEndian.Uint64(fb[24:32])),
		bloomLen:    binary.LittleEndian.Uint32(fb[32:36]),
		numRecords:  binary.LittleEndian.Uint64(fb[36:44]),
		maxSeq:      binary.LittleEndian.Uint64(fb[44:52]),
	}
	idxPayload, frameLen, err := readFrameAt(f, int64(ft.indexOffset))
	if err != nil {
		_ = f.Close()
		return nil, err
	}
	if uint32(frameLen) != ft.indexLen {
		_ = f.Close()
		return nil, errCorrupt("索引帧长度与页脚不符")
	}
	minKey, maxKey, entries, err := parseIndexPayload(idxPayload)
	if err != nil {
		_ = f.Close()
		return nil, err
	}
	bloomPayload, _, err := readFrameAt(f, int64(ft.bloomOffset))
	if err != nil {
		_ = f.Close()
		return nil, err
	}
	bloom, err := unmarshalBloom(bloomPayload)
	if err != nil {
		_ = f.Close()
		return nil, err
	}
	return &Table{
		path:    path,
		f:       f,
		footer:  ft,
		entries: entries,
		minKey:  minKey,
		maxKey:  maxKey,
		bloom:   bloom,
	}, nil
}

// Close 关闭底层文件句柄。
func (t *Table) Close() error {
	if t.f == nil {
		return nil
	}
	return t.f.Close()
}

func (t *Table) Path() string       { return t.path }
func (t *Table) NumRecords() uint64 { return t.footer.numRecords }
func (t *Table) MaxSeq() uint64     { return t.footer.maxSeq }
func (t *Table) MinKey() string     { return t.minKey }
func (t *Table) MaxKey() string     { return t.maxKey }
func (t *Table) BlockCount() int    { return len(t.entries) }
func (t *Table) BloomCount() int    { return t.bloom.Count() }

// MayContain 布隆短路。
func (t *Table) MayContain(key string) bool {
	if t.bloom == nil {
		return true
	}
	return t.bloom.MayContain(key)
}

// LocateBlock 返回第一个末键 >= key 的块下标；全部更小时返回 BlockCount。
func (t *Table) LocateBlock(key string) int {
	return sort.Search(len(t.entries), func(i int) bool {
		return t.entries[i].LastKey >= key
	})
}

// ReadBlockFrame 读取并校验第 i 个数据块的载荷（已去帧头/CRC）。
func (t *Table) ReadBlockFrame(i int) ([]byte, error) {
	if i < 0 || i >= len(t.entries) {
		return nil, errCorrupt("块下标越界")
	}
	payload, _, err := readFrameAt(t.f, t.entries[i].Offset)
	return payload, err
}

// Get 不经缓存的点查（格式测试与独立工具用）。
func (t *Table) Get(key string) (Record, error) {
	if !t.MayContain(key) {
		return Record{}, model.ErrNotFound
	}
	j := t.LocateBlock(key)
	if j >= len(t.entries) {
		return Record{}, model.ErrNotFound
	}
	payload, err := t.ReadBlockFrame(j)
	if err != nil {
		return Record{}, err
	}
	recs, err := decodeRecords(payload)
	if err != nil {
		return Record{}, err
	}
	k := sort.Search(len(recs), func(i int) bool { return recs[i].Key >= key })
	if k >= len(recs) || recs[k].Key != key {
		return Record{}, model.ErrNotFound
	}
	return recs[k], nil
}

// Verify 顺序扫描全部块，校验 CRC、解码与键有序（启动自检/测试用）。
func (t *Table) Verify() (records int, err error) {
	it := t.NewIterator()
	prev := ""
	for it.Next() {
		r := it.Current()
		if records > 0 && r.Key <= prev {
			return records, errCorrupt("键非递增或重复: " + r.Key)
		}
		prev = r.Key
		records++
	}
	return records, it.Err()
}

// WriteFile 把有序记录写成一个完整 SST（测试与小数据导入用）。
func WriteFile(path string, recs []Record, blockTarget int, fpr float64) error {
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	w := NewSSTWriter(f, SSTOptions{
		BlockTarget: blockTarget,
		BloomFPRate: fpr,
		EstKeys:     len(recs),
	})
	for _, r := range recs {
		if err := w.Add(r); err != nil {
			_ = f.Close()
			return err
		}
	}
	if err := w.Finish(); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return err
	}
	return f.Close()
}

// ---- 索引载荷编解码 ----

func encodeIndexPayload(minKey, maxKey string, es []indexEntry) []byte {
	var b []byte
	b = appendString32(b, minKey)
	b = appendString32(b, maxKey)
	var n [4]byte
	binary.LittleEndian.PutUint32(n[:], uint32(len(es)))
	b = append(b, n[:]...)
	for _, e := range es {
		b = appendString32(b, e.LastKey)
		var q [8]byte
		binary.LittleEndian.PutUint64(q[:], uint64(e.Offset))
		b = append(b, q[:]...)
		var l [4]byte
		binary.LittleEndian.PutUint32(l[:], e.PayloadLen)
		b = append(b, l[:]...)
	}
	return b
}

func parseIndexPayload(p []byte) (minKey, maxKey string, es []indexEntry, err error) {
	off := 0
	minKey, off, err = readString32(p, off)
	if err != nil {
		return
	}
	maxKey, off, err = readString32(p, off)
	if err != nil {
		return
	}
	if off+4 > len(p) {
		err = errCorrupt("索引计数截断")
		return
	}
	count := int(binary.LittleEndian.Uint32(p[off : off+4]))
	off += 4
	if count < 0 || count > 1_000_000 {
		err = errCorrupt("索引块数非法")
		return
	}
	es = make([]indexEntry, 0, count)
	for i := 0; i < count; i++ {
		var last string
		last, off, err = readString32(p, off)
		if err != nil {
			return
		}
		if off+12 > len(p) {
			err = errCorrupt("索引项截断")
			return
		}
		ofs := int64(binary.LittleEndian.Uint64(p[off : off+8]))
		plen := binary.LittleEndian.Uint32(p[off+8 : off+12])
		off += 12
		es = append(es, indexEntry{LastKey: last, Offset: ofs, PayloadLen: plen})
	}
	return
}

func appendString32(b []byte, s string) []byte {
	var l [4]byte
	binary.LittleEndian.PutUint32(l[:], uint32(len(s)))
	b = append(b, l[:]...)
	return append(b, s...)
}

func readString32(p []byte, off int) (string, int, error) {
	if off+4 > len(p) {
		return "", off, errCorrupt("字符串长度截断")
	}
	n := int(binary.LittleEndian.Uint32(p[off : off+4]))
	off += 4
	if n < 0 || off+n > len(p) {
		return "", off, errCorrupt("字符串数据越界")
	}
	return string(p[off : off+n]), off + n, nil
}
