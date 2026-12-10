package sstable

import (
	"encoding/binary"
	"hash/crc32"
	"io"
	"os"
	"sort"

	"gokv/internal/bloom"
	"gokv/internal/model"
)

// V2Magic 是 v2 块式 SSTable 的文件魔数。
var V2Magic = [8]byte{'G', 'O', 'K', 'V', 'S', 'S', 'T', '2'}

const (
	v2Version     uint16 = 2
	v2FooterSize         = 64
	v2BlockTarget        = 64 << 10 // 单个数据块目标载荷 64KiB
)

// Record 是 SSTable 中的一条带序号记录；Seq 用于跨文件归并时判定新旧。
type Record struct {
	Seq     uint64
	Key     string
	Value   []byte
	Deleted bool
}

func encodeRecord(buf []byte, r Record) []byte {
	var hdr [17]byte // keylen(4)+vallen(4)+seq(8)+flags(1)
	binary.LittleEndian.PutUint32(hdr[0:4], uint32(len(r.Key)))
	binary.LittleEndian.PutUint32(hdr[4:8], uint32(len(r.Value)))
	binary.LittleEndian.PutUint64(hdr[8:16], r.Seq)
	var flags byte
	if r.Deleted {
		flags = 1
	}
	hdr[16] = flags
	buf = append(buf, hdr[:]...)
	buf = append(buf, r.Key...)
	buf = append(buf, r.Value...)
	return buf
}

func decodeRecords(payload []byte) ([]Record, error) {
	var out []Record
	for off := 0; off < len(payload); {
		if off+17 > len(payload) {
			return nil, model.ErrCorrupt
		}
		kl := int(binary.LittleEndian.Uint32(payload[off : off+4]))
		vl := int(binary.LittleEndian.Uint32(payload[off+4 : off+8]))
		seq := binary.LittleEndian.Uint64(payload[off+8 : off+16])
		flags := payload[off+16]
		off += 17
		if kl < 0 || vl < 0 || off+kl+vl > len(payload) {
			return nil, model.ErrCorrupt
		}
		key := string(payload[off : off+kl])
		off += kl
		val := append([]byte(nil), payload[off:off+vl]...)
		off += vl
		out = append(out, Record{Seq: seq, Key: key, Value: val, Deleted: flags&1 != 0})
	}
	return out, nil
}

// indexEntry 描述一个数据块；分隔键取块内最后一个键。
type indexEntry struct {
	lastKey  string
	offset   int64 // 块帧（含长度前缀）在文件中的起始偏移
	frameLen uint32
	blockCRC uint32
}

type footer struct {
	indexOffset   int64
	indexFrameLen uint32
	indexCRC      uint32
	numRecords    uint64
	numBlocks     uint32
	maxSeq        uint64
}

func encodeFooter(f footer) []byte {
	var b [v2FooterSize]byte
	copy(b[0:8], V2Magic[:])
	binary.LittleEndian.PutUint16(b[8:10], v2Version)
	binary.LittleEndian.PutUint16(b[10:12], 0)
	binary.LittleEndian.PutUint64(b[12:20], uint64(f.indexOffset))
	binary.LittleEndian.PutUint32(b[20:24], f.indexFrameLen)
	binary.LittleEndian.PutUint32(b[24:28], f.indexCRC)
	binary.LittleEndian.PutUint64(b[28:36], f.numRecords)
	binary.LittleEndian.PutUint32(b[36:40], f.numBlocks)
	binary.LittleEndian.PutUint64(b[40:48], f.maxSeq)
	sum := crc32.ChecksumIEEE(b[:48])
	binary.LittleEndian.PutUint32(b[48:52], sum)
	return b[:]
}

func decodeFooter(raw []byte) (footer, error) {
	if len(raw) != v2FooterSize || string(raw[0:8]) != string(V2Magic[:]) {
		return footer{}, model.ErrCorrupt
	}
	if binary.LittleEndian.Uint16(raw[8:10]) != v2Version {
		return footer{}, model.ErrCorrupt
	}
	want := binary.LittleEndian.Uint32(raw[48:52])
	if crc32.ChecksumIEEE(raw[:48]) != want {
		return footer{}, model.ErrCorrupt
	}
	return footer{
		indexOffset:   int64(binary.LittleEndian.Uint64(raw[12:20])),
		indexFrameLen: binary.LittleEndian.Uint32(raw[20:24]),
		indexCRC:      binary.LittleEndian.Uint32(raw[24:28]),
		numRecords:    binary.LittleEndian.Uint64(raw[28:36]),
		numBlocks:     binary.LittleEndian.Uint32(raw[36:40]),
		maxSeq:        binary.LittleEndian.Uint64(raw[40:48]),
	}, nil
}

// V2Options 控制 v2 写出行为。
type V2Options struct {
	BlockTarget int // 数据块目标载荷字节数；<=0 用默认 64KiB
}

// V2Writer 流式写出块式 SSTable：记录先攒入数据块，满块后以一帧写出，
// 每帧自带 CRC；索引与页脚在 Finish 时落盘。所有写都经过传入的 sink，
// 因此上层可以在 sink 上做速率限制与字节计数。
type V2Writer struct {
	sink        io.Writer
	blockTarget int

	off        int64 // 已交给 sink 的字节数
	blockBuf   []byte
	lastKey    string
	hasLastKey bool
	entries    []indexEntry
	n          uint64
	maxSeq     uint64
	finished   bool
}

// NewV2Writer 建写入器。sink 通常是 *os.File 或带限流/计数的包装。
func NewV2Writer(sink io.Writer, opts V2Options) *V2Writer {
	bt := opts.BlockTarget
	if bt <= 0 {
		bt = v2BlockTarget
	}
	return &V2Writer{sink: sink, blockTarget: bt}
}

func (w *V2Writer) writeFull(p []byte) error {
	for len(p) > 0 {
		n, err := w.sink.Write(p)
		w.off += int64(n)
		if err != nil {
			return err
		}
		if n <= 0 {
			return io.ErrShortWrite
		}
		p = p[n:]
	}
	return nil
}

// Add 追加一条记录，要求 Key 严格递增。
func (w *V2Writer) Add(r Record) error {
	if w.finished {
		return model.ErrBadOption
	}
	if w.hasLastKey && r.Key <= w.lastKey {
		return model.ErrBadOption
	}
	recLen := 17 + len(r.Key) + len(r.Value)
	if len(w.blockBuf) > 0 && len(w.blockBuf)+recLen > w.blockTarget {
		if err := w.flushBlock(); err != nil {
			return err
		}
	}
	w.blockBuf = encodeRecord(w.blockBuf, r)
	w.lastKey = r.Key
	w.hasLastKey = true
	w.n++
	if r.Seq > w.maxSeq {
		w.maxSeq = r.Seq
	}
	return nil
}

func (w *V2Writer) flushBlock() error {
	if len(w.blockBuf) == 0 {
		return nil
	}
	payload := w.blockBuf
	frame := make([]byte, 0, 4+len(payload)+4)
	var lh [4]byte
	binary.LittleEndian.PutUint32(lh[:], uint32(len(payload)))
	frame = append(frame, lh[:]...)
	frame = append(frame, payload...)
	var ch [4]byte
	binary.LittleEndian.PutUint32(ch[:], crc32.ChecksumIEEE(payload))
	frame = append(frame, ch[:]...)

	off := w.off
	if err := w.writeFull(frame); err != nil {
		return err
	}
	w.entries = append(w.entries, indexEntry{
		lastKey:  w.lastKey,
		offset:   off,
		frameLen: uint32(len(frame)),
		blockCRC: crc32.ChecksumIEEE(payload),
	})
	w.blockBuf = w.blockBuf[:0]
	return nil
}

func encodeIndexPayload(entries []indexEntry) []byte {
	var buf []byte
	for _, e := range entries {
		// 布局：keylen u32 | lastKey | offset u64 | frameLen u32 | blockCRC u32
		var kl [4]byte
		binary.LittleEndian.PutUint32(kl[:], uint32(len(e.lastKey)))
		buf = append(buf, kl[:]...)
		buf = append(buf, e.lastKey...)
		var rest [16]byte
		binary.LittleEndian.PutUint64(rest[0:8], uint64(e.offset))
		binary.LittleEndian.PutUint32(rest[8:12], e.frameLen)
		binary.LittleEndian.PutUint32(rest[12:16], e.blockCRC)
		buf = append(buf, rest[:]...)
	}
	return buf
}

// Finish 落盘索引块与页脚。调用方负责 Sync 底层文件。
func (w *V2Writer) Finish() error {
	if w.finished {
		return nil
	}
	if err := w.flushBlock(); err != nil {
		return err
	}
	indexPayload := encodeIndexPayload(w.entries)
	indexFrame := make([]byte, 0, 4+len(indexPayload)+4)
	var lh [4]byte
	binary.LittleEndian.PutUint32(lh[:], uint32(len(indexPayload)))
	indexFrame = append(indexFrame, lh[:]...)
	indexFrame = append(indexFrame, indexPayload...)
	var ch [4]byte
	binary.LittleEndian.PutUint32(ch[:], crc32.ChecksumIEEE(indexPayload))
	indexFrame = append(indexFrame, ch[:]...)

	indexOffset := w.off
	if err := w.writeFull(indexFrame); err != nil {
		return err
	}
	f := footer{
		indexOffset:   indexOffset,
		indexFrameLen: uint32(len(indexFrame)),
		indexCRC:      crc32.ChecksumIEEE(indexPayload),
		numRecords:    w.n,
		numBlocks:     uint32(len(w.entries)),
		maxSeq:        w.maxSeq,
	}
	if err := w.writeFull(encodeFooter(f)); err != nil {
		return err
	}
	w.finished = true
	return nil
}

// NumRecords 返回已写入条数。
func (w *V2Writer) NumRecords() uint64 { return w.n }

// WriteV2File 是便捷封装：把有序记录写成完整 v2 文件并 Sync。
func WriteV2File(path string, recs []Record, blockTarget int) error {
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	w := NewV2Writer(f, V2Options{BlockTarget: blockTarget})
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

// Table 是打开后的 v2 SSTable：索引常驻内存，数据块按需 ReadAt。
type Table struct {
	path   string
	f      *os.File
	footer footer
	index  []indexEntry
	bloom  *bloom.Filter
}

// OpenV2 打开并校验页脚与索引。
func OpenV2(path string) (*Table, error) {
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
	if size < v2FooterSize {
		_ = f.Close()
		return nil, model.ErrCorrupt
	}
	footerRaw := make([]byte, v2FooterSize)
	if _, err := f.ReadAt(footerRaw, size-v2FooterSize); err != nil {
		_ = f.Close()
		return nil, err
	}
	ft, err := decodeFooter(footerRaw)
	if err != nil {
		_ = f.Close()
		return nil, err
	}
	// 读索引帧。
	var lh [4]byte
	if _, err := f.ReadAt(lh[:], ft.indexOffset); err != nil {
		_ = f.Close()
		return nil, err
	}
	indexLen := int(binary.LittleEndian.Uint32(lh[:]))
	if indexLen <= 0 || int64(4+indexLen+4) != int64(ft.indexFrameLen) {
		_ = f.Close()
		return nil, model.ErrCorrupt
	}
	frame := make([]byte, 4+indexLen+4)
	if _, err := f.ReadAt(frame, ft.indexOffset); err != nil {
		_ = f.Close()
		return nil, err
	}
	payload := frame[4 : 4+indexLen]
	if crc32.ChecksumIEEE(payload) != ft.indexCRC {
		_ = f.Close()
		return nil, model.ErrCorrupt
	}
	if binary.LittleEndian.Uint32(frame[4+indexLen:]) != ft.indexCRC {
		_ = f.Close()
		return nil, model.ErrCorrupt
	}
	entries, err := parseIndexPayload(payload)
	if err != nil {
		_ = f.Close()
		return nil, err
	}
	return &Table{path: path, f: f, footer: ft, index: entries}, nil
}

func parseIndexPayload(p []byte) ([]indexEntry, error) {
	var out []indexEntry
	for off := 0; off < len(p); {
		if off+4 > len(p) {
			return nil, model.ErrCorrupt
		}
		kl := int(binary.LittleEndian.Uint32(p[off : off+4]))
		off += 4
		if off+kl+16 > len(p) {
			return nil, model.ErrCorrupt
		}
		lastKey := string(p[off : off+kl])
		off += kl
		eo := off
		offset := int64(binary.LittleEndian.Uint64(p[eo : eo+8]))
		frameLen := binary.LittleEndian.Uint32(p[eo+8 : eo+12])
		crc := binary.LittleEndian.Uint32(p[eo+12 : eo+16])
		off += 16
		out = append(out, indexEntry{lastKey: lastKey, offset: offset, frameLen: frameLen, blockCRC: crc})
	}
	return out, nil
}

// SetBloom 挂上内存布隆过滤器（仅本进程读路径加速用，可为 nil）。
func (t *Table) SetBloom(b *bloom.Filter) { t.bloom = b }

// Bloom 返回挂接的布隆过滤器。
func (t *Table) Bloom() *bloom.Filter { return t.bloom }

// Path 返回文件路径。
func (t *Table) Path() string { return t.path }

// NumRecords 返回页脚记录数。
func (t *Table) NumRecords() uint64 { return t.footer.numRecords }

// MaxSeq 返回表内最大序号。
func (t *Table) MaxSeq() uint64 { return t.footer.maxSeq }

// Close 关闭底层文件句柄。
func (t *Table) Close() error {
	if t.f == nil {
		return nil
	}
	return t.f.Close()
}

// readBlockPayload 读取并校验一个数据块帧，返回载荷（底层数组随切片存活）。
func (t *Table) readBlockPayload(e indexEntry) ([]byte, error) {
	frame := make([]byte, e.frameLen)
	if _, err := t.f.ReadAt(frame, e.offset); err != nil {
		return nil, err
	}
	payloadLen := int(binary.LittleEndian.Uint32(frame[:4]))
	if uint32(4+payloadLen+4) != e.frameLen || payloadLen == 0 {
		return nil, model.ErrCorrupt
	}
	payload := frame[4 : 4+payloadLen]
	if crc32.ChecksumIEEE(payload) != e.blockCRC ||
		binary.LittleEndian.Uint32(frame[4+payloadLen:]) != e.blockCRC {
		return nil, model.ErrCorrupt
	}
	return payload, nil
}

// readBlock 读取并校验一个数据块，返回解码后的记录。
func (t *Table) readBlock(e indexEntry) ([]Record, error) {
	payload, err := t.readBlockPayload(e)
	if err != nil {
		return nil, err
	}
	return decodeRecords(payload)
}

// getFromBlock 在已校验的块载荷内顺序定位 key（块内键有序），
// 只拷贝命中的值，避免点查解码/复制整块的所有记录。
func (t *Table) getFromBlock(e indexEntry, key string) (*Record, error) {
	payload, err := t.readBlockPayload(e)
	if err != nil {
		return nil, err
	}
	off := 0
	for off+17 <= len(payload) {
		kl := int(binary.LittleEndian.Uint32(payload[off : off+4]))
		vl := int(binary.LittleEndian.Uint32(payload[off+4 : off+8]))
		seq := binary.LittleEndian.Uint64(payload[off+8 : off+16])
		flags := payload[off+16]
		if kl < 0 || vl < 0 || off+17+kl+vl > len(payload) {
			return nil, model.ErrCorrupt
		}
		k := string(payload[off+17 : off+17+kl])
		bodyOff := off + 17 + kl
		if k == key {
			return &Record{
				Seq:     seq,
				Key:     key,
				Value:   append([]byte(nil), payload[bodyOff:bodyOff+vl]...),
				Deleted: flags&1 != 0,
			}, nil
		}
		if k > key {
			return nil, model.ErrNotFound
		}
		off = bodyOff + vl
	}
	return nil, model.ErrNotFound
}

// Get 按 key 二分索引并只读目标数据块；找不到返回 model.ErrNotFound。
func (t *Table) Get(key string) (*Record, error) {
	if t.bloom != nil && !t.bloom.MayContain(key) {
		return nil, model.ErrNotFound
	}
	i := sort.Search(len(t.index), func(i int) bool { return t.index[i].lastKey >= key })
	if i >= len(t.index) {
		return nil, model.ErrNotFound
	}
	return t.getFromBlock(t.index[i], key)
}

// Iterator 流式顺序扫描整张表，每次只驻留一个数据块。
type Iterator struct {
	t      *Table
	bi     int
	recs   []Record
	ri     int
	cur    Record
	loaded bool
	err    error
}

// NewIterator 建流式迭代器。
func (t *Table) NewIterator() *Iterator {
	return &Iterator{t: t}
}

// Next 前进到下一条记录。
func (it *Iterator) Next() bool {
	for {
		if it.err != nil {
			return false
		}
		if it.recs != nil && it.ri < len(it.recs) {
			it.cur = it.recs[it.ri]
			it.ri++
			return true
		}
		// 加载下一个块。
		if it.bi >= len(it.t.index) {
			return false
		}
		recs, err := it.t.readBlock(it.t.index[it.bi])
		it.bi++
		if err != nil {
			it.err = err
			return false
		}
		it.recs = recs
		it.ri = 0
	}
}

// Current 返回当前记录（值切片在下一次 Next 加载新块后失效）。
func (it *Iterator) Current() Record { return it.cur }

// Err 返回迭代中的校验/IO 错误。
func (it *Iterator) Err() error { return it.err }

// Stats 是校验结果。
type Stats struct {
	Records uint64
	Blocks  int
	Bytes   int64
	MaxSeq  uint64
	LastKey string
}

// Verify 全量扫描所有块并校验 CRC、帧结构与键序，用于 fsck/崩溃恢复。
func (t *Table) Verify() (Stats, error) {
	var st Stats
	st.Blocks = len(t.index)
	st.MaxSeq = t.footer.maxSeq
	var prev string
	havePrev := false
	for i, e := range t.index {
		recs, err := t.readBlock(e)
		if err != nil {
			return st, err
		}
		for _, r := range recs {
			if havePrev && r.Key <= prev {
				return st, model.ErrCorrupt
			}
			prev = r.Key
			havePrev = true
			st.Records++
			if r.Seq > st.MaxSeq {
				st.MaxSeq = r.Seq
			}
		}
		if len(recs) > 0 {
			st.LastKey = recs[len(recs)-1].Key
		}
		_ = i
	}
	fi, err := t.f.Stat()
	if err == nil {
		st.Bytes = fi.Size()
	}
	if st.Records != t.footer.numRecords {
		return st, model.ErrCorrupt
	}
	return st, nil
}
