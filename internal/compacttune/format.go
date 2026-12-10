package compacttune

import (
	"io"
	"os"
	"sort"
	"sync/atomic"
)

// 表文件格式（小端）：
//
//	数据块序列，每块 = [payloadLen u32][crc32(payload) u32][payload]
//	payload 为若干 encodeRecord 帧；
//	索引区 = 若干索引项：[firstKeyLen u32][firstKey][blockOffset u64][blockLen u32]；
//	定长页脚 20 字节 = [indexOffset u64][indexLen u32][indexCRC u32][magic 4]。
//
// 每个数据块与索引区都有 CRC，Open/Lookup/Verify 都会校验，强杀留下的
// 半截文件要么无法通过校验（不会被 manifest 引用），要么在恢复时被清理。

const (
	tableMagic     = "GOKVCT01" // 8 字节，含版本
	footerMagic    = "FTR1"     // 4 字节
	footerSize     = 20
	blockHeaderSz  = 8
	defaultBlockSz = 32 << 10
)

// writeCounter 统计真正写入文件的字节数（含帧头/块头/索引/页脚），
// 作为写放大的分子：进程向磁盘写出的全部字节。
type writeCounter struct {
	n *atomic.Int64
}

func (c *writeCounter) Write(p []byte) (int, error) {
	c.n.Add(int64(len(p)))
	return len(p), nil
}

// countingFile 把 Write 字节同时计入计数器；WriteAt 不走它（本格式顺序写）。
type countingFile struct {
	*os.File
	cnt *writeCounter
}

func (f *countingFile) Write(p []byte) (int, error) {
	n, err := f.File.Write(p)
	if n > 0 {
		f.cnt.n.Add(int64(n))
	}
	return n, err
}

type blockIndex struct {
	firstKey string
	offset   int64 // 块头在文件中的偏移
	length   int   // 块头 + payload 总长度
}

// TableWriter 流式写一张有序表；Add 的 key 必须严格递增。
type TableWriter struct {
	f         *countingFile
	path      string
	blockSz   int
	payload   []byte
	blocks    []blockIndex
	lastKey   string
	hasLast   bool
	finished  bool
	records   int
}

// NewTableWriter 创建（并截断）path。counter 为 nil 时不统计。
func NewTableWriter(path string, blockSz int, counter *atomic.Int64) (*TableWriter, error) {
	if blockSz <= 0 {
		blockSz = defaultBlockSz
	}
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return nil, err
	}
	var wc *writeCounter
	if counter != nil {
		wc = &writeCounter{n: counter}
	}
	return &TableWriter{
		f:       &countingFile{File: f, cnt: wc},
		path:    path,
		blockSz: blockSz,
		payload: make([]byte, 0, blockSz),
	}, nil
}

// Add 追加一条记录。
func (w *TableWriter) Add(r Record) error {
	if w.finished {
		return errCorrupt("表已 Finish")
	}
	if w.hasLast && r.Key <= w.lastKey {
		return errCorrupt("表记录未按 key 严格递增: " + r.Key)
	}
	frame := encodeRecord(r)
	// 单条记录超过块目标时独占一块。
	if len(w.payload) > 0 && len(w.payload)+len(frame) > w.blockSz {
		if err := w.flushBlock(); err != nil {
			return err
		}
	}
	w.payload = append(w.payload, frame...)
	w.lastKey = r.Key
	w.hasLast = true
	w.records++
	return nil
}

func (w *TableWriter) flushBlock() error {
	if len(w.payload) == 0 {
		return nil
	}
	offset, err := w.f.Seek(0, io.SeekCurrent)
	if err != nil {
		return err
	}
	var hdr [blockHeaderSz]byte
	putU32(hdr[0:4], uint32(len(w.payload)))
	putU32(hdr[4:8], crc32Bytes(w.payload))
	if _, err := w.f.Write(hdr[:]); err != nil {
		return err
	}
	if _, err := w.f.Write(w.payload); err != nil {
		return err
	}
	firstKey := w.firstKeyOfBlock()
	w.blocks = append(w.blocks, blockIndex{firstKey: firstKey, offset: offset, length: blockHeaderSz + len(w.payload)})
	w.payload = w.payload[:0]
	return nil
}

// firstKeyOfBlock 从当前 payload 解出第一条记录的 key（payload 至少有一帧）。
func (w *TableWriter) firstKeyOfBlock() string {
	r, _, err := decodeRecord(w.payload)
	if err != nil {
		return w.lastKey
	}
	return r.Key
}

// Finish 写最后一块、索引区与页脚，fsync 后关闭。
func (w *TableWriter) Finish() error {
	if w.finished {
		return nil
	}
	if err := w.flushBlock(); err != nil {
		return err
	}
	indexOffset, err := w.f.Seek(0, io.SeekCurrent)
	if err != nil {
		return err
	}
	var index []byte
	for _, b := range w.blocks {
		var lb [4]byte
		putU32(lb[:], uint32(len(b.firstKey)))
		index = append(index, lb[:]...)
		index = append(index, b.firstKey...)
		var ob [8]byte
		putU64(ob[:], uint64(b.offset))
		index = append(index, ob[:]...)
		var ll [4]byte
		putU32(ll[:], uint32(b.length))
		index = append(index, ll[:]...)
	}
	if _, err := w.f.Write(index); err != nil {
		return err
	}
	var footer [footerSize]byte
	putU64(footer[0:8], uint64(indexOffset))
	putU32(footer[8:12], uint32(len(index)))
	putU32(footer[12:16], crc32Bytes(index))
	copy(footer[16:20], footerMagic)
	if _, err := w.f.Write(footer[:]); err != nil {
		return err
	}
	if err := w.f.Sync(); err != nil {
		return err
	}
	if err := w.f.Close(); err != nil {
		return err
	}
	w.finished = true
	return nil
}

// Abort 关闭并删除未完成的表文件（取消/失败路径）。
func (w *TableWriter) Abort() {
	_ = w.f.Close()
	_ = os.Remove(w.path)
}

// TableReader 打开一张表，索引常驻内存（每 32KiB 一块，索引很小）。
type TableReader struct {
	path  string
	f     *os.File
	size  int64
	index []blockIndex
}

// OpenTable 校验页脚与索引 CRC 后打开。
func OpenTable(path string) (*TableReader, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	st, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return nil, err
	}
	if st.Size() < footerSize+len(tableMagic) {
		_ = f.Close()
		return nil, errCorrupt(path + " 尺寸过小")
	}
	var footer [footerSize]byte
	if _, err := f.ReadAt(footer[:], st.Size()-footerSize); err != nil {
		_ = f.Close()
		return nil, err
	}
	if string(footer[16:20]) != footerMagic {
		_ = f.Close()
		return nil, errCorrupt(path + " 页脚魔数不符")
	}
	indexOffset := int64(getU64(footer[0:8]))
	indexLen := int(getU32(footer[8:12]))
	indexCRC := getU32(footer[12:16])
	if indexOffset < 0 || indexLen <= 0 || indexOffset+int64(indexLen)+footerSize > st.Size() {
		_ = f.Close()
		return nil, errCorrupt(path + " 索引区间越界")
	}
	indexBuf := make([]byte, indexLen)
	if _, err := f.ReadAt(indexBuf, indexOffset); err != nil {
		_ = f.Close()
		return nil, err
	}
	if crc32Bytes(indexBuf) != indexCRC {
		_ = f.Close()
		return nil, errCorrupt(path + " 索引 CRC 不符")
	}
	idx, err := parseIndex(indexBuf)
	if err != nil {
		_ = f.Close()
		return nil, err
	}
	return &TableReader{path: path, f: f, size: st.Size(), index: idx}, nil
}

func parseIndex(b []byte) ([]blockIndex, error) {
	var out []blockIndex
	off := 0
	for off < len(b) {
		if off+4 > len(b) {
			return nil, errCorrupt("索引项长度非法")
		}
		kl := int(getU32(b[off : off+4]))
		off += 4
		if off+kl+16 > len(b) {
			return nil, errCorrupt("索引项越界")
		}
		fk := string(b[off : off+kl])
		off += kl
		bo := int64(getU64(b[off : off+8]))
		off += 8
		bl := int(getU32(b[off : off+4]))
		off += 4
		out = append(out, blockIndex{firstKey: fk, offset: bo, length: bl})
	}
	return out, nil
}

// Path 返回文件路径。
func (r *TableReader) Path() string { return r.path }

// Size 返回文件字节数。
func (r *TableReader) Size() int64 { return r.size }

// Blocks 返回数据块数。
func (r *TableReader) Blocks() int { return len(r.index) }

// Close 关闭文件。
func (r *TableReader) Close() error { return r.f.Close() }

// readBlock 读取并校验指定索引块，返回解码后的记录。
func (r *TableReader) readBlock(b blockIndex) ([]Record, error) {
	hdr := make([]byte, blockHeaderSz)
	if _, err := r.f.ReadAt(hdr, b.offset); err != nil {
		return nil, err
	}
	plen := int(getU32(hdr[0:4]))
	crc := getU32(hdr[4:8])
	if blockHeaderSz+plen > b.length {
		return nil, errCorrupt(r.path + " 块长度不一致")
	}
	payload := make([]byte, plen)
	if _, err := r.f.ReadAt(payload, b.offset+blockHeaderSz); err != nil {
		return nil, err
	}
	if crc32Bytes(payload) != crc {
		return nil, errCorrupt(r.path + " 数据块 CRC 不符")
	}
	var recs []Record
	for off := 0; off < len(payload); {
		rec, n, err := decodeRecord(payload[off:])
		if err != nil {
			return nil, err
		}
		recs = append(recs, rec)
		off += n
	}
	return recs, nil
}

// Lookup 按 key 二分定位候选块并精确查找；表内 key 唯一。
func (r *TableReader) Lookup(key string) (Record, bool, error) {
	i := sort.Search(len(r.index), func(i int) bool { return r.index[i].firstKey > key }) - 1
	if i < 0 {
		return Record{}, false, nil
	}
	recs, err := r.readBlock(r.index[i])
	if err != nil {
		return Record{}, false, err
	}
	for _, rec := range recs {
		if rec.Key == key {
			return rec, true, nil
		}
		if rec.Key > key {
			break
		}
	}
	return Record{}, false, nil
}

// Scan 按 key 序流式遍历全部记录。
func (r *TableReader) Scan(fn func(Record) error) error {
	for _, b := range r.index {
		recs, err := r.readBlock(b)
		if err != nil {
			return err
		}
		for _, rec := range recs {
			if err := fn(rec); err != nil {
				return err
			}
		}
	}
	return nil
}

// VerifyChecksums 重读所有数据块校验 CRC 并完整解码，返回块数与记录数。
func (r *TableReader) VerifyChecksums() (blocks, records int, err error) {
	for _, b := range r.index {
		recs, err := r.readBlock(b)
		if err != nil {
			return blocks, records, err
		}
		blocks++
		records += len(recs)
	}
	return blocks, records, nil
}

// tableCursor 顺序游标，供多路归并使用；每次只驻留一个块。
type tableCursor struct {
	r      *TableReader
	bi     int
	recs   []Record
	ri     int
}

func newTableCursor(r *TableReader) *tableCursor { return &tableCursor{r: r} }

// next 返回下一条记录；ok=false 表示耗尽。
func (c *tableCursor) next() (Record, bool, error) {
	for c.ri >= len(c.recs) {
		if c.bi >= len(c.r.index) {
			return Record{}, false, nil
		}
		recs, err := c.r.readBlock(c.r.index[c.bi])
		if err != nil {
			return Record{}, false, err
		}
		c.bi++
		c.recs = recs
		c.ri = 0
	}
	rec := c.recs[c.ri]
	c.ri++
	return rec, true, nil
}
