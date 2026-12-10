package table

import (
	"os"

	"gokv/internal/model"
)

// Writer 把有序 Entry 写成块式 SSTable。
//
// 写入流程：记录先累积进当前数据块，达到 BlockSize 后落盘并登记稀疏索引；
// Finish 时按实际键数构造布隆过滤器，再写索引段、布隆段与固定尾部，fsync。
type Writer struct {
	path      string
	f         *os.File
	blockSize int
	fpr       float64

	block     []byte // 当前块的条目载荷（不含 CRC）
	firstKey  string
	haveBlock bool
	index     []IndexEntry
	keys      []string // 仅用于 Finish 时按真实条数构造布隆
	n         uint64
	offset    int64 // 已写入文件字节数
	minKey    string
	maxKey    string
	finished  bool
}

// WriterOption 调整 Writer 参数。
type WriterOption func(*Writer)

// WithBlockSize 设置目标数据块大小（字节）。
func WithBlockSize(n int) WriterOption {
	return func(w *Writer) {
		if n > 0 {
			w.blockSize = n
		}
	}
}

// WithBloomFPRate 设置布隆目标误判率。
func WithBloomFPRate(p float64) WriterOption {
	return func(w *Writer) {
		if p > 0 && p < 1 {
			w.fpr = p
		}
	}
}

// NewWriter 创建/截断 path 并准备写入。
func NewWriter(path string, opts ...WriterOption) (*Writer, error) {
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return nil, err
	}
	w := &Writer{
		path:      path,
		f:         f,
		blockSize: 16 << 10,
		fpr:       0.01,
	}
	for _, o := range opts {
		o(w)
	}
	return w, nil
}

// Add 追加一条记录，key 必须严格递增；重复或乱序返回 model.ErrBadOption。
// 调用方应保证 key 与 value 在 Add 返回后不再被复用修改。
func (w *Writer) Add(key string, value []byte, deleted bool) error {
	if w.finished {
		return model.ErrClosed
	}
	if key == "" {
		return model.ErrBadOption
	}
	if w.n > 0 && key <= w.maxKey {
		return model.ErrBadOption
	}
	if w.n == 0 {
		w.minKey = key
	}
	w.maxKey = key
	w.n++
	w.keys = append(w.keys, key)

	if !w.haveBlock {
		w.firstKey = key
		w.haveBlock = true
	}
	w.block = appendEntry(w.block, Entry{Key: key, Value: value, Deleted: deleted})
	if len(w.block) >= w.blockSize {
		return w.flushBlock()
	}
	return nil
}

// flushBlock 把当前块（载荷 + CRC）写入文件并登记索引。
func (w *Writer) flushBlock() error {
	if len(w.block) == 0 {
		w.haveBlock = false
		return nil
	}
	payload := w.block
	crc := blockChecksum(payload)
	var crcBuf [4]byte
	putCRC(crcBuf[:], crc)

	blockLen := uint32(len(payload) + 4)
	w.index = append(w.index, IndexEntry{
		FirstKey: w.firstKey,
		Offset:   uint64(w.offset),
		Length:   blockLen,
	})

	if _, err := w.f.Write(payload); err != nil {
		return err
	}
	if _, err := w.f.Write(crcBuf[:]); err != nil {
		return err
	}
	w.offset += int64(blockLen)
	// 复用底层数组：旧内容长度归零后会被覆盖；已落盘数据不受影响。
	w.block = w.block[:0]
	w.haveBlock = false
	return nil
}

func putCRC(b []byte, v uint32) {
	b[0] = byte(v)
	b[1] = byte(v >> 8)
	b[2] = byte(v >> 16)
	b[3] = byte(v >> 24)
}

// Finish 落盘所有元数据并刷盘，返回文件信息。
func (w *Writer) Finish() (*FileInfo, error) {
	if w.finished {
		return nil, model.ErrClosed
	}
	w.finished = true
	if err := w.flushBlock(); err != nil {
		_ = w.f.Close()
		return nil, err
	}

	indexBytes := encodeIndex(w.index)
	indexOff := uint64(w.offset)
	if _, err := w.f.Write(indexBytes); err != nil {
		_ = w.f.Close()
		return nil, err
	}
	w.offset += int64(len(indexBytes))
	indexLen := uint32(len(indexBytes))

	bloom := NewBloom(len(w.keys), w.fpr)
	for _, k := range w.keys {
		bloom.Add(k)
	}
	bloomBytes := bloom.Encode()
	bloomOff := uint64(w.offset)
	if _, err := w.f.Write(bloomBytes); err != nil {
		_ = w.f.Close()
		return nil, err
	}
	w.offset += int64(len(bloomBytes))
	bloomLen := uint32(len(bloomBytes))

	footer := encodeFooter(indexOff, indexLen, bloomOff, bloomLen, w.n)
	if _, err := w.f.Write(footer); err != nil {
		_ = w.f.Close()
		return nil, err
	}
	w.offset += int64(len(footer))

	if err := w.f.Sync(); err != nil {
		_ = w.f.Close()
		return nil, err
	}
	if err := w.f.Close(); err != nil {
		return nil, err
	}
	// 释放仅用于构造布隆的键保留。
	w.keys = nil
	return &FileInfo{
		Path:        w.path,
		NumEntries:  w.n,
		Bytes:       w.offset,
		MinKey:      w.minKey,
		MaxKey:      w.maxKey,
		IndexOffset: indexOff,
		IndexLen:    indexLen,
		BloomOffset: bloomOff,
		BloomLen:    bloomLen,
	}, nil
}

// Abort 关闭并删除未完成文件。
func (w *Writer) Abort() {
	if w.f != nil {
		_ = w.f.Close()
	}
	_ = os.Remove(w.path)
}

// Size 返回已落盘字节加上当前块缓冲的近似大小（不含元数据段），
// 用于压缩时按目标大小切分输出文件。
func (w *Writer) Size() int64 { return w.offset + int64(len(w.block)) }
