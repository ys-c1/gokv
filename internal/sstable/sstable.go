// Package sstable 是有序块文件，支持按 key 二分查找。
//
// 格式 v2：数据记录区 + 索引区 + 页脚。
//
//	数据记录：klen(4) key vlen(4) val，vlen==0xFFFFFFFF 表示墓碑
//	索引区：count(4)，逐条 klen(4) key valOffset(8) vlen(4)
//	页脚：indexOffset(8) magic(8)
//
// 打开时只读索引，按键二分后 pread 取值，内存占用与文件大小无关。
package sstable

import (
	"bufio"
	"encoding/binary"
	"io"
	"os"
	"sort"

	"gokv/internal/model"
)

const (
	tombstone = 0xFFFFFFFF
	magic     = uint64(0x474F4B5653535431) // "GOKVSST1"
	footerLen = 16
)

// Writer 流式写出有序表。
type Writer struct {
	path    string
	f       *os.File
	bw      *bufio.Writer
	off     int64
	last    string
	hasLast bool
	keys    []string
	offs    []int64
	vlens   []uint32
	err     error
}

// NewWriter 建写入器。
func NewWriter(path string) *Writer { return &Writer{path: path} }

func (w *Writer) lazyOpen() error {
	if w.err != nil {
		return w.err
	}
	if w.f == nil {
		f, err := os.Create(w.path)
		if err != nil {
			w.err = err
			return err
		}
		w.f = f
		w.bw = bufio.NewWriterSize(f, 1<<20)
	}
	return nil
}

func (w *Writer) write(p []byte) error {
	if w.err != nil {
		return w.err
	}
	if err := w.lazyOpen(); err != nil {
		return err
	}
	if _, err := w.bw.Write(p); err != nil {
		w.err = err
		return err
	}
	w.off += int64(len(p))
	return nil
}

// Add 追加，要求 key 递增。
func (w *Writer) Add(key string, val []byte) error {
	return w.add(key, val, false)
}

// AddEntry 追加一条记录，Deleted 时写墓碑。
func (w *Writer) AddEntry(e model.Entry) error {
	return w.add(e.Key, e.Value, e.Deleted)
}

func (w *Writer) add(key string, val []byte, deleted bool) error {
	if w.err != nil {
		return w.err
	}
	if w.hasLast && key <= w.last {
		return model.ErrBadOption // 乱序不污染写入器，后续记录仍可写
	}
	w.last, w.hasLast = key, true

	var hdr [4]byte
	binary.LittleEndian.PutUint32(hdr[:], uint32(len(key)))
	if err := w.write(hdr[:]); err != nil {
		return err
	}
	if err := w.write([]byte(key)); err != nil {
		return err
	}
	vlen := uint32(len(val))
	if deleted {
		vlen = tombstone
	}
	binary.LittleEndian.PutUint32(hdr[:], vlen)
	if err := w.write(hdr[:]); err != nil {
		return err
	}
	valOff := w.off
	if !deleted {
		if err := w.write(val); err != nil {
			return err
		}
	}
	w.keys = append(w.keys, key)
	w.offs = append(w.offs, valOff)
	w.vlens = append(w.vlens, vlen)
	return nil
}

// Finish 写索引与页脚后落盘。
func (w *Writer) Finish() error {
	if w.err != nil {
		return w.err
	}
	if err := w.lazyOpen(); err != nil {
		return err
	}
	indexOff := w.off
	var buf [8]byte
	binary.LittleEndian.PutUint32(buf[:4], uint32(len(w.keys)))
	if err := w.write(buf[:4]); err != nil {
		return err
	}
	for i, k := range w.keys {
		binary.LittleEndian.PutUint32(buf[:4], uint32(len(k)))
		if err := w.write(buf[:4]); err != nil {
			return err
		}
		if err := w.write([]byte(k)); err != nil {
			return err
		}
		binary.LittleEndian.PutUint64(buf[:8], uint64(w.offs[i]))
		if err := w.write(buf[:8]); err != nil {
			return err
		}
		binary.LittleEndian.PutUint32(buf[:4], w.vlens[i])
		if err := w.write(buf[:4]); err != nil {
			return err
		}
	}
	binary.LittleEndian.PutUint64(buf[:8], uint64(indexOff))
	if err := w.write(buf[:8]); err != nil {
		return err
	}
	binary.LittleEndian.PutUint64(buf[:8], magic)
	if err := w.write(buf[:8]); err != nil {
		return err
	}
	if err := w.bw.Flush(); err != nil {
		w.err = err
		return err
	}
	if err := w.f.Sync(); err != nil {
		w.err = err
		return err
	}
	err := w.f.Close()
	w.f = nil
	if err != nil {
		w.err = err
	}
	return err
}

// Reader 只载索引，取值走 pread。
type Reader struct {
	f       *os.File
	keys    []string
	offs    []int64
	vlens   []uint32
	dataEnd int64
}

// Open 打开并解析索引（不读数据区）。
func Open(path string) (*Reader, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	st, err := f.Stat()
	if err != nil {
		f.Close()
		return nil, err
	}
	size := st.Size()
	if size < footerLen+4 {
		f.Close()
		return nil, model.ErrCorrupt
	}
	var foot [footerLen]byte
	if _, err := f.ReadAt(foot[:], size-footerLen); err != nil {
		f.Close()
		return nil, err
	}
	if binary.LittleEndian.Uint64(foot[8:]) != magic {
		f.Close()
		return nil, model.ErrCorrupt
	}
	indexOff := int64(binary.LittleEndian.Uint64(foot[:8]))
	if indexOff < 0 || indexOff+4 > size-footerLen {
		f.Close()
		return nil, model.ErrCorrupt
	}
	indexLen := size - footerLen - indexOff
	raw := make([]byte, indexLen)
	if _, err := f.ReadAt(raw, indexOff); err != nil {
		f.Close()
		return nil, err
	}
	r := &Reader{f: f, dataEnd: indexOff}
	off := 0
	n := int(binary.LittleEndian.Uint32(raw[:4]))
	off += 4
	for i := 0; i < n; i++ {
		if off+4 > len(raw) {
			f.Close()
			return nil, model.ErrCorrupt
		}
		kl := int(binary.LittleEndian.Uint32(raw[off : off+4]))
		off += 4
		if off+kl+12 > len(raw) {
			f.Close()
			return nil, model.ErrCorrupt
		}
		r.keys = append(r.keys, string(raw[off:off+kl]))
		off += kl
		r.offs = append(r.offs, int64(binary.LittleEndian.Uint64(raw[off:off+8])))
		off += 8
		r.vlens = append(r.vlens, binary.LittleEndian.Uint32(raw[off:off+4]))
		off += 4
	}
	return r, nil
}

func (r *Reader) find(key string) (int, bool) {
	i := sort.SearchStrings(r.keys, key)
	if i >= len(r.keys) || r.keys[i] != key {
		return 0, false
	}
	return i, true
}

// Get 二分查找。
func (r *Reader) Get(key string) ([]byte, error) {
	v, deleted, err := r.GetEntry(key)
	if err != nil {
		return nil, err
	}
	if deleted {
		return nil, model.ErrNotFound
	}
	return v, nil
}

// GetEntry 查找并区分墓碑。
func (r *Reader) GetEntry(key string) (val []byte, deleted bool, err error) {
	i, ok := r.find(key)
	if !ok {
		return nil, false, model.ErrNotFound
	}
	if r.vlens[i] == tombstone {
		return nil, true, nil
	}
	buf := make([]byte, r.vlens[i])
	if _, err := r.f.ReadAt(buf, r.offs[i]); err != nil {
		return nil, false, err
	}
	return buf, false, nil
}

// Len 返回条数。
func (r *Reader) Len() int { return len(r.keys) }

// Close 关闭底层文件。
func (r *Reader) Close() error { return r.f.Close() }

// Name 返回文件路径。
func (r *Reader) Name() string { return r.f.Name() }

// Iter 顺序迭代数据区，用于压缩合并，内存占用恒定。
type Iter struct {
	r   *Reader
	off int64
	cur model.Entry
	ok  bool
	err error
}

// NewIter 建顺序迭代器。
func (r *Reader) NewIter() *Iter {
	return &Iter{r: r}
}

// Next 前进一条，返回 false 表示结束或出错（见 Err）。
func (it *Iter) Next() bool {
	var hdr [4]byte
	if _, err := it.r.f.ReadAt(hdr[:], it.off); err != nil {
		if err != io.EOF {
			it.err = err
		}
		return false
	}
	if it.off >= it.r.dataEnd {
		return false
	}
	kl := int64(binary.LittleEndian.Uint32(hdr[:]))
	if kl <= 0 || it.off+4+kl+4 > it.r.dataEnd {
		it.err = model.ErrCorrupt
		return false
	}
	kbuf := make([]byte, kl)
	if _, err := it.r.f.ReadAt(kbuf, it.off+4); err != nil {
		it.err = err
		return false
	}
	if _, err := it.r.f.ReadAt(hdr[:], it.off+4+kl); err != nil {
		it.err = err
		return false
	}
	vlen := binary.LittleEndian.Uint32(hdr[:])
	it.off += 4 + kl + 4
	if vlen == tombstone {
		it.cur = model.Entry{Key: string(kbuf), Deleted: true}
		return true
	}
	if it.off+int64(vlen) > it.r.dataEnd {
		it.err = model.ErrCorrupt
		return false
	}
	vbuf := make([]byte, vlen)
	if _, err := it.r.f.ReadAt(vbuf, it.off); err != nil {
		it.err = err
		return false
	}
	it.off += int64(vlen)
	it.cur = model.Entry{Key: string(kbuf), Value: vbuf}
	return true
}

// Entry 返回当前条目。
func (it *Iter) Entry() model.Entry { return it.cur }

// Err 返回迭代错误。
func (it *Iter) Err() error { return it.err }
