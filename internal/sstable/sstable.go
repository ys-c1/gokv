// Package sstable 是有序块文件，支持按 key 二分查找。
package sstable

import (
	"encoding/binary"
	"os"
	"sort"

	"gokv/internal/model"
)

// Writer 写出有序表。
type Writer struct {
	path string
	keys []string
	vals [][]byte
}

// NewWriter 建写入器。
func NewWriter(path string) *Writer { return &Writer{path: path} }

// Add 追加，要求 key 递增。
func (w *Writer) Add(key string, val []byte) error {
	if len(w.keys) > 0 && key <= w.keys[len(w.keys)-1] {
		return model.ErrBadOption
	}
	w.keys = append(w.keys, key)
	w.vals = append(w.vals, append([]byte(nil), val...))
	return nil
}

// Finish 落盘，格式为条数+逐条长度+键+值。
func (w *Writer) Finish() error {
	f, err := os.Create(w.path)
	if err != nil {
		return err
	}
	defer f.Close()
	var head [4]byte
	binary.LittleEndian.PutUint32(head[:], uint32(len(w.keys)))
	if _, err := f.Write(head[:]); err != nil {
		return err
	}
	for i, k := range w.keys {
		var kl, vl [4]byte
		binary.LittleEndian.PutUint32(kl[:], uint32(len(k)))
		binary.LittleEndian.PutUint32(vl[:], uint32(len(w.vals[i])))
		if _, err := f.Write(kl[:]); err != nil {
			return err
		}
		if _, err := f.Write([]byte(k)); err != nil {
			return err
		}
		if _, err := f.Write(vl[:]); err != nil {
			return err
		}
		if _, err := f.Write(w.vals[i]); err != nil {
			return err
		}
	}
	return f.Sync()
}

// Reader 读到内存后二分。
type Reader struct {
	keys []string
	vals [][]byte
}

// Open 打开并解析。
func Open(path string) (*Reader, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	if len(raw) < 4 {
		return nil, model.ErrCorrupt
	}
	n := int(binary.LittleEndian.Uint32(raw[:4]))
	off := 4
	r := &Reader{}
	for i := 0; i < n; i++ {
		if off+4 > len(raw) {
			return nil, model.ErrCorrupt
		}
		kl := int(binary.LittleEndian.Uint32(raw[off : off+4]))
		off += 4
		if off+kl > len(raw) {
			return nil, model.ErrCorrupt
		}
		k := string(raw[off : off+kl])
		off += kl
		if off+4 > len(raw) {
			return nil, model.ErrCorrupt
		}
		vl := int(binary.LittleEndian.Uint32(raw[off : off+4]))
		off += 4
		if off+vl > len(raw) {
			return nil, model.ErrCorrupt
		}
		r.keys = append(r.keys, k)
		r.vals = append(r.vals, raw[off:off+vl])
		off += vl
	}
	return r, nil
}

// Get 二分查找。
func (r *Reader) Get(key string) ([]byte, error) {
	i := sort.SearchStrings(r.keys, key)
	if i >= len(r.keys) || r.keys[i] != key {
		return nil, model.ErrNotFound
	}
	return r.vals[i], nil
}

// Len 返回条数。
func (r *Reader) Len() int { return len(r.keys) }

// Entries 返回全部有序条目（值为副本），供多路归并等整表读取场景使用。
func (r *Reader) Entries() []model.Entry {
	out := make([]model.Entry, len(r.keys))
	for i, k := range r.keys {
		out[i] = model.Entry{Key: k, Value: append([]byte(nil), r.vals[i]...)}
	}
	return out
}
