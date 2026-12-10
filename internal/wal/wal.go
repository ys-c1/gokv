// Package wal 实现带校验和的追加写日志。
package wal

import (
	"encoding/binary"
	"hash/crc32"
	"os"

	"gokv/internal/model"
)

// WAL 是日志文件。
type WAL struct {
	f *os.File
	n int64
}

// Create 新建或截断。
func Create(path string) (*WAL, error) {
	f, err := os.Create(path)
	if err != nil {
		return nil, err
	}
	return &WAL{f: f}, nil
}

// Open 追加打开。
func Open(path string) (*WAL, error) {
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o644)
	if err != nil {
		return nil, err
	}
	st, err := f.Stat()
	if err != nil {
		return nil, err
	}
	return &WAL{f: f, n: st.Size()}, nil
}

// Append 写一条记录，格式为长度+校验和+载荷。
func (w *WAL) Append(payload []byte) error {
	if len(payload) == 0 {
		return model.ErrBadOption
	}
	var hdr [8]byte
	binary.LittleEndian.PutUint32(hdr[:4], uint32(len(payload)))
	binary.LittleEndian.PutUint32(hdr[4:], crc32.ChecksumIEEE(payload))
	if _, err := w.f.Write(hdr[:]); err != nil {
		return err
	}
	if _, err := w.f.Write(payload); err != nil {
		return err
	}
	w.n += int64(len(hdr) + len(payload))
	return nil
}

// Replay 顺序重放，遇到校验失败返回已读条数与 ErrCorrupt。
func (w *WAL) Replay(fn func([]byte) error) (int, error) {
	buf, err := os.ReadFile(w.f.Name())
	if err != nil {
		return 0, err
	}
	count := 0
	for off := 0; off+8 <= len(buf); {
		n := int(binary.LittleEndian.Uint32(buf[off : off+4]))
		sum := binary.LittleEndian.Uint32(buf[off+4 : off+8])
		off += 8
		if n <= 0 || off+n > len(buf) {
			return count, model.ErrCorrupt
		}
		body := buf[off : off+n]
		if crc32.ChecksumIEEE(body) != sum {
			return count, model.ErrCorrupt
		}
		if err := fn(body); err != nil {
			return count, err
		}
		count++
		off += n
	}
	return count, nil
}

// Sync 刷盘；Size 返回当前字节数。
func (w *WAL) Sync() error  { return w.f.Sync() }
func (w *WAL) Size() int64  { return w.n }
func (w *WAL) Close() error { return w.f.Close() }
