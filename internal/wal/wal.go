// Package wal 实现带校验和的追加写日志。
package wal

import (
	"bufio"
	"encoding/binary"
	"hash/crc32"
	"io"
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
	// 追加打开须定位到文件尾，否则后续 Append 会覆盖已有记录。
	if _, err := f.Seek(st.Size(), io.SeekStart); err != nil {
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
// 流式读取，不把整个文件载入内存。
func (w *WAL) Replay(fn func([]byte) error) (int, error) {
	count, _, err := w.replay(fn, false)
	return count, err
}

// Recover 重放有效前缀：遇到损坏或截断的尾部记录时停止，
// 返回已重放条数与有效字节终点，不视为错误。用于崩溃恢复。
func (w *WAL) Recover(fn func([]byte) error) (int, int64, error) {
	return w.replay(fn, true)
}

func (w *WAL) replay(fn func([]byte) error, tolerateTail bool) (int, int64, error) {
	if _, err := w.f.Seek(0, io.SeekStart); err != nil {
		return 0, 0, err
	}
	br := bufio.NewReaderSize(w.f, 1<<20)
	count := 0
	var off int64
	var hdr [8]byte
	for {
		if _, err := io.ReadFull(br, hdr[:]); err != nil {
			if err == io.EOF || (tolerateTail && err == io.ErrUnexpectedEOF) {
				return count, off, nil
			}
			if err == io.ErrUnexpectedEOF {
				return count, off, model.ErrCorrupt
			}
			return count, off, err
		}
		n := int64(binary.LittleEndian.Uint32(hdr[:4]))
		sum := binary.LittleEndian.Uint32(hdr[4:])
		if n <= 0 || n > 1<<31 {
			if tolerateTail {
				return count, off, nil
			}
			return count, off, model.ErrCorrupt
		}
		body := make([]byte, n)
		if _, err := io.ReadFull(br, body); err != nil {
			if tolerateTail && (err == io.EOF || err == io.ErrUnexpectedEOF) {
				return count, off, nil
			}
			if err == io.EOF || err == io.ErrUnexpectedEOF {
				return count, off, model.ErrCorrupt
			}
			return count, off, err
		}
		if crc32.ChecksumIEEE(body) != sum {
			if tolerateTail {
				return count, off, nil
			}
			return count, off, model.ErrCorrupt
		}
		if err := fn(body); err != nil {
			return count, off, err
		}
		count++
		off += 8 + n
	}
}

// Truncate 把日志截断到 size 字节，丢弃尾部无效数据。
func (w *WAL) Truncate(size int64) error {
	if err := w.f.Truncate(size); err != nil {
		return err
	}
	if _, err := w.f.Seek(size, io.SeekStart); err != nil {
		return err
	}
	w.n = size
	return nil
}

// Sync 刷盘；Size 返回当前字节数。
func (w *WAL) Sync() error { return w.f.Sync() }
func (w *WAL) Size() int64 { return w.n }

// Name 返回日志文件路径。
func (w *WAL) Name() string { return w.f.Name() }

func (w *WAL) Close() error { return w.f.Close() }
