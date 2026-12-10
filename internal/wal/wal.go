// Package wal 实现带校验和的追加写日志。
//
// 一条记录 = 4 字节长度 + 4 字节 CRC32 + 载荷。帧头与载荷在一次 Write
// 系统调用里提交，避免半截帧落在两条好记录之间；任何写失败都把文件
// 截断回最后一条完整记录，保证 Replay 要么看到完整记录，要么只在文件
// 尾部看到残缺（崩溃恢复时按损坏尾部丢弃处理）。
package wal

import (
	"encoding/binary"
	"errors"
	"hash/crc32"
	"io"
	"os"
	"syscall"

	"gokv/internal/model"
)

const hdrSize = 8

// WAL 是日志文件。
type WAL struct {
	f *os.File
	n int64
	// writer 是实际落盘目标，默认就是 f；测试可替换成故障注入文件。
	writer io.Writer
}

// Create 新建或截断。
func Create(path string) (*WAL, error) {
	f, err := os.Create(path)
	if err != nil {
		return nil, err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return nil, err
	}
	return &WAL{f: f, writer: f}, nil
}

// Open 追加打开，不做修复；严格校验用 Replay，容忍尾部损坏用 OpenRepair。
func Open(path string) (*WAL, error) {
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o644)
	if err != nil {
		return nil, err
	}
	st, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return nil, err
	}
	return &WAL{f: f, n: st.Size(), writer: f}, nil
}

// openWithFile 包一个已打开文件，供故障注入测试使用（不导出）。
func openWithFile(f *os.File) *WAL {
	return &WAL{f: f, n: 0, writer: f}
}

// Append 原子写一条记录。返回错误时文件已截断到写入前的偏移，
// 调用方可以把这次写入当作从未发生；空间不足由上层统一映射成 ErrNoSpace。
func (w *WAL) Append(payload []byte) error {
	if len(payload) == 0 {
		return model.ErrBadOption
	}
	if uint64(len(payload)) > uint64(^uint32(0)) {
		return model.ErrBadOption
	}
	frame := make([]byte, hdrSize+len(payload))
	binary.LittleEndian.PutUint32(frame[:4], uint32(len(payload)))
	binary.LittleEndian.PutUint32(frame[4:8], crc32.ChecksumIEEE(payload))
	copy(frame[8:], payload)

	mark := w.n
	if err := w.f.Truncate(mark); err != nil {
		return err
	}
	k, err := w.writer.Write(frame)
	if err != nil {
		_ = w.f.Truncate(mark)
		return err
	}
	if k != len(frame) {
		_ = w.f.Truncate(mark)
		return io.ErrShortWrite
	}
	w.n = mark + int64(len(frame))
	return nil
}

// Replay 顺序重放，遇到任何校验失败返回已读条数与 ErrCorrupt。
func (w *WAL) Replay(fn func([]byte) error) (int, error) {
	buf, err := os.ReadFile(w.f.Name())
	if err != nil {
		return 0, err
	}
	count, _, err := replay(buf, fn, false)
	return count, err
}

// OpenRepair 打开日志，丢弃末尾不完整或 CRC 不匹配的帧，并把修复后的
// 长度截断落盘。崩溃恢复路径使用：成功提交（Sync 返回）之前的记录本就
// 不允许存在，截断尾部不会丢失任何已确认写入。
func OpenRepair(path string) (*WAL, int, error) {
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o644)
	if err != nil {
		return nil, 0, err
	}
	buf, err := io.ReadAll(f)
	if err != nil {
		_ = f.Close()
		return nil, 0, err
	}
	count, good, rerr := replay(buf, func([]byte) error { return nil }, true)
	if rerr != nil {
		_ = f.Close()
		return nil, count, rerr
	}
	if int64(good) != int64(len(buf)) {
		if err := f.Truncate(int64(good)); err != nil {
			_ = f.Close()
			return nil, count, err
		}
		if err := f.Sync(); err != nil {
			_ = f.Close()
			return nil, count, err
		}
	}
	return &WAL{f: f, n: int64(good), writer: f}, count, nil
}

// replay 解析缓冲。tolerantTail=true 时把尾部解析/校验失败当作日志结束
// （返回 good 字节数且 err==nil）；false 时严格返回 ErrCorrupt。
func replay(buf []byte, fn func([]byte) error, tolerantTail bool) (count, good int, err error) {
	off := 0
	for {
		if off == len(buf) {
			return count, off, nil
		}
		if off+hdrSize > len(buf) {
			if tolerantTail {
				return count, off, nil
			}
			return count, off, model.ErrCorrupt
		}
		n := int(binary.LittleEndian.Uint32(buf[off : off+4]))
		sum := binary.LittleEndian.Uint32(buf[off+4 : off+8])
		if n <= 0 || off+hdrSize+n > len(buf) {
			if tolerantTail {
				return count, off, nil
			}
			return count, off, model.ErrCorrupt
		}
		body := buf[off+hdrSize : off+hdrSize+n]
		if crc32.ChecksumIEEE(body) != sum {
			if tolerantTail {
				return count, off, nil
			}
			return count, off, model.ErrCorrupt
		}
		if err := fn(body); err != nil {
			return count, off, err
		}
		count++
		off += hdrSize + n
	}
}

// Reset 清空日志并落盘，用于 flush 成功后丢弃已进 SST 的记录。
func (w *WAL) Reset() error {
	if err := w.f.Truncate(0); err != nil {
		return err
	}
	if _, err := w.f.Seek(0, io.SeekStart); err != nil {
		return err
	}
	w.n = 0
	return w.f.Sync()
}

// Sync 刷盘；Size 返回当前字节数。
func (w *WAL) Sync() error  { return w.f.Sync() }
func (w *WAL) Size() int64  { return w.n }
func (w *WAL) Name() string { return w.f.Name() }
func (w *WAL) Close() error { return w.f.Close() }

// IsNoSpace 判断错误是否为系统层面的空间不足（ENOSPC/EDQUOT），
// 引擎据此统一映射成 model.ErrNoSpace。
func IsNoSpace(err error) bool {
	return errors.Is(err, syscall.ENOSPC) || errors.Is(err, syscall.EDQUOT)
}
