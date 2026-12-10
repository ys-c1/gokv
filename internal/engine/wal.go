package engine

import (
	"encoding/binary"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sync"
)

// WAL 记录格式：magic(1) + op(1) + lsn(8) + keyLen(4) + valLen(4) + key + val + crc(4)
// crc 覆盖 op..val。FSync 由 walGroup 的 leader 按代次批量执行。

const (
	walMagic  = 0xA7
	walPut    = 1
	walDelete = 2
)

type walEntry struct {
	lsn uint64
	del bool
	key string
	val []byte
}

func walFrame(dst []byte, e walEntry) []byte {
	n := 18 + len(e.key) + len(e.val) + 4
	if cap(dst) < n {
		dst = make([]byte, n)
	}
	dst = dst[:n]
	dst[0] = walMagic
	if e.del {
		dst[1] = walDelete
	} else {
		dst[1] = walPut
	}
	binary.LittleEndian.PutUint64(dst[2:10], e.lsn)
	binary.LittleEndian.PutUint32(dst[10:14], uint32(len(e.key)))
	binary.LittleEndian.PutUint32(dst[14:18], uint32(len(e.val)))
	copy(dst[18:], e.key)
	copy(dst[18+len(e.key):], e.val)
	sum := crc32.ChecksumIEEE(dst[1 : 18+len(e.key)+len(e.val)])
	binary.LittleEndian.PutUint32(dst[18+len(e.key)+len(e.val):], sum)
	return dst
}

// decodeWAL 从 b 解析一帧，返回占用的字节数与记录。
func decodeWAL(b []byte) (int, walEntry, bool) {
	if len(b) < 18+4 {
		return 0, walEntry{}, false
	}
	if b[0] != walMagic {
		return 0, walEntry{}, false
	}
	kl := int(binary.LittleEndian.Uint32(b[10:14]))
	vl := int(binary.LittleEndian.Uint32(b[14:18]))
	n := 18 + kl + vl + 4
	if kl < 0 || vl < 0 || len(b) < n {
		return 0, walEntry{}, false
	}
	sum := crc32.ChecksumIEEE(b[1 : 18+kl+vl])
	if binary.LittleEndian.Uint32(b[18+kl+vl:n]) != sum {
		return 0, walEntry{}, false
	}
	e := walEntry{lsn: binary.LittleEndian.Uint64(b[2:10]), del: b[1] == walDelete, key: string(b[18 : 18+kl])}
	if vl > 0 {
		e.val = append([]byte(nil), b[18+kl:18+kl+vl]...)
	}
	return n, e, true
}

// walFile 是一个追加日志文件，带组提交同步。
type walFile struct {
	f      *os.File
	gen    uint64
	mu     sync.Mutex
	size   int64
	synced uint64 // 已同步到的最大 lsn
	syncMu sync.Mutex
}

func openWALFile(dir string, gen uint64) (*walFile, error) {
	path := filepath.Join(dir, walName(gen))
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0o644)
	if err != nil {
		return nil, err
	}
	st, err := f.Stat()
	if err != nil {
		f.Close()
		return nil, err
	}
	return &walFile{f: f, gen: gen, size: st.Size()}, nil
}

func (w *walFile) appendAndSync(frames []byte, lsn uint64, sync bool) error {
	w.mu.Lock()
	_, err := w.f.Write(frames)
	if err == nil {
		w.size += int64(len(frames))
	}
	w.mu.Unlock()
	if err != nil {
		return err
	}
	if !sync {
		return nil
	}
	w.syncMu.Lock()
	defer w.syncMu.Unlock()
	if w.synced >= lsn {
		// 同组的其他 leader 已经同步到更靠后的位点。
		return nil
	}
	if err := w.f.Sync(); err != nil {
		return err
	}
	w.synced = lsn
	return nil
}

func (w *walFile) close() error { return w.f.Close() }

// replayWAL 顺序重放，忽略尾部不完整或校验失败的帧，返回最后一条有效 lsn。
func replayWAL(path string, fn func(walEntry)) (uint64, error) {
	f, err := os.Open(path)
	if err != nil {
		if os.IsNotExist(err) {
			return 0, nil
		}
		return 0, err
	}
	defer f.Close()
	br := io.NewSectionReader(f, 0, 1<<62)
	buf := make([]byte, 128<<10)
	var tail []byte
	var maxLSN uint64
	for {
		n, err := br.Read(buf)
		if n > 0 {
			tail = append(tail, buf[:n]...)
			off := 0
			for {
				m, e, ok := decodeWAL(tail[off:])
				if !ok {
					break
				}
				fn(e)
				if e.lsn > maxLSN {
					maxLSN = e.lsn
				}
				off += m
			}
			tail = append(tail[:0], tail[off:]...)
			if len(tail) > 64<<20 {
				return maxLSN, nil // 尾部坏帧过大，按有效前缀停止。
			}
		}
		if err != nil {
			if err == io.EOF {
				return maxLSN, nil
			}
			return maxLSN, err
		}
	}
}
