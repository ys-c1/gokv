package compress

import (
	"encoding/binary"
	"fmt"
	"io"
	"os"
	"sync"
)

// ContainerMagic 是压缩容器文件的 8 字节头。容器由文件头 +
// 若干 [u32 线帧长度][块帧] 顺序拼接而成，块帧自身带 magic/CRC，
// 所以容器层不需要索引也能顺序读完并逐块校验。
const ContainerMagic = "GOKVCMP1"

// SliceSink 把块帧保存在内存切片里，用于单元测试与并发核对。
type SliceSink struct {
	mu     sync.Mutex
	frames [][]byte
	bytes  int64
}

// NewSliceSink 建内存 sink。
func NewSliceSink() *SliceSink { return &SliceSink{} }

// WriteFrame 实现 FrameSink。
func (s *SliceSink) WriteFrame(frame []byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	cp := make([]byte, len(frame))
	copy(cp, frame)
	s.frames = append(s.frames, cp)
	s.bytes += int64(len(frame))
	return nil
}

// Frames 返回全部块帧的拷贝（切片头与底层帧都复制）。
func (s *SliceSink) Frames() [][]byte {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([][]byte, len(s.frames))
	for i, f := range s.frames {
		cp := make([]byte, len(f))
		copy(cp, f)
		out[i] = cp
	}
	return out
}

// Bytes 返回块帧字节合计（不含容器长度前缀）。
func (s *SliceSink) Bytes() int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.bytes
}

// FileSink 把块帧顺序写入真实文件，带容器头与每帧长度前缀，
// 内部互斥保证多个分片 goroutine 并发 WriteFrame 不交错。
type FileSink struct {
	mu   sync.Mutex
	f    *os.File
	size int64 // 已写入文件的字节数（含容器头与长度前缀）
}

// NewFileSink 创建（截断）path 并写容器头。
func NewFileSink(path string) (*FileSink, error) {
	f, err := os.Create(path)
	if err != nil {
		return nil, err
	}
	n, err := f.WriteString(ContainerMagic)
	if err != nil {
		_ = f.Close()
		return nil, err
	}
	return &FileSink{f: f, size: int64(n)}, nil
}

// WriteFrame 实现 FrameSink：[u32 len][frame]。
func (s *FileSink) WriteFrame(frame []byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	var lenBuf [4]byte
	binary.LittleEndian.PutUint32(lenBuf[:], uint32(len(frame)))
	if _, err := s.f.Write(lenBuf[:]); err != nil {
		return err
	}
	if _, err := s.f.Write(frame); err != nil {
		return err
	}
	s.size += 4 + int64(len(frame))
	return nil
}

// Close 落盘并关闭文件。
func (s *FileSink) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.f == nil {
		return nil
	}
	err := s.f.Close()
	s.f = nil
	return err
}

// Size 返回当前文件字节数（Close 前后均可）。
func (s *FileSink) Size() int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.size
}

// ContainerReader 顺序读取容器。
type ContainerReader struct {
	f *os.File
}

// OpenContainer 打开并校验容器头。
func OpenContainer(path string) (*ContainerReader, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	var magic [8]byte
	if _, err := io.ReadFull(f, magic[:]); err != nil {
		_ = f.Close()
		return nil, fmt.Errorf("%w: read container magic: %v", ErrCorrupt, err)
	}
	if string(magic[:]) != ContainerMagic {
		_ = f.Close()
		return nil, fmt.Errorf("%w: bad container magic %q", ErrCorrupt, magic[:])
	}
	return &ContainerReader{f: f}, nil
}

// NextFrame 读下一个块帧；正常结束返回 io.EOF。
func (r *ContainerReader) NextFrame() ([]byte, error) {
	var lenBuf [4]byte
	if _, err := io.ReadFull(r.f, lenBuf[:]); err != nil {
		if err == io.EOF {
			return nil, io.EOF
		}
		return nil, err
	}
	n := int(binary.LittleEndian.Uint32(lenBuf[:]))
	if n < blockHeader || n > blockHeader+MaxBlockRaw {
		return nil, fmt.Errorf("%w: bad frame length %d", ErrCorrupt, n)
	}
	frame := make([]byte, n)
	if _, err := io.ReadFull(r.f, frame); err != nil {
		return nil, fmt.Errorf("%w: truncated frame: %v", ErrCorrupt, err)
	}
	return frame, nil
}

// ForEachRecord 顺序解码所有块并遍历记录；任何块校验失败都返回错误。
func (r *ContainerReader) ForEachRecord(fn func(key, value []byte) error) (blocks int, records int, err error) {
	for {
		frame, e := r.NextFrame()
		if e == io.EOF {
			break
		}
		if e != nil {
			return blocks, records, e
		}
		b, e := DecodeBlock(frame)
		if e != nil {
			return blocks, records, e
		}
		blocks++
		err = ForEachRecord(b.Raw, func(key, value []byte) error {
			records++
			return fn(key, value)
		})
		if err != nil {
			return blocks, records, err
		}
	}
	return blocks, records, nil
}

// Close 关闭文件。
func (r *ContainerReader) Close() error { return r.f.Close() }
