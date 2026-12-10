package compress

import (
	"bytes"
	"compress/gzip"
	"encoding/binary"
)

// LegacyCompressor 忠实复现修复前写路径上的压缩方式（本题的故障模型）：
//
//   - 每条记录各自开一个 gzip 流，压缩粒度是单条记录，跨记录的重复
//     前缀/模板完全用不上；
//   - 固定 gzip.BestCompression（level 9），对几百字节的小记录做最重的
//     Huffman 优化，CPU 花在微观优化上而不是减少字节；
//   - 每次调用都新建 bytes.Buffer 与 gzip.Writer，writer 与缓冲都不池化、
//     不复用，分配与初始化成本计入每条写入；
//   - 每条流自带 gzip 头、CRC32 与尾部校验，短记录上框架开销占比高。
//
// 它不是新管线使用的实现，只供验收程序在独立进程里复现题面现象
// （58μs/条、CPU 占用 92%、压缩率约 1.1 倍）并做前后对照。
type LegacyCompressor struct {
	level int
}

// NewLegacyCompressor 用修复前的默认配置（gzip level 9）构造。
func NewLegacyCompressor() *LegacyCompressor {
	return &LegacyCompressor{level: gzip.BestCompression}
}

// CompressRecord 压缩单条记录，返回完整 gzip 流。
func (l *LegacyCompressor) CompressRecord(src []byte) ([]byte, error) {
	var buf bytes.Buffer
	w, err := gzip.NewWriterLevel(&buf, l.level)
	if err != nil {
		return nil, err
	}
	if _, err := w.Write(src); err != nil {
		return nil, err
	}
	if err := w.Close(); err != nil {
		return nil, err
	}
	// 故意直接返回 buf.Bytes()：旧实现里这个切片随记录一起进入落盘帧，
	// buffer 本身也无法复用（bytes.Buffer 在函数内逃逸后由 GC 回收）。
	return buf.Bytes(), nil
}

// LegacySink 是旧写路径的落盘形状：每条记录一帧
// [u32 压缩后长度][gzip 流]，顺序追加到底层缓冲或文件。
type LegacySink struct {
	buf bytes.Buffer
}

// NewLegacySink 建一个内存 sink。
func NewLegacySink() *LegacySink { return &LegacySink{} }

// WriteRecord 压缩一条记录并追加一帧，返回该帧写入的字节数。
func (s *LegacySink) WriteRecord(c *LegacyCompressor, record []byte) (int, error) {
	enc, err := c.CompressRecord(record)
	if err != nil {
		return 0, err
	}
	var lenBuf [4]byte
	binary.LittleEndian.PutUint32(lenBuf[:], uint32(len(enc)))
	n, err := s.buf.Write(lenBuf[:])
	if err != nil {
		return n, err
	}
	n2, err := s.buf.Write(enc)
	return n + n2, err
}

// Bytes 返回已落盘的全部字节。
func (s *LegacySink) Bytes() []byte { return s.buf.Bytes() }

// Len 返回已落盘字节数。
func (s *LegacySink) Len() int { return s.buf.Len() }
