package rebuild

import (
	"bytes"
	"context"
	"fmt"
	"hash/crc32"
	"io"
)

// DefaultChunkSize 是流式重建的默认分块大小（64KiB）。
// 任意时刻只保留两块 chunk 缓冲，重建工作内存与块总大小无关。
const DefaultChunkSize = 64 << 10

// Source 按下标提供块的顺序读取器。
// 数据块下标为 0..N-1；冗余块使用 ParityIndex(-1)。
type Source interface {
	Reader(index int) (io.Reader, error)
}

// SliceSource 用内存切片实现 Source，适合小规模调用与测试。
type SliceSource struct {
	Data   [][]byte
	Parity []byte
}

// Reader 实现 Source。
func (s SliceSource) Reader(index int) (io.Reader, error) {
	if index == ParityIndex {
		return bytes.NewReader(s.Parity), nil
	}
	if index < 0 || index >= len(s.Data) {
		return nil, fmt.Errorf("%w: source index=%d n=%d", ErrBadIndex, index, len(s.Data))
	}
	return bytes.NewReader(s.Data[index]), nil
}

// dataSeed 由全局种子与块下标派生每块独立的确定性种子。
func dataSeed(seed uint64, index int) uint64 {
	return seed ^ (uint64(index)+1)*0x9e3779b97f4a7c15
}

// patternWord 是位置相关的 splitmix64 混合：同一绝对偏移永远产出同一
// 8 字节，因此生成流与 Read 的分块边界无关（边界测试不会因读取方式
// 不同而得到不同字节）。
func patternWord(seed uint64, offset int64) uint64 {
	x := seed ^ uint64(offset)
	x += 0x9e3779b97f4a7c15
	x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9
	x = (x ^ (x >> 27)) * 0x94d049bb133111eb
	return x ^ (x >> 31)
}

// patternReader 按绝对位置生成确定性伪随机字节，不保存整块数据。
type patternReader struct {
	size int64
	off  int64
	seed uint64
}

// Read 实现 io.Reader；到达 size 后返回 io.EOF。
//
// 字节内容只由绝对偏移决定：每个 8 字节组取
// patternWord(seed, 组起始偏移) 的对应字节。因此无论上层以 1 字节、
// 7 字节还是 64KiB 分块读取，产出的字节流都完全一致——这正是
// “块长度到边界行为不异常”在流式路径上的保证。
func (r *patternReader) Read(p []byte) (int, error) {
	if r.off >= r.size {
		return 0, io.EOF
	}
	n := int64(len(p))
	if rem := r.size - r.off; n > rem {
		n = rem
	}
	buf := p[:n]
	for i := 0; i < len(buf); {
		abs := r.off + int64(i)
		groupStart := abs &^ 7
		shift := uint(abs & 7)
		w := patternWord(r.seed, groupStart)
		end := 8 - int(shift) // 该 8 字节组从 shift 起还剩多少字节
		if remain := len(buf) - i; end > remain {
			end = remain
		}
		for j := 0; j < end; j++ {
			buf[i+j] = byte(w >> (8 * (shift + uint(j))))
		}
		i += end
	}
	r.off += n
	return int(n), nil
}

// PatternStripeSource 生成一个 N 数据块 + 1 冗余块的确定性条带：
// 数据块是位置相关伪随机流；冗余块读取时按相同位置现场异或 N 个数据
// 模式。全程 O(chunk) 内存，可用于在 128MB 内存上限内压测超大块重建。
type PatternStripeSource struct {
	n    int
	size int64
	seed uint64
}

// NewPatternStripe 创建确定性模式条带源。
func NewPatternStripe(n int, size int64, seed uint64) *PatternStripeSource {
	return &PatternStripeSource{n: n, size: size, seed: seed}
}

// Reader 实现 Source。
func (p *PatternStripeSource) Reader(index int) (io.Reader, error) {
	switch {
	case index == ParityIndex:
		return &parityPatternReader{n: p.n, size: p.size, seed: p.seed}, nil
	case index >= 0 && index < p.n:
		return &patternReader{size: p.size, seed: dataSeed(p.seed, index)}, nil
	default:
		return nil, fmt.Errorf("%w: pattern index=%d n=%d", ErrBadIndex, index, p.n)
	}
}

// parityPatternReader 现场计算 P[pos] = XOR_i D_i[pos]。
type parityPatternReader struct {
	n    int
	size int64
	off  int64
	seed uint64
}

// Read 实现 io.Reader。
func (r *parityPatternReader) Read(p []byte) (int, error) {
	if r.off >= r.size {
		return 0, io.EOF
	}
	n := int64(len(p))
	if rem := r.size - r.off; n > rem {
		n = rem
	}
	buf := p[:n]
	for i := range buf {
		buf[i] = 0
	}
	tmp := make([]byte, n)
	for k := 0; k < r.n; k++ {
		pr := &patternReader{size: r.size, off: r.off, seed: dataSeed(r.seed, k)}
		if _, err := pr.Read(tmp); err != nil {
			return 0, err
		}
		xorInto(buf, tmp)
	}
	r.off += n
	return int(n), nil
}

// PatternBytes 物化某个模式块的全部字节（仅用于小规模测试/示例）。
func PatternBytes(index int, size int, seed uint64) []byte {
	r := &patternReader{size: int64(size), seed: dataSeed(seed, index)}
	out := make([]byte, size)
	for off := 0; off < size; {
		n, err := r.Read(out[off:])
		off += n
		if err == io.EOF {
			break
		}
	}
	return out
}

// PatternChecksum 返回某个模式块的 CRC32-IEEE（不物化整块）。
func PatternChecksum(index int, size int64, seed uint64) uint32 {
	h := crc32.NewIEEE()
	r := &patternReader{size: size, seed: dataSeed(seed, index)}
	buf := make([]byte, DefaultChunkSize)
	if _, err := io.CopyBuffer(h, r, buf); err != nil {
		return 0
	}
	return h.Sum32()
}

// StreamRebuild 以固定分块流式重建第 miss 块：每轮先读冗余块 chunk，
// 再依次异或所有完好数据块 chunk，把结果写入 w 并累计 CRC32。
//
// 工作内存约为 2*chunk（另有 Source 自身的分块缓冲），与 size 无关；
// chunk<=0 时使用 DefaultChunkSize。返回重建字节的 CRC32 与总字节数。
// ctx 取消会在分块边界返回 ctx.Err。
func StreamRebuild(ctx context.Context, src Source, miss, nData int, size int64, w io.Writer, chunk int) (uint32, int64, error) {
	if src == nil {
		return 0, 0, ErrInvalidGroup
	}
	if w == nil {
		return 0, 0, fmt.Errorf("%w: writer 为空", ErrInvalidGroup)
	}
	if nData <= 0 {
		return 0, 0, ErrEmptyGroup
	}
	if miss < 0 || miss >= nData {
		return 0, 0, fmt.Errorf("%w: miss=%d n=%d", ErrBadIndex, miss, nData)
	}
	if size < 0 {
		return 0, 0, &LengthError{Index: 0, Got: int(size), Want: 0}
	}
	if chunk <= 0 {
		chunk = DefaultChunkSize
	}

	pr, err := src.Reader(ParityIndex)
	if err != nil {
		return 0, 0, err
	}
	type survivor struct {
		index int
		r     io.Reader
	}
	survivors := make([]survivor, 0, nData-1)
	for i := 0; i < nData; i++ {
		if i == miss {
			continue
		}
		r, rerr := src.Reader(i)
		if rerr != nil {
			return 0, 0, rerr
		}
		survivors = append(survivors, survivor{index: i, r: r})
	}

	parityBuf := make([]byte, chunk)
	dataBuf := make([]byte, chunk)
	hash := crc32.NewIEEE()
	var off int64
	for off < size {
		if err := ctx.Err(); err != nil {
			return hash.Sum32(), off, err
		}
		k := int64(chunk)
		if rem := size - off; k > rem {
			k = rem
		}
		pc := parityBuf[:k]
		tc := dataBuf[:k]
		if _, err := io.ReadFull(pr, pc); err != nil {
			return hash.Sum32(), off, fmt.Errorf("读取冗余块@%d: %w", off, err)
		}
		for _, s := range survivors {
			if _, err := io.ReadFull(s.r, tc); err != nil {
				return hash.Sum32(), off, fmt.Errorf("读取数据块 %d@%d: %w", s.index, off, err)
			}
			xorInto(pc, tc)
		}
		if _, err := w.Write(pc); err != nil {
			return hash.Sum32(), off, fmt.Errorf("写入重建结果@%d: %w", off, err)
		}
		_, _ = hash.Write(pc)
		off += k
	}
	return hash.Sum32(), size, nil
}
