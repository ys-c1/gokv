// Package rebuild 实现单块损坏后的冗余条带重建（XOR 校验组）。
//
// 事故背景：一个存储组由 4 个等长数据块与 1 个异或冗余块组成。单块损坏后，
// 旧重建程序产出的 4 块中有 3 块与原始数据不一致——根因是四个重建结果共享
// 同一个输出缓冲（别名），且长度到达边界时按最短长度循环、尾部被静默丢弃；
// 逐字节循环加反复扩容还让重建耗时达到 90 秒。
//
// 本包提供满足验收门禁的实现：
//
//   - Encode：生成异或冗余块与每块 CRC32-IEEE 校验值；
//   - Group.Rebuild / RebuildVerified / Restore：精确重建缺失块、校验并
//     返回完整的 N 块恢复结果（事故中的“重建出的 4 块”）；
//   - StreamRebuild：分块流式重建，工作内存 O(chunk)，可处理远超 128MB
//     的块而不抬高进程内存；
//   - Manager：并发重建的原子计数（Started/Succeeded/Failed/InFlight）。
//
// 对长度为 Size 的条带，数学关系为（逐字节异或，长度 0 与非 8 字节对齐
// 的尾部都正确处理）：
//
//	P[k] = D0[k] XOR D1[k] XOR ... XOR D(N-1)[k]
//	Dm[k] = P[k] XOR XOR_{i != m} Di[k]
package rebuild

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
)

var (
	// ErrInvalidGroup 表示条带本身无法使用（nil、字段不自洽）。
	ErrInvalidGroup = errors.New("rebuild: 非法冗余组")
	// ErrEmptyGroup 表示没有任何数据块。
	ErrEmptyGroup = errors.New("rebuild: 没有数据块")
	// ErrBadIndex 表示块下标越界。
	ErrBadIndex = errors.New("rebuild: 块下标越界")
	// ErrLength 表示块长度与条带长度不一致。
	ErrLength = errors.New("rebuild: 块长度不一致")
	// ErrChecksum 表示重建结果与原始校验值不符。
	ErrChecksum = errors.New("rebuild: 重建结果校验不一致")
)

// ParityIndex 是 Source 中冗余块的特殊下标。
const ParityIndex = -1

// LengthError 描述块长度不符合条带 Size 的错误（含边界截断场景）。
type LengthError struct {
	// Index 出问题的块下标；冗余块用 ParityIndex。
	Index int
	// Got 实际长度。
	Got int
	// Want 条带要求的长度。
	Want int
}

// Error 实现 error。
func (e *LengthError) Error() string {
	return fmt.Sprintf("rebuild: 块 %d 长度 %d 与条带长度 %d 不一致", e.Index, e.Got, e.Want)
}

// Unwrap 让 errors.Is(err, ErrLength) 成立。
func (e *LengthError) Unwrap() error { return ErrLength }

// ChecksumError 表示重建出的块与清单中的原始 CRC32 不一致。
type ChecksumError struct {
	Index int
	Want  uint32
	Got   uint32
}

// Error 实现 error。
func (e *ChecksumError) Error() string {
	return fmt.Sprintf("rebuild: 块 %d CRC32 校验不一致 want=%08x got=%08x", e.Index, e.Want, e.Got)
}

// Unwrap 让 errors.Is(err, ErrChecksum) 成立。
func (e *ChecksumError) Unwrap() error { return ErrChecksum }

// Block 是一块数据及其校验值。
type Block struct {
	Index int
	Data  []byte
	Sum   uint32
}

// Group 是一个 N 个数据块 + 1 个冗余块的异或条带。
//
// 正常情况下每个 Data[i] 与 Parity 的长度都等于 Size。待重建的损坏槽
// Data[miss] 可以为 nil 或任意长度的损坏内容——重建时该槽被整体跳过。
// Checksum 可选，记录每个数据块“原始正确内容”的 CRC32-IEEE；提供后
// RebuildVerified 与 Restore 会对结果做校验。
type Group struct {
	// Size 条带中每个块的逻辑长度（字节，可为 0）。
	Size int
	// Data 数据块，下标 0..N-1。
	Data [][]byte
	// Parity 异或冗余块，长度必须为 Size。
	Parity []byte
	// Checksum 每个原始数据块的 CRC32；nil 表示不做校验门禁。
	Checksum []uint32
}

// N 返回数据块数量；nil 组返回 0。
func (g *Group) N() int {
	if g == nil {
		return 0
	}
	return len(g.Data)
}

// Encode 用原始等长数据块构造条带：防御性拷贝数据、计算每块 CRC32，
// 并逐字节异或生成冗余块。长度为 0 的空块合法。
func Encode(data [][]byte) (*Group, error) {
	if len(data) == 0 {
		return nil, ErrEmptyGroup
	}
	size := len(data[0])
	g := &Group{
		Size:     size,
		Data:     make([][]byte, len(data)),
		Checksum: make([]uint32, len(data)),
	}
	parity := make([]byte, size)
	for i, d := range data {
		if len(d) != size {
			return nil, &LengthError{Index: i, Got: len(d), Want: size}
		}
		cp := make([]byte, size)
		copy(cp, d)
		g.Data[i] = cp
		g.Checksum[i] = crc32.ChecksumIEEE(d)
		xorInto(parity, d)
	}
	g.Parity = parity
	return g, nil
}

// Validate 检查条带字段自洽性（不检查可能已损坏的槽内容）。
func (g *Group) Validate() error {
	if g == nil {
		return ErrInvalidGroup
	}
	if len(g.Data) == 0 {
		return ErrEmptyGroup
	}
	if g.Size < 0 {
		return &LengthError{Index: 0, Got: g.Size, Want: 0}
	}
	if len(g.Parity) != g.Size {
		return &LengthError{Index: ParityIndex, Got: len(g.Parity), Want: g.Size}
	}
	if g.Checksum != nil && len(g.Checksum) != len(g.Data) {
		return fmt.Errorf("%w: checksum 数量 %d != 数据块数 %d", ErrInvalidGroup, len(g.Checksum), len(g.Data))
	}
	return nil
}

// checkSurvivors 校验除 miss 外参与重建的完好块长度。
func (g *Group) checkSurvivors(miss int) error {
	for i, d := range g.Data {
		if i == miss {
			continue
		}
		if len(d) != g.Size {
			return &LengthError{Index: i, Got: len(d), Want: g.Size}
		}
	}
	return nil
}

// Rebuild 用冗余块与其余完好块精确重建第 miss 块，返回全新切片。
//
// 任意块长度都正确：0、1、8 字节对齐边界（7/8/9）、扇区边界
// （4095/4096/4097）与分块边界（65535/65536/65537）均不异常。
func (g *Group) Rebuild(miss int) ([]byte, error) {
	if err := g.Validate(); err != nil {
		return nil, err
	}
	if miss < 0 || miss >= len(g.Data) {
		return nil, fmt.Errorf("%w: miss=%d n=%d", ErrBadIndex, miss, len(g.Data))
	}
	if err := g.checkSurvivors(miss); err != nil {
		return nil, err
	}
	out := make([]byte, g.Size)
	copy(out, g.Parity) // Validate 已保证 len(Parity)==Size
	for i, d := range g.Data {
		if i == miss {
			continue // 损坏槽绝不参与自身重建
		}
		xorInto(out, d)
	}
	return out, nil
}

// RebuildVerified 重建第 miss 块，并在条带带有校验表时核对 CRC32。
// 校验失败时返回重建出的 Block 与 *ChecksumError，便于调用方取证。
func (g *Group) RebuildVerified(miss int) (Block, error) {
	out, err := g.Rebuild(miss)
	if err != nil {
		return Block{}, err
	}
	sum := crc32.ChecksumIEEE(out)
	b := Block{Index: miss, Data: out, Sum: sum}
	if g.Checksum != nil && miss < len(g.Checksum) {
		if want := g.Checksum[miss]; sum != want {
			return b, &ChecksumError{Index: miss, Want: want, Got: sum}
		}
	}
	return b, nil
}

// Restore 重建损坏槽 miss，并返回完整的 N 块恢复结果——即事故中
// “重建出的 4 块”这一组。完好块返回独立副本，损坏槽返回重建字节；
// 若条带带校验表，会逐块核对 CRC32，任一不符即返回 *ChecksumError
// （结果仍随错误返回）。
func (g *Group) Restore(miss int) ([][]byte, error) {
	rebuilt, err := g.Rebuild(miss)
	if err != nil {
		return nil, err
	}
	out := make([][]byte, len(g.Data))
	for i, d := range g.Data {
		if i == miss {
			out[i] = rebuilt
			continue
		}
		cp := make([]byte, g.Size)
		copy(cp, d)
		out[i] = cp
	}
	if g.Checksum != nil {
		for i, blk := range out {
			if got := crc32.ChecksumIEEE(blk); got != g.Checksum[i] {
				return out, &ChecksumError{Index: i, Want: g.Checksum[i], Got: got}
			}
		}
	}
	return out, nil
}

// VerifyBlock 核对块数据与其携带的 CRC32。
func VerifyBlock(b Block) bool {
	return crc32.ChecksumIEEE(b.Data) == b.Sum
}

// xorInto 把 src 逐字节异或进 dst。字路径每次处理 8 字节，尾部逐字节；
// 即使长度不一致也只按最短长度处理，绝不越界 panic。
func xorInto(dst, src []byte) {
	n := len(dst)
	if len(src) < n {
		n = len(src)
	}
	i := 0
	for ; i+8 <= n; i += 8 {
		d := binary.LittleEndian.Uint64(dst[i:])
		s := binary.LittleEndian.Uint64(src[i:])
		binary.LittleEndian.PutUint64(dst[i:], d^s)
	}
	for ; i < n; i++ {
		dst[i] ^= src[i]
	}
}
