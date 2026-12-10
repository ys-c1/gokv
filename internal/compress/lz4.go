package compress

import (
	"encoding/binary"
	"fmt"
	"sync"
)

// 本文件实现 LZ4 块格式（LZ4 Block Format，无 frame 头）的快速编码器与
// 严格解码器。格式本身很简单：一连串 sequence，每个 sequence 由
//
//	token（高 4 位=literal 长度，低 4 位=match 长度-4）
//	[literal 长度扩展字节]（高 nibble==15 时）
//	literals
//	offset（2 字节小端，1..65535）—— 最后一个纯 literal sequence 没有
//	[match 长度扩展字节]（低 nibble==15 时）
//
// 组成。块的原始长度由外层块帧携带，解码器按输出长度与输入边界双重收敛。
//
// 编码器是贪心 + 4 字节哈希表；哈希表用 sync.Pool 复用，避免每个块
// 分配 256KiB 表。编码器无共享可变状态，可被多个 goroutine 并发调用。

const (
	lz4HashBits  = 14
	lz4HashSize  = 1 << lz4HashBits
	lz4MaxOffset = 1 << 16 // LZ4 块偏移上限 65535
)

var lz4TablePool = sync.Pool{
	New: func() any {
		t := make([](uint32), lz4HashSize)
		return &t
	},
}

// lz4Hash 取 4 字节的 Knuth 乘法哈希，映射到 lz4HashBits 位。
func lz4Hash(v uint32) uint32 {
	return (v * 2654435761) >> (32 - lz4HashBits)
}

func lz4ReadU32(src []byte, i int) uint32 {
	return uint32(src[i]) | uint32(src[i+1])<<8 | uint32(src[i+2])<<16 | uint32(src[i+3])<<24
}

// LZ4Bound 返回 src 压缩后的最大可能长度（含长度扩展开销）。
func LZ4Bound(n int) int {
	return n + n/255 + 16
}

type lz4Codec struct{}

func (lz4Codec) ID() CodecID  { return CodecLZ4 }
func (lz4Codec) Name() string { return "lz4" }

func (lz4Codec) Encode(src []byte) ([]byte, error) {
	if len(src) > MaxBlockRaw {
		return nil, ErrTooLarge
	}
	dst := make([]byte, 0, LZ4Bound(len(src)))
	n := lz4Encode(dst, src)
	return dst[:n], nil
}

func (lz4Codec) Decode(src []byte, rawLen int) ([]byte, error) {
	out, err := lz4Decode(src, rawLen)
	if err != nil {
		return nil, err
	}
	if rawLen >= 0 && len(out) != rawLen {
		return nil, fmtCorrupt("lz4 decoded length %d != frame raw %d", len(out), rawLen)
	}
	return out, nil
}

func fmtCorrupt(format string, args ...any) error {
	return &corruptError{msg: fmt.Sprintf(format, args...)}
}

type corruptError struct{ msg string }

func (e *corruptError) Error() string { return ErrCorrupt.Error() + ": " + e.msg }

// lz4Encode 把 src 追加编码到 dst（dst 已有容量亦可），返回追加后的长度。
func lz4Encode(dst []byte, src []byte) int {
	if len(src) == 0 {
		return 0
	}
	tablePtr := lz4TablePool.Get().(*[](uint32))
	table := *tablePtr
	// 池化表会带上一次编码的位置；必须清空，否则旧位置会被当成当前
	// 源缓冲的候选（跨块/跨负载越界或错配）。
	clear(table)
	defer lz4TablePool.Put(tablePtr)

	o := len(dst)

	anchor := 0 // 本段 literals 在 src 中的起点
	pos := 0
	n := len(src)

	// LZ4 块格式的 parsing restrictions（与 liblz4 编码器一致）：
	// 匹配起点至少离块尾 MFLIMIT(12) 字节；匹配扩展最多到
	// n-LASTLITERALS(5)，最后 5 字节必须留给结尾的纯 literal sequence。
	// 不遵守会被严格解码器判为损坏。
	const (
		lz4MFLimit      = 12
		lz4LastLiterals = 5
	)
	searchLimit := n - lz4MFLimit
	matchEndLimit := n - lz4LastLiterals

	for pos <= searchLimit {
		h := lz4Hash(lz4ReadU32(src, pos))
		candidate := int(table[h]) - 1
		table[h] = uint32(pos + 1)

		if candidate < 0 || candidate >= pos || pos-candidate > lz4MaxOffset ||
			lz4ReadU32(src, candidate) != lz4ReadU32(src, pos) {
			pos++
			continue
		}

		// 命中：向前扩展匹配（源不可变，重叠匹配也正确），
		// 但不得侵入最后 5 个字面量字节。
		matchLen := 4
		for pos+matchLen < matchEndLimit && candidate+matchLen < n &&
			src[candidate+matchLen] == src[pos+matchLen] {
			matchLen++
		}

		litLen := pos - anchor
		// token 先占位，高/低 nibble 都能此刻确定。
		var token byte
		if litLen >= 15 {
			token |= 0xF0
		} else {
			token |= byte(litLen) << 4
		}
		ml := matchLen - 4
		if ml >= 15 {
			token |= 0x0F
		} else {
			token |= byte(ml)
		}
		dst = append(dst, token)

		// literal 长度扩展。
		if litLen >= 15 {
			x := litLen - 15
			for x >= 255 {
				dst = append(dst, 255)
				x -= 255
			}
			dst = append(dst, byte(x))
		}
		// literals。
		dst = append(dst, src[anchor:pos]...)
		// offset（小端，恒 >=1）。
		off := pos - candidate
		dst = append(dst, byte(off), byte(off>>8))
		// match 长度扩展。
		if ml >= 15 {
			x := ml - 15
			for x >= 255 {
				dst = append(dst, 255)
				x -= 255
			}
			dst = append(dst, byte(x))
		}

		pos += matchLen
		anchor = pos
	}

	// 最后一段全部作为 literals-only sequence 写出。
	litLen := n - anchor
	var token byte
	if litLen >= 15 {
		token = 0xF0
	} else {
		token = byte(litLen) << 4
	}
	dst = append(dst, token)
	if litLen >= 15 {
		x := litLen - 15
		for x >= 255 {
			dst = append(dst, 255)
			x -= 255
		}
		dst = append(dst, byte(x))
	}
	dst = append(dst, src[anchor:]...)
	return len(dst) - o
}

// lz4Decode 严格解码 LZ4 块。rawLen>=0 时输出长度必须恰好等于 rawLen。
func lz4Decode(src []byte, rawLen int) ([]byte, error) {
	if rawLen > MaxBlockRaw {
		return nil, ErrTooLarge
	}
	out := make([]byte, 0, max(rawLen, 0))
	s := 0
	n := len(src)

	for s < n {
		token := src[s]
		s++

		// literal 长度。
		litLen := int(token >> 4)
		if litLen == 15 {
			for {
				if s >= n {
					return nil, fmtCorrupt("truncated literal length")
				}
				b := src[s]
				s++
				litLen += int(b)
				if b != 255 {
					break
				}
				if litLen > MaxBlockRaw {
					return nil, ErrTooLarge
				}
			}
		}
		if litLen < 0 || s+litLen > n {
			return nil, fmtCorrupt("literal run out of bounds")
		}
		out = append(out, src[s:s+litLen]...)
		s += litLen

		// 压缩输入恰好结束：这是最后一个纯 literal sequence。
		if s == n {
			break
		}

		// match offset。
		if s+2 > n {
			return nil, fmtCorrupt("truncated match offset")
		}
		off := int(binary.LittleEndian.Uint16(src[s : s+2]))
		s += 2
		if off == 0 || off > len(out) {
			return nil, fmtCorrupt("invalid match offset %d (out=%d)", off, len(out))
		}

		// match 长度。
		matchLen := int(token&0x0F) + 4
		if token&0x0F == 15 {
			for {
				if s >= n {
					return nil, fmtCorrupt("truncated match length")
				}
				b := src[s]
				s++
				matchLen += int(b)
				if b != 255 {
					break
				}
				if matchLen > MaxBlockRaw+16 {
					return nil, ErrTooLarge
				}
			}
		}
		if len(out)+matchLen > MaxBlockRaw {
			return nil, ErrTooLarge
		}
		// 逐字节复制以正确处理 offset < matchLen 的重叠（游程）匹配。
		for i := 0; i < matchLen; i++ {
			out = append(out, out[len(out)-off])
		}
	}

	if rawLen >= 0 && len(out) != rawLen {
		return nil, fmtCorrupt("output length %d != expected %d", len(out), rawLen)
	}
	if s != n {
		return nil, fmtCorrupt("consumed %d of %d input bytes", s, n)
	}
	return out, nil
}
