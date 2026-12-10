// Package checksum 做块级校验与损坏定位。
package checksum

import "hash/crc32"

// Block 是一块数据与校验值。
type Block struct {
	Data []byte
	Sum  uint32
}

// Encode 计算校验和。
func Encode(data []byte) Block {
	return Block{Data: append([]byte(nil), data...), Sum: crc32.ChecksumIEEE(data)}
}

// Verify 校验并返回是否通过。
func Verify(b Block) bool {
	return crc32.ChecksumIEEE(b.Data) == b.Sum
}

// Locate 返回第一个损坏块的下标，全部正常返回 -1。
func Locate(blocks []Block) int {
	for i, b := range blocks {
		if !Verify(b) {
			return i
		}
	}
	return -1
}

// Corrupt 人为破坏数据，用于定位能力验证。
func Corrupt(b Block, pos int) Block {
	out := Block{Data: append([]byte(nil), b.Data...), Sum: b.Sum}
	if pos >= 0 && pos < len(out.Data) {
		out.Data[pos] ^= 0xff
	}
	return out
}
