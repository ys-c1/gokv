// Package sstfault 注入块文件损坏并定位首个坏块。
package sstfault

// Block 是一个数据块。
type Block struct {
	ID   int
	Data []byte
	OK   bool
}

// Corrupt 破坏第 idx 块。
func Corrupt(bs []Block, idx int) []Block {
	out := append([]Block(nil), bs...)
	if idx < 0 || idx >= len(out) {
		return out
	}
	out[idx].OK = false
	if len(out[idx].Data) > 0 {
		out[idx].Data = append([]byte(nil), out[idx].Data...)
		out[idx].Data[0] ^= 0xff
	}
	return out
}

// FirstBad 返回第一个坏块下标，全好返回 -1。
func FirstBad(bs []Block) int {
	for i, b := range bs {
		if !b.OK {
			return i
		}
	}
	return -1
}

// Salvage 返回坏块之前可读块数。
func Salvage(bs []Block) int {
	i := FirstBad(bs)
	if i < 0 {
		return len(bs)
	}
	return i
}
