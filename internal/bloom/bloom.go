// Package bloom 是固定参数的布隆过滤器。
package bloom

import (
	"encoding/binary"
	"hash/fnv"
)

// Filter 是位图。
type Filter struct {
	bits []uint64
	k    int
	n    int
}

// New 建过滤器，n 为预期元素数，k 为哈希个数。
func New(n, k int) *Filter {
	if n <= 0 || k <= 0 {
		n, k = 1, 1
	}
	words := (n*10 + 63) / 64
	if words < 1 {
		words = 1
	}
	return &Filter{bits: make([]uint64, words), k: k}
}

func (f *Filter) pos(key string) []int {
	out := make([]int, 0, f.k)
	for i := 0; i < f.k; i++ {
		h := fnv.New64a()
		_, _ = h.Write([]byte{byte(i)})
		_, _ = h.Write([]byte(key))
		out = append(out, int(h.Sum64()%uint64(len(f.bits)*64)))
	}
	return out
}

// Add 加入元素。
func (f *Filter) Add(key string) {
	for _, p := range f.pos(key) {
		f.bits[p/64] |= 1 << uint(p%64)
	}
	f.n++
}

// MayContain 判断可能存在。
func (f *Filter) MayContain(key string) bool {
	for _, p := range f.pos(key) {
		if f.bits[p/64]&(1<<uint(p%64)) == 0 {
			return false
		}
	}
	return true
}

// Count 返回已加入元素数。
func (f *Filter) Count() int { return f.n }

// Marshal 序列化：k(4) + n(4) + 位图原语数(4) + 位图。
func (f *Filter) Marshal() []byte {
	buf := make([]byte, 12+len(f.bits)*8)
	binary.LittleEndian.PutUint32(buf[0:4], uint32(f.k))
	binary.LittleEndian.PutUint32(buf[4:8], uint32(f.n))
	binary.LittleEndian.PutUint32(buf[8:12], uint32(len(f.bits)))
	for i, w := range f.bits {
		binary.LittleEndian.PutUint64(buf[12+i*8:], w)
	}
	return buf
}

// Unmarshal 从 Marshal 的字节还原过滤器，数据非法返回 false。
func Unmarshal(buf []byte) (*Filter, bool) {
	if len(buf) < 12 {
		return nil, false
	}
	k := int(binary.LittleEndian.Uint32(buf[0:4]))
	n := int(binary.LittleEndian.Uint32(buf[4:8]))
	words := int(binary.LittleEndian.Uint32(buf[8:12]))
	if k <= 0 || words <= 0 || len(buf) != 12+words*8 {
		return nil, false
	}
	bits := make([]uint64, words)
	for i := range bits {
		bits[i] = binary.LittleEndian.Uint64(buf[12+i*8:])
	}
	return &Filter{bits: bits, k: k, n: n}, true
}
