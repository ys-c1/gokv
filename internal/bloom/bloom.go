// Package bloom 是固定参数的布隆过滤器。
package bloom

import "hash/fnv"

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
