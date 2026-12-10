// Package tinylfu 实现 W-TinyLFU 块缓存：按字节定容、窗口 LRU +
// 主 SLRU + Count-Min 频率准入，抗扫描、可复现，并统计命中与字节占用。
package tinylfu

// Sketch 是 4 路 Count-Min 频率草图，用于 TinyLFU 准入判断。
// 每个计数器 4 bit（0..15），每路独立哈希；样本量到 size 后整体减半保鲜。
type Sketch struct {
	rows    [4][]uint8
	mask    uint32
	added   int
	resetAt int
	seeds   [4]uint32
}

// NewSketch 建容量为 2 的幂的草图；size 会向上取整到不小于它的 2 的幂。
func NewSketch(size int) *Sketch {
	if size < 4 {
		size = 4
	}
	n := 4
	for n < size {
		n <<= 1
	}
	s := &Sketch{mask: uint32(n - 1), resetAt: n}
	for i := range s.rows {
		s.rows[i] = make([]uint8, n/2)
		s.seeds[i] = uint32(0x9e3779b1 * (i + 1))
	}
	return s
}

// Add 记录一次对 key 的访问。
func (s *Sketch) Add(key string) {
	for i := range s.rows {
		s.bump(i, key)
	}
	s.added++
	if s.added >= s.resetAt {
		s.age()
		s.added = 0
	}
}

// Estimate 返回 key 的估计频率（四路最小值，0..15）。
func (s *Sketch) Estimate(key string) int {
	min := uint8(15)
	for i := range s.rows {
		if v := s.get(i, key); v < min {
			min = v
		}
	}
	return int(min)
}

func (s *Sketch) idx(i int, key string) (cell int, high bool) {
	h := mixHash(key, s.seeds[i]) & s.mask
	return int(h >> 1), h&1 == 1
}

func (s *Sketch) get(i int, key string) uint8 {
	cell, high := s.idx(i, key)
	b := s.rows[i][cell]
	if high {
		return b >> 4
	}
	return b & 0x0f
}

func (s *Sketch) bump(i int, key string) {
	cell, high := s.idx(i, key)
	b := s.rows[i][cell]
	if high {
		if v := b >> 4; v < 15 {
			s.rows[i][cell] = (b & 0x0f) | ((v + 1) << 4)
		}
		return
	}
	if v := b & 0x0f; v < 15 {
		s.rows[i][cell] = (b & 0xf0) | (v + 1)
	}
}

// age 全表减半，让旧频率随时间衰减（饱和到 15 的计数也会衰减）。
func (s *Sketch) age() {
	for i := range s.rows {
		for j, b := range s.rows[i] {
			lo := (b & 0x0f) >> 1
			hi := (b >> 4) >> 1
			s.rows[i][j] = lo | (hi << 4)
		}
	}
}

// mixHash 是无外部依赖的确定性 32 位混合哈希（FNV 变体 + 雪崩）。
func mixHash(key string, seed uint32) uint32 {
	h := seed ^ uint32(2166136261)
	for i := 0; i < len(key); i++ {
		h ^= uint32(key[i])
		h *= 16777619
	}
	h ^= h >> 16
	h *= 0x85ebca6b
	h ^= h >> 13
	h *= 0xc2b2ae35
	h ^= h >> 16
	return h
}
