package bloomcheck

import (
	"fmt"
	"hash/fnv"
)

// 本文件是“工单现状”的诊断复现模型，不是生产实现。
//
// 工单给出的现象是：过滤器占 64MB、只覆盖 120000 个键、误判率 8.4%、
// 命中时平均多读 3 倍磁盘块。用布隆公式反推，120000 个键、k=4、
// FPR=8.4% 对应的有效位图约为 620988 bit（≈76KiB，约 5.18 bit/键）：
//
//	m = -k*n / ln(1 - p^(1/k))
//
// 也就是说，退化配置里“实际参与取模的有效位数”停留在旧容量公式的
// ~621k bit，而部署侧按 64MiB 申请了定长位图——64MB 里只有前 ~77KB
// 被用到，其余全部是死内存。再叠加旧实现“每个探针新建 FNV、
// 用前缀字节区分探针”的哈希和非原子字更新，误判与丢位随之而来。
//
// LegacyFilter 把这套退化参数与旧哈希原样复刻出来，仅供 before/after
// 对照测量；热修后的生产路径一律使用 internal/bloom.Filter。

// LegacyEffectiveBits 是按工单 8.4% 反推并取整的陈旧有效位数。
const LegacyEffectiveBits = 621000

// LegacyK 是退化配置使用的探针数（与基线 bloom.New(1000,4) 风格一致）。
const LegacyK = 4

// LegacyAllocBytes 是工单中的定长位图分配：64MiB。
const LegacyAllocBytes = 64 << 20

// LegacyFilter 是退化过滤器的可测量模型。它的位图是普通 []uint64，
// 诊断场景单 goroutine 使用；并发一致性由 bloom.Filter 的原子字保证。
type LegacyFilter struct {
	mem           []uint64
	allocBytes    int
	effectiveBits uint64
	k             int
	n             int
}

// NewLegacyFilter 建一个占用 allocBytes 字节、但探针只在 effectiveBits
// 个有效位内取模的退化过滤器。
func NewLegacyFilter(allocBytes, effectiveBits, k int) *LegacyFilter {
	// allocBytes 是字节数，uint64 字宽 8 字节。
	words := (allocBytes + 7) / 8
	if words < 1 {
		words = 1
	}
	if effectiveBits <= 0 {
		effectiveBits = 1
	}
	if k <= 0 {
		k = LegacyK
	}
	return &LegacyFilter{
		mem:           make([]uint64, words),
		allocBytes:    words * 8,
		effectiveBits: uint64(effectiveBits),
		k:             k,
	}
}

// AllocBytes 返回实际分配的位图字节数（含按字对齐）。
func (l *LegacyFilter) AllocBytes() int { return l.allocBytes }

// EffectiveBits 返回取模使用的有效位数。
func (l *LegacyFilter) EffectiveBits() uint64 { return l.effectiveBits }

// positions 逐字复刻基线 internal/bloom/bloom.go 的 pos：
// 每个探针新建 FNV-1a，先写一个探针序号字节再写键，最后对有效位数取模。
func (l *LegacyFilter) positions(key string) []int {
	out := make([]int, 0, l.k)
	for i := 0; i < l.k; i++ {
		h := fnv.New64a()
		_, _ = h.Write([]byte{byte(i)})
		_, _ = h.Write([]byte(key))
		out = append(out, int(h.Sum64()%l.effectiveBits))
	}
	return out
}

// Add 加入一个键（非原子 |=，与基线实现相同）。
func (l *LegacyFilter) Add(key string) {
	for _, p := range l.positions(key) {
		l.mem[p/64] |= 1 << uint(p%64)
	}
	l.n++
}

// MayContain 判断键是否可能存在。
func (l *LegacyFilter) MayContain(key string) bool {
	for _, p := range l.positions(key) {
		if l.mem[p/64]&(1<<uint(p%64)) == 0 {
			return false
		}
	}
	return true
}

// Count 返回 Add 次数。
func (l *LegacyFilter) Count() int { return l.n }

// K 返回探针数。
func (l *LegacyFilter) K() int { return l.k }

// MeasureFPR 在一批确定不存在的键上实测假阳性次数与比例。
func (l *LegacyFilter) MeasureFPR(prefix string, count int) (hits int, rate float64) {
	for i := 0; i < count; i++ {
		if l.MayContain(legacyMissKey(prefix, i)) {
			hits++
		}
	}
	return hits, float64(hits) / float64(count)
}

func legacyMissKey(prefix string, i int) string {
	// 用固定宽度，避免不同 i 产生意外前缀重叠。
	return fmt.Sprintf("%s%09d", prefix, i)
}
