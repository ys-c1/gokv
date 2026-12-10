// Package bloom 是布隆过滤器。
//
// 基线版本（b5fcc15）只有“调用方手填 n、k，位图固定 n*10 bit”的玩具实现，
// 存在四个在工单中暴露的问题：
//   - 没有按目标误判率计算位图大小与哈希个数，参数漂移后误判率从 0.6% 涨到 8.4%；
//   - 每个探针新建一个 FNV 哈希并只靠一个前缀字节区分，k 没有上界；
//   - Add 对共享 uint64 字做非原子的 |=，并发写同一字会丢位（假阴性），race 不报才怪；
//   - 没有内存预算与占用统计，64MiB 上限无法校验。
//
// 本版保留 New(n,k)、Add、MayContain、Count 的旧 API 与旧尺寸约定，
// 新增 NewForFPR（按目标 FPR 求 m/k 并强制 64MiB 预算）、NewSized、
// Bytes/Bits/K/TheoreticalFPR 等观测接口；位图字用 atomic.Uint64，
// 并发 Add/MayContain 不需要外部加锁。
package bloom

import (
	"errors"
	"fmt"
	"math"
	"sync/atomic"
)

// DefaultMaxBytes 是工单规定的过滤器内存上限：64MiB。
const DefaultMaxBytes int64 = 64 << 20

// maxK 是哈希探针数的合理上界；p=1% 时最优 k≈7，再大只增开销不降误判。
const maxK = 64

var (
	// ErrInvalidParams 表示构造参数非法。
	ErrInvalidParams = errors.New("bloom: 参数非法")
	// ErrBudgetExceeded 表示按目标误判率与容量算出的位图超过内存预算。
	ErrBudgetExceeded = errors.New("bloom: 位图超过内存预算")
)

// Filter 是并发安全的位图布隆过滤器。
//
// 位图按 64 位字组织，每个字是一个 atomic.Uint64：不同 goroutine
// 置同一字里的不同位时用原子 Or，不会丢失更新。读取用原子 Load，
// 因此并发 Add 与 MayContain 可以同时进行，且不会出现布隆过滤器
// 最忌讳的“已加入键被判不存在”。
type Filter struct {
	words []atomic.Uint64
	m     uint64       // 实际可用位数，等于 len(words)*64
	k     int          // 每个元素的探针数
	n     atomic.Int64 // Add 调用次数（重复 Add 也计数，与旧版 Count 语义一致）
}

// Option 调整 NewForFPR 的构造行为。
type Option func(*options)

type options struct {
	maxBytes int64
}

// WithMaxBytes 设置位图内存预算（字节），默认 DefaultMaxBytes（64MiB）。
func WithMaxBytes(maxBytes int64) Option {
	return func(o *options) { o.maxBytes = maxBytes }
}

// New 按旧约定建过滤器：预期元素数 n、探针数 k，位图约 n*10 bit。
//
// 保留这个构造器是为了兼容既有调用与测试；新代码应优先用 NewForFPR
// 按目标误判率选参数。n 或 k 非正时回退为 1/1；k 超过 maxK 时截断。
func New(n, k int) *Filter {
	if n <= 0 || k <= 0 {
		n, k = 1, 1
	}
	words := (n*10 + 63) / 64
	if words < 1 {
		words = 1
	}
	return newFilter(words, k)
}

// NewSized 按显式位数 bits 与探针数 k 建过滤器，位数向上取整到 64 的倍数。
func NewSized(bits, k int) *Filter {
	if bits <= 0 {
		bits = 1
	}
	return newFilter((bits+63)/64, k)
}

func newFilter(words, k int) *Filter {
	if words < 1 {
		words = 1
	}
	if k < 1 {
		k = 1
	}
	if k > maxK {
		k = maxK
	}
	return &Filter{
		words: make([]atomic.Uint64, words),
		m:     uint64(words) * 64,
		k:     k,
	}
}

// NewForFPR 为 capacity 个不重复键构造目标误判率不高于 targetFPR 的过滤器。
//
// 经典最优参数：
//
//	m = -n * ln(p) / (ln2)^2  （位数）
//	k = round((m/n) * ln2)     （探针数）
//
// 实际在理论值上加 2% 位裕量，并在取整/按 64 位对齐后复核
// fprAt(capacity) <= targetFPR，不满足就逐字扩位。位图字节数超过
// 预算（默认 64MiB）时返回 ErrBudgetExceeded，而不是悄悄超内存。
func NewForFPR(capacity int, targetFPR float64, opts ...Option) (*Filter, error) {
	if capacity <= 0 {
		return nil, fmt.Errorf("%w: capacity=%d", ErrInvalidParams, capacity)
	}
	if !(targetFPR > 0 && targetFPR < 1) || math.IsNaN(targetFPR) {
		return nil, fmt.Errorf("%w: targetFPR=%v", ErrInvalidParams, targetFPR)
	}
	cfg := options{maxBytes: DefaultMaxBytes}
	for _, o := range opts {
		o(&cfg)
	}
	if cfg.maxBytes <= 0 {
		return nil, fmt.Errorf("%w: maxBytes=%d", ErrInvalidParams, cfg.maxBytes)
	}

	ln2 := math.Ln2
	mNeeded := uint64(math.Ceil(-float64(capacity) * math.Log(targetFPR) / (ln2 * ln2) * 1.02))
	k := int(math.Round(float64(mNeeded) / float64(capacity) * ln2))
	if k < 1 {
		k = 1
	}
	if k > maxK {
		k = maxK
	}
	words := int((mNeeded + 63) / 64)
	f := newFilter(words, k)

	// 取整与对齐可能让实际 FPR 略高于目标；逐字扩位直到满足或撞预算。
	for f.fprAt(capacity) > targetFPR {
		if int64(f.Bytes())+8 > cfg.maxBytes {
			return nil, fmt.Errorf("%w: n=%d p=%.4g 至少需要 %d 字节，预算 %d",
				ErrBudgetExceeded, capacity, targetFPR, f.Bytes()+8, cfg.maxBytes)
		}
		f.words = append(f.words, atomic.Uint64{})
		f.m += 64
	}
	if int64(f.Bytes()) > cfg.maxBytes {
		return nil, fmt.Errorf("%w: n=%d p=%.4g 需要 %d 字节，预算 %d",
			ErrBudgetExceeded, capacity, targetFPR, f.Bytes(), cfg.maxBytes)
	}
	return f, nil
}

// hashPair 用两个不同初值的 FNV-1a 得到一对 64 位哈希。
// 第二个哈希强制为奇数，配合 m 为 64 的倍数可减少探针位置退化。
// 探针 i 的位置用 Kirsch-Mitzenmacher 双哈希展开：h1 + i*h2 (mod m)，
// 只算两次哈希即可得到 k 个分布良好的位置。
func hashPair(key string) (uint64, uint64) {
	const (
		fnvPrime = 1099511628211
		offset1  = 14695981039346656037 // FNV-1a 64 标准偏移基
		seed2    = 0x9e3779b97f4a7c15
	)
	h1 := uint64(offset1)
	h2 := uint64(seed2)
	for i := 0; i < len(key); i++ {
		b := key[i]
		h1 ^= uint64(b)
		h1 *= fnvPrime
		h2 ^= uint64(b)
		h2 *= fnvPrime
	}
	return h1, h2 | 1
}

// setBit 用 CAS 循环置位一个原子字中的某位。
// 不使用 atomic.Uint64.Or（Go 1.23 才加入），以兼容 go.mod 的 go 1.21；
// 位已置时直接返回，减少重复 Add 与同字竞争下的 CAS 重试。
func setBit(w *atomic.Uint64, bit uint64) {
	for {
		old := w.Load()
		if old&bit != 0 {
			return
		}
		if w.CompareAndSwap(old, old|bit) {
			return
		}
	}
}

// Add 加入元素。重复加入同一键是幂等的（位 Or），Count 仍按调用次数累加。
func (f *Filter) Add(key string) {
	h1, h2 := hashPair(key)
	m := f.m
	for i := 0; i < f.k; i++ {
		p := (h1 + uint64(i)*h2) % m
		setBit(&f.words[p/64], 1<<uint(p%64))
	}
	f.n.Add(1)
}

// MayContain 判断键是否可能存在：任一探针位为 0 则必定不存在（无假阴性）；
// 全部为 1 时可能存在，假阳性率由参数决定。
func (f *Filter) MayContain(key string) bool {
	h1, h2 := hashPair(key)
	m := f.m
	for i := 0; i < f.k; i++ {
		p := (h1 + uint64(i)*h2) % m
		if f.words[p/64].Load()&(1<<uint(p%64)) == 0 {
			return false
		}
	}
	return true
}

// Count 返回 Add 被调用的次数（与旧版语义一致，包含重复键）。
func (f *Filter) Count() int { return int(f.n.Load()) }

// K 返回探针数。
func (f *Filter) K() int { return f.k }

// Bits 返回实际位图位数（64 的倍数）。
func (f *Filter) Bits() uint64 { return f.m }

// Words 返回位图的 64 位字数。
func (f *Filter) Words() int { return len(f.words) }

// Bytes 返回位图占用的字节数（不含 Filter 结构体本身）。
func (f *Filter) Bytes() int { return len(f.words) * 8 }

// fprAt 是插入 n 个不重复键时的经典理论误判率
// (1 - exp(-k*n/m))^k。
func (f *Filter) fprAt(n int) float64 {
	if n <= 0 {
		return 0
	}
	occupied := math.Exp(-float64(f.k) * float64(n) / float64(f.m))
	return math.Pow(1-occupied, float64(f.k))
}

// TheoreticalFPR 按当前 Count 估算理论误判率。
// 注意 Count 含重复 Add；对不重复 workload 即为真实插入键数。
func (f *Filter) TheoreticalFPR() float64 { return f.fprAt(f.Count()) }

// FPRAt 返回插入 n 个不重复键时的理论误判率，供构造参数核对与报告使用。
func (f *Filter) FPRAt(n int) float64 { return f.fprAt(n) }
