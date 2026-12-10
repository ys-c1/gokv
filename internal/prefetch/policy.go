package prefetch

import (
	"math"
	"sync"
)

// Policy 决定一次按需读之后应该预取哪些块。Engine 在互斥锁内调用
// Observe/Plan/Record；实现自身也可以加锁，便于脱离 Engine 单独使用。
type Policy interface {
	// Observe 记录一次按需读的块号（按调用顺序），用于识别顺序流。
	Observe(id int64)
	// Plan 给出锚点 id 之后值得预取的块号列表。
	Plan(anchor int64) []int64
	// Record 反馈一个预取块的结局：used=true 表示被按需读消费，
	// false 表示未被消费即被淘汰/失效。
	Record(used bool)
	// Depth 返回当前策略实际使用的深度上限。
	Depth() int
	// Sequentiality 返回观测到的相邻访问比例（0~1 的 EWMA）。
	Sequentiality() float64
}

// AdaptiveConfig 是自适应策略的参数。零值会被 DefaultAdaptiveConfig 补齐。
type AdaptiveConfig struct {
	// StartDepth 是每检测到一段新顺序流时的初始预取深度。
	// 低顺序度负载下取 1：只预取下一块，浪费面最小。
	StartDepth int
	// MaxDepth 是深度天花板（事故里被错误常开的 64 作为上限保留，
	// 但只有顺序流持续且利用率达标时才会接近它）。
	MaxDepth int
	// MinDepth 是反馈收缩时的深度下限。
	MinDepth int
	// TargetUtil 是期望的预取块利用率（题面门禁 0.4）。
	TargetUtil float64
	// EMAAlpha 是利用率 EWMA 的平滑系数。
	EMAAlpha float64
	// SeqAlpha 是顺序度 EWMA 的平滑系数。
	SeqAlpha float64
	// GrowEvery 每收到多少个结局反馈允许深度 +1。
	GrowEvery int
	// ShrinkFactor 利用率不达标时深度的收缩比例（0.5 = 对半砍）。
	ShrinkFactor float64
}

// DefaultAdaptiveConfig 返回与题面门禁匹配的保守默认参数。
func DefaultAdaptiveConfig() AdaptiveConfig {
	return AdaptiveConfig{
		StartDepth:   1,
		MaxDepth:     64,
		MinDepth:     1,
		TargetUtil:   0.4,
		EMAAlpha:     0.08,
		SeqAlpha:     0.02,
		GrowEvery:    4,
		ShrinkFactor: 0.5,
	}
}

// AdaptivePolicy 是核心修复：
//
//   - 用相邻块访问（id 与上一次读相差 ±1）识别顺序流，维护顺序度 EWMA；
//   - 只有处在顺序流中才产生预取候选，随机读阶段一个块都不预取，
//     从源头消除 ρ=0.05 下 95% 的无效预取；
//   - 每个新流从 StartDepth 起步，依据预取块真实结局的利用率 EWMA
//     做 AIMD 式调整：达标才缓慢加深，不达标立即收缩；
//   - 深度永远不超过 MaxDepth（默认 64）与 MinDepth。
//
// 这样在极低顺序度边界上预取量自动收敛到接近零，而在真正的顺序扫描
// 中又能逐步加深以换取读延迟。
type AdaptivePolicy struct {
	mu sync.Mutex
	c  AdaptiveConfig

	prev     int64
	seqEMA   float64
	session  bool // 当前是否处于一段连续同向相邻访问中
	dir      int  // +1 向前，-1 向后
	depth    int  // 当前流使用的深度
	utilEMA  float64
	outcomes int
}

// NewAdaptivePolicy 创建自适应策略。
func NewAdaptivePolicy(cfg AdaptiveConfig) *AdaptivePolicy {
	d := DefaultAdaptiveConfig()
	if cfg.StartDepth > 0 {
		d.StartDepth = cfg.StartDepth
	}
	if cfg.MaxDepth > 0 {
		d.MaxDepth = cfg.MaxDepth
	}
	if cfg.MinDepth >= 0 {
		d.MinDepth = cfg.MinDepth
	}
	if cfg.TargetUtil > 0 && cfg.TargetUtil <= 1 {
		d.TargetUtil = cfg.TargetUtil
	}
	if cfg.EMAAlpha > 0 && cfg.EMAAlpha <= 1 {
		d.EMAAlpha = cfg.EMAAlpha
	}
	if cfg.SeqAlpha > 0 && cfg.SeqAlpha <= 1 {
		d.SeqAlpha = cfg.SeqAlpha
	}
	if cfg.GrowEvery > 0 {
		d.GrowEvery = cfg.GrowEvery
	}
	if cfg.ShrinkFactor > 0 && cfg.ShrinkFactor <= 1 {
		d.ShrinkFactor = cfg.ShrinkFactor
	}
	if d.MinDepth > d.StartDepth {
		d.StartDepth = d.MinDepth
	}
	if d.StartDepth > d.MaxDepth {
		d.StartDepth = d.MaxDepth
	}
	return &AdaptivePolicy{
		c:       d,
		seqEMA:  0,
		utilEMA: d.TargetUtil, // 中性先验，避免起步阶段过度收缩
		depth:   d.StartDepth,
	}
}

// Observe 见 Policy。
func (p *AdaptivePolicy) Observe(id int64) {
	p.mu.Lock()
	defer p.mu.Unlock()

	adjacent := p.prev != 0 && abs64(id-p.prev) == 1
	if p.prev != 0 {
		signal := 0.0
		if adjacent {
			signal = 1
		}
		p.seqEMA += p.c.SeqAlpha * (signal - p.seqEMA)
	}

	if adjacent {
		dir := 1
		if id < p.prev {
			dir = -1
		}
		if !p.session || dir != p.dir {
			// 一段新顺序流的第一次相邻跳变：深度回到保守起点。
			p.session = true
			p.dir = dir
			p.depth = p.c.StartDepth
		}
		// 同一段流的持续加深由 Record 的结局反馈驱动。
	} else {
		// 跳变到无关块：顺序流结束，后续随机读不触发预取。
		p.session = false
	}
	p.prev = id
}

// Plan 见 Policy。
func (p *AdaptivePolicy) Plan(anchor int64) []int64 {
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.session || p.depth <= 0 {
		return nil
	}
	out := make([]int64, 0, p.depth)
	for k := 1; k <= p.depth; k++ {
		out = append(out, anchor+int64(p.dir)*int64(k))
	}
	return out
}

// Record 见 Policy。
func (p *AdaptivePolicy) Record(used bool) {
	p.mu.Lock()
	defer p.mu.Unlock()

	v := 0.0
	if used {
		v = 1
	}
	p.utilEMA += p.c.EMAAlpha * (v - p.utilEMA)
	p.outcomes++
	if p.outcomes%p.c.GrowEvery != 0 {
		return
	}
	if p.utilEMA >= p.c.TargetUtil {
		if p.depth < p.c.MaxDepth {
			p.depth++
		}
		return
	}
	shrunk := int(math.Floor(float64(p.depth) * p.c.ShrinkFactor))
	if shrunk < p.c.MinDepth {
		shrunk = p.c.MinDepth
	}
	if shrunk > p.depth {
		shrunk = p.depth
	}
	p.depth = shrunk
}

// Depth 见 Policy。
func (p *AdaptivePolicy) Depth() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.depth
}

// Sequentiality 见 Policy。
func (p *AdaptivePolicy) Sequentiality() float64 {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.seqEMA
}

// 编译期保证接口实现。
var _ Policy = (*AdaptivePolicy)(nil)

// NaivePolicy 复现事故中的做法：不管访问模式，每次读都向前预取固定
// Depth 个块（题面中的深度 64）。保留它用于改前/改后同口径对照，
// 生产路径默认使用 AdaptivePolicy。
type NaivePolicy struct {
	mu    sync.Mutex
	depth int
}

// NewNaivePolicy 创建固定深度盲预取策略；depth<=0 时取 64。
func NewNaivePolicy(depth int) *NaivePolicy {
	if depth <= 0 {
		depth = 64
	}
	return &NaivePolicy{depth: depth}
}

// Observe 不做模式识别。
func (p *NaivePolicy) Observe(int64) {}

// Plan 始终返回 anchor+1 .. anchor+depth。
func (p *NaivePolicy) Plan(anchor int64) []int64 {
	p.mu.Lock()
	d := p.depth
	p.mu.Unlock()
	out := make([]int64, 0, d)
	for k := 1; k <= d; k++ {
		out = append(out, anchor+int64(k))
	}
	return out
}

// Record 忽略结局反馈——这正是它在随机负载下浪费 89% 的原因。
func (p *NaivePolicy) Record(bool) {}

// Depth 返回固定深度。
func (p *NaivePolicy) Depth() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.depth
}

// Sequentiality 盲预取不度量顺序度，恒为 0。
func (p *NaivePolicy) Sequentiality() float64 { return 0 }

var _ Policy = (*NaivePolicy)(nil)

func abs64(x int64) int64 {
	if x < 0 {
		return -x
	}
	return x
}
