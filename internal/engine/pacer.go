package engine

import (
	"sort"
	"sync"
	"time"
)

// latencyRing 保存最近的前台读延迟样本（定容环形，绝不随运行时长增长），
// 供自适应调度判断磁盘竞争程度与验收窗口 p99。
type latencyRing struct {
	mu   sync.Mutex
	xs   []time.Duration
	cap  int
	head int
	full bool
}

func newLatencyRing(cap int) *latencyRing {
	if cap <= 0 {
		cap = 4096
	}
	return &latencyRing{xs: make([]time.Duration, cap), cap: cap}
}

func (r *latencyRing) record(d time.Duration) {
	if r == nil {
		return
	}
	r.mu.Lock()
	r.xs[r.head] = d
	r.head++
	if r.head >= r.cap {
		r.head = 0
		r.full = true
	}
	r.mu.Unlock()
}

// percentile 返回最近样本的 q 分位（0..1）。
func (r *latencyRing) percentile(q float64) time.Duration {
	if r == nil {
		return 0
	}
	r.mu.Lock()
	n := r.cap
	if !r.full {
		n = r.head
	}
	if n == 0 {
		r.mu.Unlock()
		return 0
	}
	cp := make([]time.Duration, n)
	if r.full {
		copy(cp, r.xs)
	} else {
		copy(cp, r.xs[:n])
	}
	r.mu.Unlock()
	sort.Slice(cp, func(i, j int) bool { return cp[i] < cp[j] })
	idx := int(float64(n-1) * q)
	if idx < 0 {
		idx = 0
	}
	if idx >= n {
		idx = n - 1
	}
	return cp[idx]
}

// reset 清空窗口（验收工具在正式测量前归零用）。
func (r *latencyRing) reset() {
	if r == nil {
		return
	}
	r.mu.Lock()
	r.head = 0
	r.full = false
	for i := range r.xs {
		r.xs[i] = 0
	}
	r.mu.Unlock()
}

// pacer 是令牌桶写出节流器，并以前台读 p99 自适应降速：
// 读延迟升高说明后台 I/O 正在与前台争抢，就把整理写速压到基础速率的 25%；
// 读路径安静时恢复满速。所有等待都可被 closeCh 打断。
type pacer struct {
	mu       sync.Mutex
	rateBps  int64
	tokens   float64
	last     time.Time
	ring     *latencyRing
	closeCh  <-chan struct{}
	waitedNs int64
}

func newPacer(rateBps int64, ring *latencyRing, closeCh <-chan struct{}) *pacer {
	if rateBps <= 0 {
		rateBps = DefaultCompactRateBps
	}
	return &pacer{
		rateBps: rateBps,
		tokens:  float64(rateBps) * 0.05, // 初始突发 50ms
		last:    time.Now(),
		ring:    ring,
		closeCh: closeCh,
	}
}

// rateMult 根据最近读 p99 返回速率系数。
func (p *pacer) rateMult() float64 {
	p99 := p.ring.percentile(0.99)
	switch {
	case p99 >= 2*time.Millisecond:
		return 0.25
	case p99 >= 800*time.Microsecond:
		return 0.5
	default:
		return 1
	}
}

// Wait 阻塞直到允许写入 n 字节（令牌不足时按缺失时间睡眠）。
func (p *pacer) Wait(n int) {
	if p == nil || p.rateBps <= 0 || n <= 0 {
		return
	}
	for {
		p.mu.Lock()
		now := time.Now()
		elapsed := now.Sub(p.last).Seconds()
		p.last = now
		p.tokens += elapsed * float64(p.rateBps) * p.rateMult()
		maxTokens := float64(p.rateBps) * 0.1
		if p.tokens > maxTokens {
			p.tokens = maxTokens
		}
		if p.tokens >= float64(n) {
			p.tokens -= float64(n)
			p.mu.Unlock()
			return
		}
		need := float64(n) - p.tokens
		wait := time.Duration(need / (float64(p.rateBps) * p.rateMult()) * float64(time.Second))
		if wait < time.Millisecond {
			wait = time.Millisecond
		}
		p.mu.Unlock()

		t := time.NewTimer(wait)
		select {
		case <-p.closeCh:
			t.Stop()
			return
		case <-t.C:
		}
	}
}

// WaitTotal 返回累计节流等待（测试/观测用）。
func (p *pacer) WaitTotal() time.Duration {
	p.mu.Lock()
	defer p.mu.Unlock()
	return time.Duration(p.waitedNs)
}
