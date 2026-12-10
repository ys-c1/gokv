package engine

import (
	"context"
	"math"
	"runtime"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

// latencyRing 保存最近的前台读延迟样本，供自适应调度器判断磁盘竞争程度。
type latencyRing struct {
	mu   sync.Mutex
	xs   []time.Duration
	cap  int
	head int
	full bool
}

func newLatencyRing(cap int) *latencyRing {
	if cap <= 0 {
		cap = 1024
	}
	return &latencyRing{xs: make([]time.Duration, cap), cap: cap}
}

func (r *latencyRing) record(d time.Duration) {
	r.mu.Lock()
	r.xs[r.head] = d
	r.head = (r.head + 1) % r.cap
	if r.head == 0 {
		r.full = true
	}
	r.mu.Unlock()
}

// percentile 返回最近样本的 q 分位（0..1）。
func (r *latencyRing) percentile(q float64) time.Duration {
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
		// 从最旧样本开始拷贝，保证排序语义一致。
		copy(cp, r.xs[r.head:])
		copy(cp[n-r.head:], r.xs[:r.head])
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

// pacer 是后台整理的 I/O 节拍器：
//  1. 令牌桶把整理写入限制在配置速率附近；
//  2. 自适应控制器根据前台读 p99 动态降速/加让步，竞争消失后缓慢恢复；
//  3. 每个小块结束都 Gosched，避免大 I/O 连续霸占磁盘队列。
type pacer struct {
	baseRate float64       // 字节/秒，0 表示不限
	mult     atomic.Uint64 // 以 math.Float64bits 存储的倍率

	mu     sync.Mutex
	tokens float64
	last   time.Time

	ring *latencyRing
	// 控制面每 tuneEvery 个块才重算一次分位/倍率，避免每块排序千样本。
	tuneEvery     int64
	cachedExtraNs atomic.Int64
	waitNs        atomic.Int64
	chunks        atomic.Int64
}

func newPacer(baseRateBytesPerSec int64, ring *latencyRing) *pacer {
	p := &pacer{baseRate: float64(baseRateBytesPerSec), ring: ring, last: time.Now(), tuneEvery: 8}
	p.mult.Store(math.Float64bits(1))
	if baseRateBytesPerSec <= 0 {
		p.baseRate = 0
	}
	return p
}

// tune 依据最近读延迟调整倍率与额外让步时间。
func (p *pacer) tune() time.Duration {
	if p.ring == nil {
		return 0
	}
	p99 := p.ring.percentile(0.99)
	cur := math.Float64frombits(p.mult.Load())
	var extra time.Duration
	switch {
	case p99 >= 6*time.Millisecond:
		cur *= 0.25
		if cur < 0.0625 {
			cur = 0.0625
		}
		extra = 5 * time.Millisecond
	case p99 >= 3*time.Millisecond:
		cur *= 0.5
		if cur < 0.125 {
			cur = 0.125
		}
		extra = 2 * time.Millisecond
	case p99 < 800*time.Microsecond:
		if cur < 1 {
			cur *= 1.25
			if cur > 1 {
				cur = 1
			}
		}
	}
	p.mult.Store(math.Float64bits(cur))
	return extra
}

// Wait 为即将写入的 n 字节获取节拍，并执行自适应让步。
func (p *pacer) Wait(ctx context.Context, n int) error {
	chunkNo := p.chunks.Add(1)
	runtime.Gosched() // 每个小块都让出 P，给前台请求调度机会

	var extra time.Duration
	if chunkNo%p.tuneEvery == 1 {
		extra = p.tune()
		p.cachedExtraNs.Store(int64(extra))
	} else {
		extra = time.Duration(p.cachedExtraNs.Load())
	}

	if p.baseRate > 0 && n > 0 {
		rate := p.baseRate * math.Float64frombits(p.mult.Load())
		if rate > 0 {
			p.mu.Lock()
			now := time.Now()
			p.tokens += now.Sub(p.last).Seconds() * rate
			p.last = now
			burst := rate * 0.05
			if burst < float64(n) {
				burst = float64(n)
			}
			if p.tokens > burst {
				p.tokens = burst
			}
			need := float64(n) - p.tokens
			if need > 0 {
				wait := time.Duration(need / rate * float64(time.Second))
				if wait > 20*time.Millisecond {
					wait = 20 * time.Millisecond // 分片睡眠，及时响应取消
				}
				p.tokens = 0
				p.mu.Unlock()
				start := time.Now()
				if err := sleepCtx(ctx, wait); err != nil {
					return err
				}
				p.waitNs.Add(time.Since(start).Nanoseconds())
			} else {
				p.tokens -= float64(n)
				p.mu.Unlock()
			}
		}
	}
	if extra > 0 {
		if err := sleepCtx(ctx, extra); err != nil {
			return err
		}
		p.waitNs.Add(int64(extra))
	}
	return nil
}

// sleepCtx 可被 ctx 取消。
func sleepCtx(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return nil
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}
