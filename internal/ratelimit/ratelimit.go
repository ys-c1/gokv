// Package ratelimit 做并发写入限速、突发计量与前台让路。
//
// 背景：裸令牌桶（见 internal/throttle）靠外部 Refill 补令牌，
// 没有真实时钟、没有突发计量，也不感知前台读延迟。tick 一旦堆积，
// 令牌按 tick*rate 一次性补齐，写线程可在一瞬间抽空整桶——
// 配置 50000 条/秒时实测突发到 180000 条/秒，前台读 p99 被顶到 210ms，
// 限速恢复后令牌再次积满、3 秒内又突发一次。本模块补齐四件事：
//
//   - 时间驱动的惰性补令牌，补充量按真实经过时间折算，不依赖外部 tick，
//     桶容量（burst）硬顶瞬时突发，目标突发不超过 60000 条/秒；
//   - 固定秒窗突发计数器，窗口尝试速率超阈值即记 BurstEvents，
//     并发写入下可观测；窗口只随时钟推进、与请求次数无关，
//     长期运行不累积误差，突发次数不会异常增加；
//   - 前台让路：读 p99 超阈值时 Tune 按步长压速率，回落后按步长放回，
//     带冷却窗口避免抖动，回升不超过配置速率，目标 p99 <= 15ms；
//   - 背压用阻塞式 WaitN，写入在入口排队而不是在内存里堆积，
//     等待队列有界（MaxWaiters），内存占用可控制在 256MB 以内。
//
// 读一致性不由本包保证：调用方须先有序追加 WAL 再发布到内存表，
// 限速只决定“何时允许进入写入路径”，不改变写入顺序。
package ratelimit

import (
	"sync"
	"sync/atomic"
	"time"

	"gokv/internal/model"
)

// MaxWaiters 是等待队列上限。每个等待者只占一个 channel 槽与一个
// goroutine 栈（量级 KB），256MB 内存预算下该上限远低于预算；
// 队列满时 WaitN 立即拒绝，把背压传回上游而不是无限排队吃光内存。
const MaxWaiters = 1 << 14

// Snapshot 是可观测计数的一致性快照（原子读）。
type Snapshot struct {
	Accepted    int64 // 放行条数
	Rejected    int64 // 非阻塞拒绝条数（AllowN 返回 false）
	Throttled   int64 // 经阻塞等待后放行的条数
	TimedOut    int64 // 等待超时的条数
	BurstEvents int64 // 尝试速率越过突发阈值的秒窗数（同窗只记一次）
	WindowRate  int64 // 上一完整秒窗的尝试速率（条/秒）
	Rate        int64 // 当前生效速率（条/秒）
}

// Limiter 是带时钟、突发计量与自适应让路的令牌桶，并发安全。
type Limiter struct {
	mu sync.Mutex // 保护令牌与窗口状态；指标计数走原子量，不占此锁

	configRate int64 // 配置的稳态速率，回升不得超过它
	rate       int64 // 当前生效速率，条/秒
	burst      int64 // 桶容量，硬顶瞬时突发
	burstLimit int64 // 突发判定阈值，条/秒（SLO，默认取桶容量）
	tokens     int64 // 当前令牌（以“条”为单位）
	last       time.Time

	window        time.Time // 固定秒窗起点
	windowAttempt int64     // 当前窗口尝试写入条数（含被拒），反映来水压力
	lastWinRate   int64     // 上一完整秒窗的尝试速率
	windowBursted bool      // 当前窗口是否已记过一次突发

	// 前台让路状态
	minRate   int64
	step      int64
	p99Limit  time.Duration
	coolDown  time.Duration
	lastTune  time.Time
	backedOff bool

	// 有界等待队列，防止写入 goroutine 无限堆积撑爆内存
	waiters chan struct{}

	// 可注入时钟，测试用；生产为 time.Now
	now func() time.Time

	accepted    atomic.Int64
	rejected    atomic.Int64
	throttled   atomic.Int64
	timedOut    atomic.Int64
	burstEvents atomic.Int64
}

// Config 是限速器参数。
type Config struct {
	Rate       int64         // 稳态速率，条/秒，须 > 0
	Burst      int64         // 桶容量，即瞬时突发硬顶（条），须 > 0；目标 60000 条/秒就取 60000
	BurstLimit int64         // 突发判定阈值（条/秒），0 表示取 Burst
	MinRate    int64         // 让路时允许压到的最低速率，0 表示 Rate/10
	P99Limit   time.Duration // 前台读 p99 阈值，0 表示 15ms
	CoolDown   time.Duration // 两次 Tune 的最小间隔，0 表示 100ms
}

// New 建限速器。Rate/Burst 非法时返回 model.ErrBadOption。
func New(c Config) (*Limiter, error) {
	if c.Rate <= 0 || c.Burst <= 0 {
		return nil, model.ErrBadOption
	}
	if c.BurstLimit <= 0 {
		c.BurstLimit = c.Burst
	}
	if c.MinRate <= 0 {
		c.MinRate = c.Rate / 10
		if c.MinRate == 0 {
			c.MinRate = 1
		}
	}
	if c.MinRate > c.Rate {
		return nil, model.ErrBadOption
	}
	if c.P99Limit <= 0 {
		c.P99Limit = 15 * time.Millisecond
	}
	if c.CoolDown <= 0 {
		c.CoolDown = 100 * time.Millisecond
	}
	step := c.Rate / 10
	if step == 0 {
		step = 1
	}
	now := time.Now()
	return &Limiter{
		configRate: c.Rate,
		rate:       c.Rate,
		burst:      c.Burst,
		burstLimit: c.BurstLimit,
		tokens:     c.Burst, // 初始满桶：只允许启动时一桶突发，之后受时间约束
		last:       now,
		window:     now.Truncate(time.Second),
		minRate:    c.MinRate,
		step:       step,
		p99Limit:   c.P99Limit,
		coolDown:   c.CoolDown,
		waiters:    make(chan struct{}, MaxWaiters),
		now:        time.Now,
	}, nil
}

// refill 按真实经过时间惰性补令牌。必须持锁调用。
// 与裸桶的关键差别：补充量 = 经过纳秒 * rate / 1e9，
// tick 堆积也补不出超过“时间允许”的令牌，且永远不超过 burst。
func (l *Limiter) refill(now time.Time) {
	elapsed := now.Sub(l.last).Nanoseconds()
	if elapsed <= 0 || l.rate <= 0 {
		return
	}
	add := elapsed * l.rate / int64(time.Second)
	if add <= 0 {
		// 不足一个令牌的时间片：不推进 last，亚令牌级零头留到下次累计
		return
	}
	l.tokens += add
	if l.tokens > l.burst {
		l.tokens = l.burst
	}
	// 只按折算成令牌的纳秒推进，保留时间零头
	consumedNanos := add * int64(time.Second) / l.rate
	l.last = l.last.Add(time.Duration(consumedNanos))
}

// rollWindow 推进固定秒窗并计量突发。必须持锁调用。
// 计量口径是“尝试写入”（含被拒请求），这样即使限速把突发硬压在桶容量内，
// 来水侧的突发压力仍然可观测。突发在当前窗口尝试数越过阈值的当下立即
// 记一次（windowBursted 保证同窗不重复）；窗口闭合只留存该窗速率，
// 不再计数，避免与即时路径双算。窗口只由时钟推进、与请求次数无关，
// 长期运行不累积误差。
func (l *Limiter) rollWindow(now time.Time, n int64) {
	w := now.Truncate(time.Second)
	if !w.Equal(l.window) {
		// 逐秒闭合所有跳过的窗口：无请求的窗口速率记 0，
		// 保证 lastWinRate 始终是“最近一个完整秒窗”的速率，
		// 也保证长期运行下窗口计数不重不漏。
		for cur := l.window.Add(time.Second); !cur.After(w); cur = cur.Add(time.Second) {
			l.lastWinRate = l.windowAttempt
			l.window = cur
			l.windowAttempt = 0
			l.windowBursted = false
		}
	}
	l.windowAttempt += n
	if !l.windowBursted && l.windowAttempt > l.burstLimit {
		l.windowBursted = true
		l.burstEvents.Add(1)
	}
}

// AllowN 非阻塞尝试消费 n 个令牌，不足立即返回 false 并计 Rejected。
func (l *Limiter) AllowN(n int64) bool {
	if n <= 0 || n > l.burst {
		return false
	}
	l.mu.Lock()
	now := l.now()
	l.refill(now)
	if l.tokens < n {
		// 拒绝也要进窗口计量：来水突发不因被限速挡住而变成“不可观测”
		l.rollWindow(now, n)
		l.mu.Unlock()
		l.rejected.Add(1)
		return false
	}
	l.tokens -= n
	l.rollWindow(now, n)
	l.mu.Unlock()
	l.accepted.Add(1)
	return true
}

// WaitN 阻塞消费 n 个令牌，对写入施加背压。
// 等待队列满（上游严重过载）或超时则拒绝，保证内存有界。
func (l *Limiter) WaitN(n int64, timeout time.Duration) bool {
	if n <= 0 || n > l.burst {
		return false
	}
	// 先占队列槽：把在途写者数变成有界资源，内存占用因此可预估
	select {
	case l.waiters <- struct{}{}:
	default:
		l.rejected.Add(1)
		return false
	}
	defer func() { <-l.waiters }()

	deadline := time.Time{}
	if timeout > 0 {
		deadline = l.now().Add(timeout)
	}
	timer := time.NewTimer(time.Hour)
	if !timer.Stop() {
		<-timer.C
	}
	defer timer.Stop()
	for {
		l.mu.Lock()
		now := l.now()
		l.refill(now)
		if l.tokens >= n {
			l.tokens -= n
			l.rollWindow(now, n)
			l.mu.Unlock()
			l.accepted.Add(1)
			l.throttled.Add(1)
			return true
		}
		need := n - l.tokens
		waitNanos := need * int64(time.Second) / l.rate
		if waitNanos <= 0 {
			waitNanos = 1 // 防整秒折算为 0 时 timer 立即到期造成空转
		}
		l.mu.Unlock()

		// 单个 timer 同时承担“攒够令牌”与“整体超时”两个唤醒点，
		// 不引入 time.After，热路径零额外分配。
		if !deadline.IsZero() {
			if remain := time.Until(deadline); remain <= 0 {
				l.timedOut.Add(1)
				return false
			} else if waitNanos > remain.Nanoseconds() {
				waitNanos = remain.Nanoseconds()
			}
		}
		timer.Reset(time.Duration(waitNanos))
		<-timer.C
		if !deadline.IsZero() && !l.now().Before(deadline) {
			l.timedOut.Add(1)
			return false
		}
	}
}

// Tune 按前台读 p99 反馈调整速率：超阈值降速让路，回落到阈值一半以下
// 且在冷却期外则按步长回升，回升不超过配置速率。
// 固定步长加冷却窗口，避免在阈值附近抖动使突发反复出现。
func (l *Limiter) Tune(p99 time.Duration) {
	l.mu.Lock()
	defer l.mu.Unlock()
	now := l.now()
	if now.Sub(l.lastTune) < l.coolDown {
		return
	}
	if p99 > l.p99Limit {
		if l.rate > l.minRate {
			l.rate -= l.step
			if l.rate < l.minRate {
				l.rate = l.minRate
			}
			l.backedOff = true
			l.lastTune = now
		}
		return
	}
	// 只在曾经降过速、且读延迟充分回落之后回升
	if l.backedOff && p99 <= l.p99Limit/2 {
		l.rate += l.step
		if l.rate >= l.configRate {
			l.rate = l.configRate
			l.backedOff = false
		}
		l.lastTune = now
	}
}

// Rate 返回当前生效速率（条/秒）。
func (l *Limiter) Rate() int64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.rate
}

// Snapshot 取可观测计数快照。并发写入下突发计数同样准确：
// BurstEvents 与窗口状态在同一把锁内更新，计数读取走原子量。
func (l *Limiter) Snapshot() Snapshot {
	l.mu.Lock()
	winRate := l.lastWinRate
	cur := l.rate
	l.mu.Unlock()
	return Snapshot{
		Accepted:    l.accepted.Load(),
		Rejected:    l.rejected.Load(),
		Throttled:   l.throttled.Load(),
		TimedOut:    l.timedOut.Load(),
		BurstEvents: l.burstEvents.Load(),
		WindowRate:  winRate,
		Rate:        cur,
	}
}
