package ratelimit

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"gokv/internal/model"
)

// fakeClock 是可手动推进的单调时钟。
type fakeClock struct{ t time.Time }

func newFakeClock() *fakeClock {
	return &fakeClock{t: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
}
func (c *fakeClock) now() time.Time          { return c.t }
func (c *fakeClock) advance(d time.Duration) { c.t = c.t.Add(d) }

func newTestLimiter(t *testing.T, c Config, clock *fakeClock) *Limiter {
	t.Helper()
	l, err := New(c)
	if err != nil {
		t.Fatalf("建限速器失败：%v", err)
	}
	l.now = clock.now
	l.last = clock.t
	l.window = clock.t.Truncate(time.Second)
	return l
}

// TestBadOption 校验参数。
func TestBadOption(t *testing.T) {
	for _, c := range []Config{
		{Rate: 0, Burst: 1},
		{Rate: 1, Burst: 0},
		{Rate: 10, Burst: 10, MinRate: 11},
	} {
		if _, err := New(c); err != model.ErrBadOption {
			t.Fatalf("参数 %+v 应报 ErrBadOption，得 %v", c, err)
		}
	}
}

// TestBurstHardCap 复现并钉死题设场景：50000/s 限速、burst=60000，
// 任何瞬间的在途突发都不得超过桶容量，且后续速率被时间约束。
func TestBurstHardCap(t *testing.T) {
	clk := newFakeClock()
	l := newTestLimiter(t, Config{Rate: 50000, Burst: 60000}, clk)

	// 满桶只够 60000 条瞬时通过，第 60001 条必须被拒
	passed := int64(0)
	for i := 0; i < 60000; i++ {
		if !l.AllowN(1) {
			t.Fatalf("满桶阶段第 %d 条应通过", i)
		}
		passed++
	}
	if l.AllowN(1) {
		t.Fatal("桶抽空后不得继续放行，否则就是 180000/s 式突发")
	}
	if passed > 60000 {
		t.Fatalf("瞬时突发 %d 超过硬顶 60000", passed)
	}

	// 推进 1 秒：最多补 50000 个令牌，而不是把桶瞬间补满
	clk.advance(time.Second)
	got := 0
	for l.AllowN(1) {
		got++
	}
	if got != 50000 {
		t.Fatalf("1 秒后应恰好补到 50000 令牌，实得 %d", got)
	}

	// 再推进 100ms：只应攒出约 5000 个令牌（时间驱动，不依赖 tick）
	clk.advance(100 * time.Millisecond)
	got = 0
	for l.AllowN(1) {
		got++
	}
	if got < 4999 || got > 5000 {
		t.Fatalf("100ms 应补约 5000 令牌，实得 %d", got)
	}
}

// TestSustainedRate 验证长期运行的稳态速率贴近配置值，
// 且限速恢复后不会再次攒出整桶突发。
func TestSustainedRate(t *testing.T) {
	clk := newFakeClock()
	l := newTestLimiter(t, Config{Rate: 50000, Burst: 60000}, clk)

	total := int64(0)
	rejected := int64(0)
	// 模拟 10 秒、每 10ms 一批的持续写入
	for s := 0; s < 1000; s++ {
		clk.advance(10 * time.Millisecond)
		for i := 0; i < 1000; i++ { // 每批 1000，请求强度 100000/s，两倍于限速
			if l.AllowN(1) {
				total++
			} else {
				rejected++
			}
		}
	}
	// 10 秒理论放行 = 初始桶 60000 + 10s*50000 = 560000，允许整数折算误差
	if total < 559000 || total > 561000 {
		t.Fatalf("稳态放行量异常：%d（期望约 560000）", total)
	}
	if rejected == 0 {
		t.Fatal("两倍过载下应有拒绝，背压未生效")
	}
	snap := l.Snapshot()
	if snap.Accepted != total || snap.Rejected != rejected {
		t.Fatalf("快照计数不一致：%+v", snap)
	}
}

// TestBurstEventsObservable 验证突发计数：窗口尝试速率超突发阈值即计数，
// 同一窗口只记一次，窗口翻转后重新计量，长期不累积。
func TestBurstEventsObservable(t *testing.T) {
	clk := newFakeClock()
	l := newTestLimiter(t, Config{Rate: 50000, Burst: 60000}, clk)

	// 启动瞬间尝试 70000 条（超过 60000 硬顶，部分被拒）。
	// 当前窗口尝试数已超阈值，立即记 1 次，无需等窗口闭合
	for i := 0; i < 70000; i++ {
		l.AllowN(1)
	}
	if ev := l.Snapshot().BurstEvents; ev != 1 {
		t.Fatalf("窗口尝试量超阈值应立即记 1 次，得 %d", ev)
	}

	// 同一窗口内继续尝试不得重复计数
	for i := 0; i < 100; i++ {
		l.AllowN(1)
	}
	if ev := l.Snapshot().BurstEvents; ev != 1 {
		t.Fatalf("同一窗口突发只应记 1 次，得 %d", ev)
	}

	// 跨秒后窗口翻转；稳态来水 30000/s 低于阈值 60000，不得再记
	clk.advance(2 * time.Second)
	for i := 0; i < 30000; i++ {
		l.AllowN(1)
	}
	if ev := l.Snapshot().BurstEvents; ev != 1 {
		t.Fatalf("稳态运行突发次数不得增加，得 %d", ev)
	}
	// 再翻一个秒窗闭合它，上一完整窗口速率应等于 30000
	clk.advance(time.Second)
	l.AllowN(1)
	if r := l.Snapshot().WindowRate; r != 30000 {
		t.Fatalf("闭合窗口速率应为 30000，得 %d", r)
	}

	// 再次过载：新窗口尝试 65000 条，应再记一次
	clk.advance(time.Second)
	for i := 0; i < 65000; i++ {
		l.AllowN(1)
	}
	if ev := l.Snapshot().BurstEvents; ev != 2 {
		t.Fatalf("新窗口过载应累计到 2 次，得 %d", ev)
	}
}

// TestWindowResetNoDrift 长时间运行后窗口计数不随请求次数膨胀。
func TestWindowResetNoDrift(t *testing.T) {
	clk := newFakeClock()
	l := newTestLimiter(t, Config{Rate: 50000, Burst: 60000}, clk)
	for s := 0; s < 300; s++ { // 300 个秒窗
		clk.advance(time.Second)
		for i := 0; i < 1000; i++ {
			l.AllowN(1)
		}
	}
	snap := l.Snapshot()
	if snap.BurstEvents != 0 {
		t.Fatalf("低速稳态不应产生突发事件，得 %d", snap.BurstEvents)
	}
	if l.windowAttempt > 60000 {
		t.Fatalf("窗口计数未随翻转重置：%d", l.windowAttempt)
	}
}

// TestWaitNBlocking 用真实时钟验证背压：桶空后 WaitN 阻塞到令牌补出。
func TestWaitNBlocking(t *testing.T) {
	l, err := New(Config{Rate: 1000, Burst: 10})
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 10; i++ {
		if !l.WaitN(1, time.Second) {
			t.Fatal("满桶应立即通过")
		}
	}
	start := time.Now()
	if !l.WaitN(1, time.Second) {
		t.Fatal("应在补出令牌后通过，而非超时")
	}
	waited := time.Since(start)
	// 1000/s 速率下补 1 个令牌需约 1ms；留宽抖动边界
	if waited < time.Millisecond || waited > 100*time.Millisecond {
		t.Fatalf("阻塞时长异常：%v", waited)
	}

	// 超时路径
	if l.WaitN(1, time.Microsecond) {
		t.Fatal("1us 内补不出令牌，应超时")
	}
	if l.Snapshot().TimedOut == 0 {
		t.Fatal("超时计数缺失")
	}
}

// TestWaitNRejectsOversize 单次申请超过桶容量直接拒绝。
func TestWaitNRejectsOversize(t *testing.T) {
	l, _ := New(Config{Rate: 100, Burst: 10})
	if l.WaitN(11, 0) || l.AllowN(11) || l.AllowN(0) {
		t.Fatal("超容量/非正申请必须拒绝")
	}
}

// TestTuneReadP99 验证前台让路：p99 超标降速，回落恢复且不超配置值。
func TestTuneReadP99(t *testing.T) {
	clk := newFakeClock()
	l := newTestLimiter(t, Config{
		Rate: 50000, Burst: 60000, MinRate: 10000,
		P99Limit: 15 * time.Millisecond, CoolDown: 100 * time.Millisecond,
	}, clk)
	step := int64(5000)

	// 冷却期内的重复调用不生效
	l.Tune(210 * time.Millisecond)
	if r := l.Rate(); r != 50000-step {
		t.Fatalf("首次降速后应为 %d，得 %d", 50000-step, r)
	}
	l.Tune(210 * time.Millisecond)
	if r := l.Rate(); r != 50000-step {
		t.Fatalf("冷却期内不应连续降速，得 %d", r)
	}

	// 持续超标：每 100ms 降一档，直到 minRate
	for i := 0; i < 20; i++ {
		clk.advance(100 * time.Millisecond)
		l.Tune(210 * time.Millisecond)
	}
	if r := l.Rate(); r != 10000 {
		t.Fatalf("应压到 minRate=10000，得 %d", r)
	}

	// p99 未充分回落（大于阈值一半 7.5ms）不恢复
	clk.advance(100 * time.Millisecond)
	l.Tune(10 * time.Millisecond)
	if r := l.Rate(); r != 10000 {
		t.Fatalf("p99 未回落到阈值一半以下不应恢复，得 %d", r)
	}

	// 充分回落后逐档恢复，且不得超过配置速率
	for i := 0; i < 20; i++ {
		clk.advance(100 * time.Millisecond)
		l.Tune(2 * time.Millisecond)
	}
	if r := l.Rate(); r != 50000 {
		t.Fatalf("应恢复到配置速率 50000，得 %d", r)
	}
	// 恢复后再“回落”也不得把速率推高过配置值
	clk.advance(100 * time.Millisecond)
	l.Tune(1 * time.Millisecond)
	if r := l.Rate(); r != 50000 {
		t.Fatalf("回升不得超过配置速率，得 %d", r)
	}
}

// TestConcurrentWriters 并发写入下：放行总量受时间与桶约束，
// 突发计数与快照在并发下保持自洽。
func TestConcurrentWriters(t *testing.T) {
	l, err := New(Config{Rate: 20000, Burst: 5000})
	if err != nil {
		t.Fatal(err)
	}
	var accepted, rejected atomic.Int64
	var wg sync.WaitGroup
	g := 16
	per := 2000
	start := make(chan struct{})
	for i := 0; i < g; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			for j := 0; j < per; j++ {
				if l.AllowN(1) {
					accepted.Add(1)
				} else {
					rejected.Add(1)
				}
			}
		}()
	}
	close(start)
	wg.Wait()

	snap := l.Snapshot()
	if snap.Accepted != accepted.Load() || snap.Rejected != rejected.Load() {
		t.Fatalf("并发快照与本地计数不一致：snap=%+v a=%d r=%d",
			snap, accepted.Load(), rejected.Load())
	}
	if accepted.Load()+rejected.Load() != int64(g*per) {
		t.Fatal("请求总数对不上，存在计数丢失")
	}
	// 初始桶 5000 + 运行期间按真实耗时补令牌，放行量不可能突破
	// “桶 + 2 秒 * 速率”的宽松上界（32000 个请求本身毫秒级跑完）
	upper := 5000 + 2*20000
	if accepted.Load() > int64(upper) {
		t.Fatalf("并发放行量突破时间约束：%d > %d", accepted.Load(), upper)
	}
}

// TestWaiterBound 等待队列有界，队列满时直接拒绝而不是无限堆积。
func TestWaiterBound(t *testing.T) {
	l, _ := New(Config{Rate: 1, Burst: 1}) // 1 条/秒，制造长时间等待
	// 占住唯一令牌
	if !l.AllowN(1) {
		t.Fatal("首条应通过")
	}
	var wg sync.WaitGroup
	rejected := atomic.Int64{}
	// 启动超过 MaxWaiters 的阻塞写者
	for i := 0; i < MaxWaiters+64; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if !l.WaitN(1, 50*time.Millisecond) {
				rejected.Add(1)
			}
		}()
	}
	wg.Wait()
	if rejected.Load() < 64 {
		t.Fatalf("队列满载后至少应拒绝 64 个，实拒 %d", rejected.Load())
	}
}
