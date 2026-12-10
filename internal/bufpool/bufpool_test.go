package bufpool

import (
	"context"
	"errors"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"gokv/internal/model"
)

// 题面验收常量。
const (
	maxWaitUs   = 9000 // 读路径 p99 上限 9ms，见 waitbudget_test.go
	minReuse    = 0.80 // 复用率下限
	memBudget   = int64(400) << 20
	blockBytes  = 64 << 10
	concurrency = 200
)

func newPool(t *testing.T, c Config) *Pool {
	t.Helper()
	p, err := New(c)
	if err != nil {
		t.Fatalf("建池失败：%v", err)
	}
	t.Cleanup(p.Close)
	return p
}

func TestBadOption(t *testing.T) {
	cases := []Config{
		{BlockSize: 0, MaxBytes: 1 << 20},
		{BlockSize: 300, MaxBytes: 1 << 20},     // 非 2 的幂
		{BlockSize: 1 << 10, MaxBytes: 0},       // 预算为 0
		{BlockSize: 4096, MaxBytes: 1024},       // 预算装不下一块
		{BlockSize: 1 << 30, MaxBytes: 1 << 30}, // 超过单块上限
		{BlockSize: 4096, MaxBytes: 1 << 20, RetainFree: 1024},
	}
	for _, c := range cases {
		if _, err := New(c); err != model.ErrBadOption {
			t.Fatalf("参数 %+v 应报 ErrBadOption，得 %v", c, err)
		}
	}
}

// TestReuseAndMemoryBound 顺序反复取还时复用率接近 1，常驻不超预算。
func TestReuseAndMemoryBound(t *testing.T) {
	p := newPool(t, Config{BlockSize: 4096, MaxBytes: 1 << 20})
	ctx := context.Background()
	for i := 0; i < 10000; i++ {
		b, err := p.Get(ctx)
		if err != nil {
			t.Fatalf("第 %d 次取块失败：%v", i, err)
		}
		_ = p.Put(b)
	}
	st := p.Stats()
	if st.Gets != 10000 {
		t.Fatalf("取用计数不对：%d", st.Gets)
	}
	if st.ReuseRate < 0.99 {
		t.Fatalf("顺序复用率应接近 1，得 %.3f（hits=%d allocs=%d）",
			st.ReuseRate, st.Hits, st.Allocs)
	}
	if st.Resident > st.MaxBytes {
		t.Fatalf("常驻 %d 超预算 %d", st.Resident, st.MaxBytes)
	}
}

// TestForeignAndDoublePut 归还不属于本池/重复归还的块必须被拒绝，
// 不得污染复用计数，也不得把外来内存收进空闲栈。
func TestForeignAndDoublePut(t *testing.T) {
	p := newPool(t, Config{BlockSize: 1024, MaxBytes: 8 << 10})
	ctx := context.Background()

	foreign := make([]byte, 1024)
	if err := p.Put(foreign); !errors.Is(err, ErrForeign) {
		t.Fatalf("外来块应被拒绝，得 %v", err)
	}
	small := make([]byte, 1023)
	if err := p.Put(small); !errors.Is(err, ErrForeign) {
		t.Fatalf("大小不符应被拒绝，得 %v", err)
	}

	b, err := p.Get(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := p.Put(b); err != nil {
		t.Fatalf("首次归还应成功：%v", err)
	}
	if err := p.Put(b); !errors.Is(err, ErrForeign) {
		t.Fatalf("重复归还应被拒绝，得 %v", err)
	}
	if got := p.Stats().PutsBad; got != 3 {
		t.Fatalf("应记 3 次坏归还，得 %d", got)
	}
}

// TestCapacityNeverFailsOrphan 预算耗尽时 Get 等待而不是失败：
// 取满后不归还，新 Get 在超时后才返回 ErrTimeout，取消等待后块回池。
func TestCapacityNeverFailsOrphan(t *testing.T) {
	p := newPool(t, Config{BlockSize: 1024, MaxBytes: 4 << 10}) // 4 块
	var held [][]byte
	for i := 0; i < 4; i++ {
		b, err := p.Get(context.Background())
		if err != nil {
			t.Fatalf("预算内第 %d 块不应失败：%v", i, err)
		}
		held = append(held, b)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if _, err := p.Get(ctx); !errors.Is(err, ErrTimeout) {
		t.Fatalf("预算耗尽应等待到超时，得 %v", err)
	}
	// 归还一块后，等待者能拿到；此时用短超时验证不会失败
	stop := make(chan struct{})
	var gotErr error
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		b, err := p.Get(context.Background())
		if err != nil {
			gotErr = err
			return
		}
		if err := p.Put(b); err != nil {
			gotErr = err
		}
		close(stop)
	}()
	time.Sleep(5 * time.Millisecond)
	if err := p.Put(held[0]); err != nil {
		t.Fatal(err)
	}
	select {
	case <-stop:
	case <-time.After(time.Second):
		t.Fatal("归还应唤醒等待者")
	}
	wg.Wait()
	if gotErr != nil {
		t.Fatalf("等待者拿到块后应成功：%v", gotErr)
	}
	st := p.Stats()
	if st.Timeouts != 1 {
		t.Fatalf("应记 1 次超时，得 %d", st.Timeouts)
	}
	if st.InUse != 3 {
		t.Fatalf("取消等待不应泄漏块：在用 %d", st.InUse)
	}
	if st.Resident > st.MaxBytes {
		t.Fatalf("常驻 %d 超预算 %d", st.Resident, st.MaxBytes)
	}
}

// TestConcurrent200ZeroFailures 复现题面的 200 并发场景：
// 400MB 预算、64KiB 块，每轮写入后读回校验。要求申请失败 0、
// 复用率 ≥ 0.8、常驻 ≤ 400MB、p99 取块等待 ≤ 9ms。
func TestConcurrent200ZeroFailures(t *testing.T) {
	p := newPool(t, Config{BlockSize: blockBytes, MaxBytes: memBudget})
	const rounds = 400
	ctx := context.Background()

	var fails int64
	var mismatches int64
	var wg sync.WaitGroup
	lat := make([]time.Duration, concurrency*rounds)
	var idx int64

	wg.Add(concurrency)
	for g := 0; g < concurrency; g++ {
		go func(g int) {
			defer wg.Done()
			payload := make([]byte, 4096)
			for r := 0; r < rounds; r++ {
				start := time.Now()
				b, err := p.Get(ctx)
				d := time.Since(start)
				slot := int(atomic.AddInt64(&idx, 1)) - 1
				lat[slot] = d
				if err != nil {
					atomic.AddInt64(&fails, 1)
					continue
				}
				// 每块写入可校验的模式，读回必须一致
				for i := range payload {
					payload[i] = byte(g*31 + r*7 + i)
				}
				copy(b, payload)
				back := b[:len(payload)]
				for i := range payload {
					if back[i] != payload[i] {
						atomic.AddInt64(&mismatches, 1)
						break
					}
				}
				if err := p.Put(b); err != nil {
					atomic.AddInt64(&fails, 1)
				}
			}
		}(g)
	}
	wg.Wait()

	st := p.Stats()
	if fails != 0 {
		t.Fatalf("申请/归还失败 %d 次，题面要求 0", fails)
	}
	if mismatches != 0 {
		t.Fatalf("写入与读回不一致 %d 次", mismatches)
	}
	if st.ReuseRate < minReuse {
		t.Fatalf("复用率 %.3f 低于 %.2f（hits=%d allocs=%d）",
			st.ReuseRate, minReuse, st.Hits, st.Allocs)
	}
	if st.Resident > memBudget {
		t.Fatalf("常驻 %d 超过 400MB 预算", st.Resident)
	}
	if st.InUse != 0 {
		t.Fatalf("全部归还后在用应为 0：%d", st.InUse)
	}
	if st.Free != st.Allocs-st.Discards {
		t.Fatalf("全部归还后空闲应等于未淘汰的分配数：free=%d allocs=%d discards=%d",
			st.Free, st.Allocs, st.Discards)
	}
	p99 := percentile(lat, 99)
	if p99 > waitBudgetUs {
		t.Fatalf("取块等待 p99 %dus 超过 %dus", p99, waitBudgetUs)
	}
	t.Logf("失败=0 复用率=%.4f 常驻=%.1fMiB 分配=%d 淘汰=%d p99=%dus",
		st.ReuseRate, float64(st.Resident)/(1<<20), st.Allocs, st.Discards, p99)
}

// TestCapacityBoundarySustained 在字节预算低于并发量、恰好卡在容量上限的
// 边界上持续压测：200 个 goroutine 面对 64 块、总预算 4MiB，每轮都写读校验。
// 预算不足的 Get 必须进入等待，而不是失败；要求全程 0 失败、
// 复用率 ≥ 0.8、常驻不超预算、等待 p99 ≤ 9ms。
func TestCapacityBoundarySustained(t *testing.T) {
	const blocks = concurrency / 4 // 64 块 < 200 并发，必然反复耗尽预算
	p := newPool(t, Config{
		BlockSize: blockBytes,
		MaxBytes:  int64(blocks) * blockBytes,
		Waiters:   concurrency,
	})
	const rounds = 200
	ctx := context.Background()

	var fails int64
	var mismatches int64
	var wg sync.WaitGroup
	lat := make([]time.Duration, concurrency*rounds)
	var idx int64

	wg.Add(concurrency)
	for g := 0; g < concurrency; g++ {
		go func(g int) {
			defer wg.Done()
			for r := 0; r < rounds; r++ {
				start := time.Now()
				b, err := p.Get(ctx)
				slot := int(atomic.AddInt64(&idx, 1)) - 1
				lat[slot] = time.Since(start)
				if err != nil {
					atomic.AddInt64(&fails, 1)
					continue
				}
				// 首尾各写一个特征字节，读回校验
				b[0] = byte(g)
				b[len(b)-1] = byte(r)
				if b[0] != byte(g) || b[len(b)-1] != byte(r) {
					atomic.AddInt64(&mismatches, 1)
				}
				if err := p.Put(b); err != nil {
					atomic.AddInt64(&fails, 1)
				}
			}
		}(g)
	}
	wg.Wait()

	st := p.Stats()
	if fails != 0 {
		t.Fatalf("容量边界上申请失败 %d 次，题面要求 0", fails)
	}
	if mismatches != 0 {
		t.Fatalf("容量边界上写入与读回不一致 %d 次", mismatches)
	}
	if st.Waits == 0 {
		t.Fatal("预算低于并发量却从未进入等待路径，压测没有打到容量边界")
	}
	if st.ReuseRate < minReuse {
		t.Fatalf("容量边界复用率 %.3f 低于 %.2f（hits=%d allocs=%d waits=%d）",
			st.ReuseRate, minReuse, st.Hits, st.Allocs, st.Waits)
	}
	if st.Resident > st.MaxBytes {
		t.Fatalf("常驻 %d 超预算 %d", st.Resident, st.MaxBytes)
	}
	if p99 := percentile(lat, 99); p99 > waitBudgetUs {
		t.Fatalf("边界等待 p99 %dus 超过 %dus", p99, waitBudgetUs)
	}
	t.Logf("边界：失败=0 复用率=%.4f 等待=%d 分配=%d 常驻=%d 预算=%d",
		st.ReuseRate, st.Waits, st.Allocs, st.Resident, st.MaxBytes)
}

// TestMemoryFallsBackAfterIdle 空闲期按 RetainFree 主动缩容，常驻回落；
// 压测中峰值仍不超预算。对应“2.1GB 不回落”的修复点。
func TestMemoryFallsBackAfterIdle(t *testing.T) {
	const bs = 4096
	p := newPool(t, Config{BlockSize: bs, MaxBytes: int64(64) * bs, RetainFree: int64(8) * bs})
	ctx := context.Background()

	var wg sync.WaitGroup
	for g := 0; g < 64; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			b, err := p.Get(ctx)
			if err != nil {
				t.Error(err)
				return
			}
			_ = p.Put(b)
		}()
	}
	wg.Wait()

	st := p.Stats()
	if st.Resident > st.MaxBytes {
		t.Fatalf("峰值常驻 %d 超预算 %d", st.Resident, st.MaxBytes)
	}
	// RetainFree=8 块：空闲期最多保留 8 块（32KiB），远低于 256KiB 峰值。
	// 池只在需要时分配，所以稳定态是 1..8 块；关键是回落到保留上限以内、
	// 而不是把 64 块的峰值（或骨架 2.1GB 式的只涨不落）一直挂着。
	if st.Resident > int64(8)*bs {
		t.Fatalf("空闲后常驻应回落到 ≤8 块=%d，得 %d", 8*bs, st.Resident)
	}
	if st.Free != st.InUse+st.Free || st.InUse != 0 {
		t.Fatalf("空闲后不应有在用块：在用=%d 空闲=%d", st.InUse, st.Free)
	}
}

// TestLeaseWriteReadConsistent 租约写读在并发与容量边界下一致；
// 重复释放与越界读写都返回 ErrBadLease。
func TestLeaseWriteReadConsistent(t *testing.T) {
	const blocks = 16
	p := newPool(t, Config{BlockSize: 4096, MaxBytes: int64(blocks) * 4096, Waiters: concurrency})
	ctx := context.Background()

	var wg sync.WaitGroup
	var bad int64
	for g := 0; g < concurrency; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			payload := make([]byte, 512)
			for r := 0; r < 50; r++ {
				ls, err := p.Acquire(ctx)
				if err != nil {
					atomic.AddInt64(&bad, 1)
					return
				}
				for i := range payload {
					payload[i] = byte(g*13 + r*5 + i)
				}
				if _, err := ls.Store(payload); err != nil {
					atomic.AddInt64(&bad, 1)
				}
				got, err := ls.LoadAll()
				if err != nil {
					atomic.AddInt64(&bad, 1)
				}
				for i := range payload {
					if got[i] != payload[i] {
						atomic.AddInt64(&bad, 1)
						break
					}
				}
				if _, err := ls.Load(513); !errors.Is(err, ErrBadLease) {
					atomic.AddInt64(&bad, 1)
				}
				if err := ls.Release(); err != nil {
					atomic.AddInt64(&bad, 1)
				}
				if err := ls.Release(); !errors.Is(err, ErrBadLease) {
					atomic.AddInt64(&bad, 1)
				}
			}
		}(g)
	}
	wg.Wait()
	if bad != 0 {
		t.Fatalf("租约路径出现 %d 次错误", bad)
	}
	st := p.Stats()
	if st.Resident > st.MaxBytes || st.InUse != 0 {
		t.Fatalf("租约后状态异常：在用=%d 常驻=%d 预算=%d", st.InUse, st.Resident, st.MaxBytes)
	}
}

// TestCloseUnblocksWaiters 关闭时所有等待者立即返回 ErrClosed。
func TestCloseUnblocksWaiters(t *testing.T) {
	p := newPool(t, Config{BlockSize: 1024, MaxBytes: 1024})
	if _, err := p.Get(context.Background()); err != nil {
		t.Fatal(err)
	}
	const n = 16
	errs := make(chan error, n)
	for i := 0; i < n; i++ {
		go func() {
			_, err := p.Get(context.Background())
			errs <- err
		}()
	}
	time.Sleep(10 * time.Millisecond)
	p.Close()
	for i := 0; i < n; i++ {
		if err := <-errs; !errors.Is(err, ErrClosed) {
			t.Fatalf("关闭后等待者应得 ErrClosed，得 %v", err)
		}
	}
	if _, err := p.Get(context.Background()); !errors.Is(err, ErrClosed) {
		t.Fatalf("关闭后 Get 应得 ErrClosed，得 %v", err)
	}
}

// TestWaitQueueBound 等待队列有界：队列满时新 Get 立即返回 ErrFull，
// 而不是无限排队吃内存。
func TestWaitQueueBound(t *testing.T) {
	p := newPool(t, Config{BlockSize: 1024, MaxBytes: 1024, Waiters: 2})
	if _, err := p.Get(context.Background()); err != nil {
		t.Fatal(err)
	}
	// 占满 2 个等待槽
	for i := 0; i < 2; i++ {
		go func() { _, _ = p.Get(context.Background()) }()
	}
	time.Sleep(10 * time.Millisecond)
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if _, err := p.Get(ctx); !errors.Is(err, model.ErrFull) {
		t.Fatalf("队列满时应立即 ErrFull，得 %v", err)
	}
	p.Close()
}

func percentile(lat []time.Duration, p float64) int {
	if len(lat) == 0 {
		return 0
	}
	// 只取被调用方填过的槽（并发写入时 idx 与槽一一对应）
	tmp := make([]int, 0, len(lat))
	for _, d := range lat {
		if d > 0 {
			tmp = append(tmp, int(d.Microseconds()))
		}
	}
	if len(tmp) == 0 {
		return 0
	}
	sort.Ints(tmp)
	idx := int(float64(len(tmp)-1) * p / 100)
	return tmp[idx]
}
