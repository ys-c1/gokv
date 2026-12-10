package groupcommit

import (
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestPlan(t *testing.T) {
	reqs := []Request{{ID: 1, Bytes: 4}, {ID: 2, Bytes: 6}, {ID: 3, Bytes: 8}}
	counts, bytesOut, err := Plan(reqs, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(counts) != 2 || counts[0] != 2 || bytesOut[0] != 10 || bytesOut[1] != 8 {
		t.Fatalf("分组不对：%v %v", counts, bytesOut)
	}
	if _, _, err := Plan(reqs, 0); err == nil {
		t.Fatal("零上限应报错")
	}
	if _, _, err := Plan([]Request{{Bytes: -1}}, 10); err == nil {
		t.Fatal("负字节应报错")
	}
}

func p99(lat []time.Duration) time.Duration {
	sort.Slice(lat, func(i, j int) bool { return lat[i] < lat[j] })
	return lat[len(lat)*99/100]
}

// 吞吐与尾延迟：p99 不超过 5ms，每秒提交不低于 3000 次。
func TestCommitterThroughputAndLatency(t *testing.T) {
	var mu sync.Mutex
	flush := func(batch [][]byte) error {
		mu.Lock()
		mu.Unlock()
		time.Sleep(300 * time.Microsecond) // 模拟 fsync
		return nil
	}
	c, err := NewCommitter(1<<20, 2*time.Millisecond, flush)
	if err != nil {
		t.Fatal(err)
	}
	const workers = 64
	const perWorker = 500
	lat := make([][]time.Duration, workers)
	var wg sync.WaitGroup
	start := time.Now()
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			payload := make([]byte, 200)
			for i := 0; i < perWorker; i++ {
				t0 := time.Now()
				if _, err := c.Submit(payload); err != nil {
					t.Error(err)
					return
				}
				lat[w] = append(lat[w], time.Since(t0))
			}
		}(w)
	}
	wg.Wait()
	el := time.Since(start)
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	total := workers * perWorker
	cps := float64(total) / el.Seconds()
	if cps < 3000 {
		t.Fatalf("吞吐不达标：%.0f 次/秒 < 3000", cps)
	}
	var all []time.Duration
	for _, l := range lat {
		all = append(all, l...)
	}
	t.Logf("吞吐 %.0f 次/秒，p99 %v", cps, p99(all))
	if p := p99(all); p > 5*time.Millisecond {
		t.Fatalf("p99 不达标：%v > 5ms", p)
	}
	m := c.Metrics()
	if m.Commits != int64(total) {
		t.Fatalf("提交数不对：%d != %d", m.Commits, total)
	}
	if m.PendBytes != 0 {
		t.Fatalf("结束后在途字节应清零：%d", m.PendBytes)
	}
}

// 组大小波动：稳态下 (max-min)/mean 不超过 20%。
func TestGroupSizeFluctuation(t *testing.T) {
	var mu sync.Mutex
	var sizes []int
	var rec int32 // 1 时记录组大小，避开预热与收尾残组
	flush := func(batch [][]byte) error {
		n := 0
		for _, p := range batch {
			n += len(p)
		}
		if atomic.LoadInt32(&rec) == 1 {
			mu.Lock()
			sizes = append(sizes, n)
			mu.Unlock()
		}
		return nil
	}
	c, err := NewCommitter(1<<20, 2*time.Millisecond, flush)
	if err != nil {
		t.Fatal(err)
	}
	// 恒定速率负载：32 路并发，每路 100B / 200µs，合计 16MB/s。
	stop := make(chan struct{})
	var wg sync.WaitGroup
	for w := 0; w < 32; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			tk := time.NewTicker(200 * time.Microsecond)
			defer tk.Stop()
			payload := make([]byte, 100)
			for {
				select {
				case <-stop:
					return
				case <-tk.C:
					if _, err := c.Submit(payload); err != nil {
						return
					}
				}
			}
		}()
	}
	time.Sleep(200 * time.Millisecond) // 预热，越过 EWMA 收敛
	atomic.StoreInt32(&rec, 1)
	time.Sleep(300 * time.Millisecond)
	atomic.StoreInt32(&rec, 0)
	close(stop)
	wg.Wait()
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(sizes) < 20 {
		t.Fatalf("组数太少：%d", len(sizes))
	}
	steady := sizes
	lo, hi, sum := steady[0], steady[0], 0
	for _, s := range steady {
		if s < lo {
			lo = s
		}
		if s > hi {
			hi = s
		}
		sum += s
	}
	mean := float64(sum) / float64(len(steady))
	t.Logf("稳态组大小 min=%d max=%d mean=%.0f 波动 %.1f%%",
		lo, hi, mean, float64(hi-lo)/mean*100)
	if fluc := float64(hi-lo) / mean; fluc > 0.20 {
		t.Fatalf("组大小波动 %.1f%% 超过 20%%（min=%d max=%d mean=%.0f）",
			fluc*100, lo, hi, mean)
	}
}

// 一致读：任何时刻 Visible 以下序号都已落盘，且是连续前缀。
// 序号按组连续分配、按组顺序落盘，因此水位永远不超过已落盘计数。
func TestConsistentReads(t *testing.T) {
	const total = 20000
	var applied int64
	flush := func(batch [][]byte) error {
		time.Sleep(50 * time.Microsecond) // 放大落盘窗口，给读者观察机会
		atomic.AddInt64(&applied, int64(len(batch)))
		return nil
	}
	c, err := NewCommitter(1<<20, time.Millisecond, flush)
	if err != nil {
		t.Fatal(err)
	}
	stop := make(chan struct{})
	var rwg sync.WaitGroup
	for r := 0; r < 4; r++ {
		rwg.Add(1)
		go func() {
			defer rwg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				if v := c.Visible(); v > uint64(atomic.LoadInt64(&applied)) {
					t.Errorf("读到不一致：水位 %d 超过已落盘 %d", v, applied)
					return
				}
			}
		}()
	}
	var wg sync.WaitGroup
	for w := 0; w < 8; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < total/8; i++ {
				if _, err := c.Submit(make([]byte, 64)); err != nil {
					t.Error(err)
					return
				}
			}
		}()
	}
	wg.Wait()
	close(stop)
	rwg.Wait()
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	if v := c.Visible(); v != total {
		t.Fatalf("结束后水位应为 %d，实际 %d", total, v)
	}
	if got := atomic.LoadInt64(&applied); got != total {
		t.Fatalf("落盘数应为 %d，实际 %d", total, got)
	}
}

// 上限边界长期运行：恰好上限、超上限独占组、小记录混合，
// 后段窗口 p99 相对前段不退化。
func TestBoundaryLongRun(t *testing.T) {
	const maxB = 64 << 10
	flush := func(batch [][]byte) error {
		time.Sleep(100 * time.Microsecond)
		return nil
	}
	c, err := NewCommitter(maxB, time.Millisecond, flush)
	if err != nil {
		t.Fatal(err)
	}
	sizes := []int{maxB, maxB + 1, 100, maxB - 1, 4096}
	const rounds = 400
	lats := make([]time.Duration, 0, rounds*len(sizes))
	for r := 0; r < rounds; r++ {
		for _, s := range sizes {
			t0 := time.Now()
			if _, err := c.Submit(make([]byte, s)); err != nil {
				t.Fatal(err)
			}
			lats = append(lats, time.Since(t0))
		}
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	half := len(lats) / 2
	early, late := p99(lats[:half]), p99(lats[half:])
	if late > early*3/2 && late > 5*time.Millisecond {
		t.Fatalf("长期运行退化：前段 p99=%v 后段 p99=%v", early, late)
	}
	if m := c.Metrics(); m.PendBytes != 0 {
		t.Fatalf("在途字节应清零：%d", m.PendBytes)
	}
}

// 关闭语义：关闭后提交报错，关闭前已接受的提交全部落盘。
func TestCloseSemantics(t *testing.T) {
	var n int64
	flush := func(batch [][]byte) error {
		atomic.AddInt64(&n, int64(len(batch)))
		return nil
	}
	c, err := NewCommitter(1<<20, time.Millisecond, flush)
	if err != nil {
		t.Fatal(err)
	}
	const k = 100
	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := 0; i < k; i++ {
			c.Submit(make([]byte, 10))
		}
	}()
	<-done
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	if got := atomic.LoadInt64(&n); got != k {
		t.Fatalf("关闭前提交应全部落盘：%d != %d", got, k)
	}
	if _, err := c.Submit(make([]byte, 10)); err != ErrClosed {
		t.Fatalf("关闭后提交应报 ErrClosed，实际 %v", err)
	}
	if err := c.Close(); err != ErrClosed {
		t.Fatalf("重复关闭应报 ErrClosed，实际 %v", err)
	}
	if _, err := NewCommitter(0, time.Millisecond, flush); err == nil {
		t.Fatal("零上限应报错")
	}
	if _, err := NewCommitter(1<<20, 0, flush); err == nil {
		t.Fatal("零预算应报错")
	}
	if _, err := NewCommitter(1<<20, time.Millisecond, nil); err == nil {
		t.Fatal("空刷盘函数应报错")
	}
	c2, err := NewCommitter(1<<20, time.Millisecond, flush)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c2.Submit(nil); err == nil {
		t.Fatal("空载荷应报错")
	}
	c2.Close()
}

func BenchmarkCommitter(b *testing.B) {
	flush := func(batch [][]byte) error { return nil }
	c, err := NewCommitter(1<<20, time.Millisecond, flush)
	if err != nil {
		b.Fatal(err)
	}
	payload := make([]byte, 200)
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			c.Submit(payload)
		}
	})
	b.StopTimer()
	c.Close()
}
