package bloom

import (
	"errors"
	"fmt"
	"sync"
	"testing"
)

// measureFPR 用一批确定不存在的键实测假阳性比例。
func measureFPR(f *Filter, prefix string, n int) (hits int, rate float64) {
	for i := 0; i < n; i++ {
		if f.MayContain(fmt.Sprintf("%s%09d", prefix, i)) {
			hits++
		}
	}
	return hits, float64(hits) / float64(n)
}

func TestNewForFPRMeetsOnePercent(t *testing.T) {
	const n = 120000
	f, err := NewForFPR(n, 0.005) // 设计目标 0.5%，给 1% 硬门槛留余量
	if err != nil {
		t.Fatalf("构造失败：%v", err)
	}
	if got := f.Bytes(); int64(got) > DefaultMaxBytes {
		t.Fatalf("内存 %d 字节超过 64MiB", got)
	}
	if want := f.fprAt(n); want > 0.005 {
		t.Fatalf("理论 FPR %.5f 超过设计目标 0.005（m=%d k=%d）", want, f.Bits(), f.K())
	}
	for i := 0; i < n; i++ {
		f.Add(fmt.Sprintf("user:%08d", i))
	}
	if f.Count() != n {
		t.Fatalf("Count=%d want %d", f.Count(), n)
	}
	// 已加入的键一个都不能漏。
	for i := 0; i < n; i++ {
		if !f.MayContain(fmt.Sprintf("user:%08d", i)) {
			t.Fatalf("已插入键被漏判：user:%08d", i)
		}
	}
	hits, rate := measureFPR(f, "ghost:", 300000)
	t.Logf("n=%d p_design=0.005 m=%d bits (%d bytes) k=%d 理论FPR=%.5f 实测FPR=%.5f (hits=%d/300000)",
		n, f.Bits(), f.Bytes(), f.K(), f.fprAt(n), rate, hits)
	if rate > 0.01 {
		t.Fatalf("实测误判率 %.4f 超过 1%% 门槛（hits=%d）", rate, hits)
	}
}

func TestBudgetEnforcedAt64MiB(t *testing.T) {
	// 5000 万键、1% 目标的最优位图约 57MiB（加裕量后约 58MiB），必须放得进 64MiB。
	f, err := NewForFPR(50_000_000, 0.01)
	if err != nil {
		t.Fatalf("50M/1%% 应在预算内：%v", err)
	}
	t.Logf("50M/1%%: m=%d bits, bytes=%d (%.2f MiB), k=%d, fpr=%.5f",
		f.Bits(), f.Bytes(), float64(f.Bytes())/1048576, f.K(), f.fprAt(50_000_000))
	if f.Bytes() > 64<<20 {
		t.Fatalf("50M 配置内存 %d 超过预算", f.Bytes())
	}
	if f.fprAt(50_000_000) > 0.0101 {
		t.Fatalf("50M 配置理论 FPR %.5f 超过 1%%", f.fprAt(50_000_000))
	}
	// 1 亿键、1% 约需 120MiB，必须明确报错而不是超预算分配。
	if _, err := NewForFPR(100_000_000, 0.01); !errors.Is(err, ErrBudgetExceeded) {
		t.Fatalf("超预算应返回 ErrBudgetExceeded，得到 %v", err)
	}
	// 自定义预算同样生效。
	if _, err := NewForFPR(100000, 0.01, WithMaxBytes(1024)); !errors.Is(err, ErrBudgetExceeded) {
		t.Fatalf("1KiB 预算应拒绝，得到 %v", err)
	}
	// 参数校验。
	if _, err := NewForFPR(0, 0.01); !errors.Is(err, ErrInvalidParams) {
		t.Fatalf("capacity=0 应返回 ErrInvalidParams，得到 %v", err)
	}
	if _, err := NewForFPR(100, 0); !errors.Is(err, ErrInvalidParams) {
		t.Fatalf("p=0 应返回 ErrInvalidParams，得到 %v", err)
	}
}

func TestConcurrentAddNoLostBits(t *testing.T) {
	f, err := NewForFPR(200000, 0.01)
	if err != nil {
		t.Fatalf("构造失败：%v", err)
	}
	const goroutines = 16
	const per = 2000
	var wg sync.WaitGroup
	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < per; i++ {
				f.Add(fmt.Sprintf("conc:%d:%06d", g, i))
			}
		}(g)
	}
	wg.Wait()
	if f.Count() != goroutines*per {
		t.Fatalf("Count=%d", f.Count())
	}
	// 并发写结束后逐键核对：原子 Or 不允许丢位。
	for g := 0; g < goroutines; g++ {
		for i := 0; i < per; i++ {
			k := fmt.Sprintf("conc:%d:%06d", g, i)
			if !f.MayContain(k) {
				t.Fatalf("并发写入的键丢失：%s", k)
			}
		}
	}
	// 读与写同时进行：既有键不允许漏判，也不允许 panic/race。
	var rw sync.WaitGroup
	stop := make(chan struct{})
	for r := 0; r < 8; r++ {
		rw.Add(1)
		go func(r int) {
			defer rw.Done()
			for i := 0; ; i++ {
				select {
				case <-stop:
					return
				default:
				}
				_ = f.MayContain(fmt.Sprintf("conc:%d:%06d", r%goroutines, i%per))
				if i%1000 == 0 {
					f.Add(fmt.Sprintf("conc:extra:%d:%d", r, i))
				}
			}
		}(r)
	}
	for i := 0; i < 200000; i++ {
		_ = f.MayContain(fmt.Sprintf("conc:%d:%06d", i%goroutines, i%per))
	}
	close(stop)
	rw.Wait()
}

func TestNewLegacyContract(t *testing.T) {
	f := New(1000, 4)
	if f.K() != 4 || f.Count() != 0 {
		t.Fatalf("New(1000,4) 初始状态异常 k=%d n=%d", f.K(), f.Count())
	}
	f.Add("a")
	if f.Count() != 1 || !f.MayContain("a") {
		t.Fatal("旧 API 行为被破坏")
	}
	// 非法参数回退为 1/1，不应 panic 且仍可用。
	g := New(0, 0)
	g.Add("x")
	if !g.MayContain("x") {
		t.Fatal("回退过滤器漏判")
	}
	s := NewSized(100, 3)
	if s.Bits() != 128 { // 向上取整到 64 的倍数
		t.Fatalf("NewSized bits=%d want 128", s.Bits())
	}
}
