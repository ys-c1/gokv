package unlink

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"gokv/internal/model"
)

// 场景复现：打开 3 个句柄后删除，文件不立刻消失，最后句柄关闭即回收。
func TestUnlinkWaitsForLastHandle(t *testing.T) {
	s := New(WithGrace(time.Second))
	defer s.Close()
	if err := s.Create("a.log", make([]byte, 1024)); err != nil {
		t.Fatal(err)
	}
	var hs [3]*Handle
	for i := range hs {
		h, err := s.Open("a.log")
		if err != nil {
			t.Fatal(err)
		}
		hs[i] = h
	}
	if err := s.Unlink("a.log"); err != nil {
		t.Fatal(err)
	}
	// 目录项已摘除，不能再打开
	if _, err := s.Open("a.log"); err != model.ErrNotFound {
		t.Fatalf("删除后应打不开：%v", err)
	}
	// 残留 1 个，空间未回收
	if p := s.Pending(); p != 1 {
		t.Fatalf("应有 1 个残留：%d", p)
	}
	if b := s.PendingBytes(); b != 1024 {
		t.Fatalf("残留应占 1024 字节：%d", b)
	}
	if s.Reclaimed("a.log") != 0 {
		t.Fatal("句柄未关完不应回收")
	}
	// 已打开句柄读到的内容一致
	for i, h := range hs {
		if got := h.Read(); len(got) != 1024 {
			t.Fatalf("句柄 %d 读取不一致：%d 字节", i, len(got))
		}
	}
	// 关两个仍不回收
	hs[0].Close()
	hs[1].Close()
	if s.Pending() != 1 || s.Reclaimed("a.log") != 0 {
		t.Fatal("仍有句柄时不能回收")
	}
	// 最后一个关闭：立即回收，残留归零
	hs[2].Close()
	if s.Pending() != 0 {
		t.Fatalf("残留计数应为 0：%d", s.Pending())
	}
	if s.Reclaimed("a.log") != 1024 {
		t.Fatalf("应回收 1024 字节：%d", s.Reclaimed("a.log"))
	}
	if s.Refs() != 0 {
		t.Fatalf("总引用应为 0：%d", s.Refs())
	}
}

// 无句柄时删除必须立刻回收。
func TestUnlinkNoHandlesImmediate(t *testing.T) {
	s := New()
	defer s.Close()
	_ = s.Create("x", []byte("hello"))
	if err := s.Unlink("x"); err != nil {
		t.Fatal(err)
	}
	if s.Pending() != 0 || s.Live() != 0 || s.Reclaimed("x") != 5 {
		t.Fatalf("无句柄应立即回收：pending=%d live=%d reaped=%d", s.Pending(), s.Live(), s.Reclaimed("x"))
	}
	// 幂等：再删一次不报错
	if err := s.Unlink("x"); err != nil {
		t.Fatal(err)
	}
}

// 句柄重复关闭只生效一次，不能把引用数减穿。
func TestHandleDoubleClose(t *testing.T) {
	s := New()
	defer s.Close()
	_ = s.Create("f", make([]byte, 10))
	h1, _ := s.Open("f")
	h2, _ := s.Open("f")
	h1.Close()
	h1.Close()
	if s.Refs() != 1 {
		t.Fatalf("重复关闭后引用应为 1：%d", s.Refs())
	}
	_ = s.Unlink("f")
	h2.Close()
	if s.Pending() != 0 || s.Reclaimed("f") != 10 {
		t.Fatalf("应正常回收：pending=%d reaped=%d", s.Pending(), s.Reclaimed("f"))
	}
}

// 兜底回收：用假时钟确定性验证 5 秒上限。
func TestReaperGraceBound(t *testing.T) {
	grace := 5 * time.Second

	t.Run("refs归零清扫器提前收", func(t *testing.T) {
		clock := &fakeClock{t: time.Unix(0, 0)}
		s := New(WithClock(clock.now), WithGrace(grace), WithSweep(time.Second))
		defer s.Close()

		_ = s.Create("big", make([]byte, 40<<10)) // 模拟每月残留 40GB 的单文件
		h, _ := s.Open("big")
		_ = s.Unlink("big")
		if s.Pending() != 1 {
			t.Fatal("删除后应进入待回收")
		}
		s.mu.Lock()
		h.n.refs = 0 // 构造未走立即回收路径的情形
		s.mu.Unlock()
		clock.advance(4 * time.Second)
		s.sweepOnce(clock.now())
		if s.Pending() != 0 || s.Reclaimed("big") != 40<<10 {
			t.Fatalf("refs=0 应被清扫器提前收：pending=%d reaped=%d", s.Pending(), s.Reclaimed("big"))
		}
		h.Close()
	})

	t.Run("grace到期强制回收", func(t *testing.T) {
		clock := &fakeClock{t: time.Unix(0, 0)}
		s := New(WithClock(clock.now), WithGrace(grace), WithSweep(time.Second))
		defer s.Close()

		// 句柄一直不关，纯靠 grace 到期强制回收。
		_ = s.Create("big2", make([]byte, 100))
		h2, _ := s.Open("big2")
		_ = s.Unlink("big2")
		clock.advance(4999 * time.Millisecond) // 未到期
		s.sweepOnce(clock.now())
		if s.Pending() != 1 {
			t.Fatal("grace 未到不应强制回收")
		}
		clock.advance(2 * time.Millisecond) // 越过 5s
		s.sweepOnce(clock.now())
		if s.Pending() != 0 {
			t.Fatalf("超过 grace 必须兜底回收，残留：%d", s.Pending())
		}
		if s.Reclaimed("big2") != 100 {
			t.Fatalf("big2 应回收 100：%d", s.Reclaimed("big2"))
		}
		// 过期句柄读取返回空，关闭不再计数泄漏
		if got := h2.Read(); got != nil {
			t.Fatalf("回收后句柄读取应为空：%v", got)
		}
		h2.Close()
		if s.Refs() != 0 {
			t.Fatalf("最终引用应为 0：%d", s.Refs())
		}
	})
}

// 端到端时限：最后句柄关闭后 5 秒内回收（真实时钟，留足 CI 余量）。
func TestReclaimWithinFiveSeconds(t *testing.T) {
	s := New(WithGrace(5 * time.Second))
	defer s.Close()
	_ = s.Create("e2e", make([]byte, 2048))
	h, _ := s.Open("e2e")
	_ = s.Unlink("e2e")
	start := time.Now()
	h.Close()
	if !s.WaitReclaimed("e2e", 5*time.Second) {
		t.Fatal("5 秒内未回收")
	}
	if elapsed := time.Since(start); elapsed > 5*time.Second {
		t.Fatalf("回收耗时超限：%v", elapsed)
	}
	if s.Pending() != 0 {
		t.Fatalf("残留应为 0：%d", s.Pending())
	}
}

// 真实时钟：句柄一直不关，后台清扫器必须在 grace 到期后自动兜底。
func TestBackgroundReaperRealClock(t *testing.T) {
	grace := 80 * time.Millisecond
	s := New(WithGrace(grace), WithSweep(20*time.Millisecond))
	defer s.Close()
	_ = s.Create("z", make([]byte, 7))
	h, _ := s.Open("z")
	_ = s.Unlink("z")
	// 不关闭句柄，等待清扫器按 grace 强制回收
	deadline := time.Now().Add(grace + 300*time.Millisecond)
	for time.Now().Before(deadline) {
		if s.Pending() == 0 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if s.Pending() != 0 || s.Reclaimed("z") != 7 {
		t.Fatalf("后台清扫器未在 grace 内兜底：pending=%d reaped=%d", s.Pending(), s.Reclaimed("z"))
	}
	h.Close() // 回收后关闭仍安全，不泄漏
	if s.Refs() != 0 {
		t.Fatalf("引用应归零：%d", s.Refs())
	}
}

// 并发打开/关闭：引用计数始终一致，最终归零。
func TestConcurrentOpenCloseCount(t *testing.T) {
	s := New()
	defer s.Close()
	_ = s.Create("hot", []byte("v"))
	var wg sync.WaitGroup
	var live int64
	for g := 0; g < 16; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 2000; i++ {
				h, err := s.Open("hot")
				if err != nil {
					t.Error(err)
					return
				}
				atomic.AddInt64(&live, 1)
				_ = h.Read()
				atomic.AddInt64(&live, -1)
				h.Close()
			}
		}()
	}
	wg.Wait()
	if got := s.Refs(); got != 0 {
		t.Fatalf("并发结束引用应为 0：%d（本地计数 %d）", got, atomic.LoadInt64(&live))
	}
	if s.Pending() != 0 {
		t.Fatalf("不应有残留：%d", s.Pending())
	}
}

// 引用数到 3 的边界上长期运行不退化：反复在 refs=3 时删除、关句柄。
func TestBoundaryRefsThreeLongRun(t *testing.T) {
	s := New(WithGrace(100*time.Millisecond), WithSweep(20*time.Millisecond))
	defer s.Close()
	const rounds = 5000
	for r := 0; r < rounds; r++ {
		name := "boundary"
		if err := s.Create(name, make([]byte, 64)); err != nil {
			t.Fatal(err)
		}
		hs := make([]*Handle, 3)
		for i := range hs {
			hs[i], _ = s.Open(name)
		}
		if got := s.Refs(); got != 3 {
			t.Fatalf("第 %d 轮：边界引用应为 3，实际 %d", r, got)
		}
		_ = s.Unlink(name)
		if s.Pending() != 1 {
			t.Fatalf("第 %d 轮：删除后应有 1 残留，实际 %d", r, s.Pending())
		}
		// 先关两个，必须仍残留；再关最后一个，必须归零
		hs[0].Close()
		hs[1].Close()
		if s.Pending() != 1 {
			t.Fatalf("第 %d 轮：refs=1 时不应回收", r)
		}
		hs[2].Close()
		if s.Pending() != 0 {
			t.Fatalf("第 %d 轮：最后句柄关闭后残留应归零，实际 %d", r, s.Pending())
		}
		if s.Refs() != 0 {
			t.Fatalf("第 %d 轮：引用泄漏 %d", r, s.Refs())
		}
	}
	if got := s.Reclaimed("boundary"); got != int64(rounds)*64 {
		t.Fatalf("累计回收应为 %d，实际 %d", int64(rounds)*64, got)
	}
}

// 同名重建：旧句柄读到旧内容，旧空间随旧句柄回收，新文件独立。
func TestRecreateWhileOpen(t *testing.T) {
	s := New()
	defer s.Close()
	_ = s.Create("k", []byte("old"))
	old, _ := s.Open("k")
	_ = s.Create("k", []byte("new")) // 旧节点转 pending
	if string(old.Read()) != "old" {
		t.Fatal("旧句柄必须读到旧内容")
	}
	nw, err := s.Open("k")
	if err != nil {
		t.Fatal(err)
	}
	if string(nw.Read()) != "new" {
		t.Fatal("新句柄应读到新内容")
	}
	old.Close()
	if s.Reclaimed("k") != 3 {
		t.Fatalf("旧文件 3 字节应回收：%d", s.Reclaimed("k"))
	}
	_ = s.Unlink("k")
	nw.Close()
	if s.Reclaimed("k") != 6 {
		t.Fatalf("两轮合计应回收 6 字节：%d", s.Reclaimed("k"))
	}
}

// 参数与状态错误。
func TestErrors(t *testing.T) {
	s := New()
	if err := s.Create("", nil); err != model.ErrBadOption {
		t.Fatalf("空名应报错：%v", err)
	}
	if _, err := s.Open("missing"); err != model.ErrNotFound {
		t.Fatalf("不存在应 ErrNotFound：%v", err)
	}
	_ = s.Close()
	if err := s.Create("z", nil); err != ErrClosed {
		t.Fatalf("关闭后应 ErrClosed：%v", err)
	}
	if _, err := s.Open("z"); err != ErrClosed {
		t.Fatalf("关闭后打开应 ErrClosed：%v", err)
	}
}

// 打开耗时上限：热路径只允许一次加锁与一次原子自增。
func BenchmarkOpen(b *testing.B) {
	s := New()
	defer s.Close()
	_ = s.Create("bench", []byte("data"))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		h, err := s.Open("bench")
		if err != nil {
			b.Fatal(err)
		}
		h.Close()
	}
}

type fakeClock struct {
	mu sync.Mutex
	t  time.Time
}

func (f *fakeClock) now() time.Time {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.t
}

func (f *fakeClock) advance(d time.Duration) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.t = f.t.Add(d)
}
