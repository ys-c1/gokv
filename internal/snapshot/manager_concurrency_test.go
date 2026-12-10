package snapshot

import (
	"sync"
	"sync/atomic"
	"testing"

	"gokv/internal/model"
)

// TestManagerConcurrentLifecycle 直接压测注册表本身：
// 8 个 goroutine 并发 Create/Pin/Release/OldestLSN/Count，
// 引用计数与 map 不得撕裂、不得泄漏、不得出现负计数；
// 每轮 Create 后 Pin 一次、Release 两次（与 Create 的初始引用配平）。
func TestManagerConcurrentLifecycle(t *testing.T) {
	m := New()
	var wg sync.WaitGroup
	var bad atomic.Int64

	// 一个长期快照，其位点必须始终是最老水位。
	keep, err := m.Create(5)
	if err != nil {
		t.Fatal(err)
	}

	for w := 0; w < 8; w++ {
		wg.Add(1)
		go func(seed int) {
			defer wg.Done()
			for i := 0; i < 500; i++ {
				// 所有短快照位点都大于长期快照的 5，保证最老水位恒为 5。
				id, err := m.Create(100 + seed*100000 + i)
				if err != nil {
					bad.Add(1)
					return
				}
				_ = m.OldestLSN()
				_ = m.LSNs()
				_ = m.Count()
				if err := m.Pin(id); err != nil {
					bad.Add(1)
					return
				}
				if err := m.Release(id); err != nil { // Pin 的引用
					bad.Add(1)
					return
				}
				if err := m.Release(id); err != nil { // Create 的初始引用
					bad.Add(1)
					return
				}
				// 已销毁后再释放必须报 ErrNotFound，而不是把计数减成负数。
				if err := m.Release(id); err != model.ErrNotFound {
					bad.Add(1)
					return
				}
				if m.OldestLSN() != 5 {
					bad.Add(1)
					return
				}
			}
		}(w)
	}
	wg.Wait()

	if bad.Load() != 0 {
		t.Fatalf("并发生命周期出现 %d 次错误", bad.Load())
	}
	if got := m.OldestLSN(); got != 5 {
		t.Fatalf("长期快照释放前最老位点应为 5：%d", got)
	}
	if err := m.Release(keep); err != nil {
		t.Fatal(err)
	}
	if m.Count() != 0 || m.OldestLSN() != -1 {
		t.Fatalf("长期快照释放后应全部清空：count=%d oldest=%d", m.Count(), m.OldestLSN())
	}
	creates, releases := m.Counters()
	// 8*500 个短快照 + 1 个长期快照；每个短快照成功 Release 3 次
	// （Pin 配平 1 次、初始引用 1 次、销毁后探测 1 次——最后一次返回
	// ErrNotFound 不计入成功 Release 计数），长期快照 Release 1 次。
	if creates != 8*500+1 {
		t.Fatalf("Create 计数不对：%d", creates)
	}
	if releases != int64(8*500*2+1) {
		t.Fatalf("成功 Release 计数不对：%d", releases)
	}
}

// TestManagerRejectsBadLSN 与不存在句柄的错误分支。
func TestManagerRejectsBadLSN(t *testing.T) {
	m := New()
	if _, err := m.Create(-1); err != model.ErrBadOption {
		t.Fatalf("负 LSN 应返回 ErrBadOption：%v", err)
	}
	if err := m.Pin(999); err != model.ErrNotFound {
		t.Fatalf("Pin 不存在应 ErrNotFound：%v", err)
	}
	if err := m.Release(999); err != model.ErrNotFound {
		t.Fatalf("Release 不存在应 ErrNotFound：%v", err)
	}
}
