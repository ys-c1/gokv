package snapshot

import (
	"sync"
	"testing"

	"gokv/internal/model"
)

// 快照边界附近长期运行：并发 Create/Pin/Release/OldestLSN，
// 引用计数与 map 不能撕裂、不能泄漏、不能负计数。
func TestConcurrentSnapshotLifecycle(t *testing.T) {
	m := New()
	var wg sync.WaitGroup
	for w := 0; w < 8; w++ {
		wg.Add(1)
		go func(seed int) {
			defer wg.Done()
			for i := 0; i < 500; i++ {
				id, err := m.Create(seed*1000 + i)
				if err != nil {
					t.Error(err)
					return
				}
				_ = m.OldestLSN()
				if err := m.Pin(id); err != nil {
					t.Error(err)
					return
				}
				_ = m.Count()
				if err := m.Release(id); err != nil {
					t.Error(err)
					return
				}
				if err := m.Release(id); err != nil {
					t.Error(err)
					return
				}
				// 已销毁后再释放应报错而不是把计数减成负数。
				if err := m.Release(id); err != model.ErrNotFound {
					t.Errorf("已销毁快照应 ErrNotFound，实为 %v", err)
					return
				}
			}
		}(w)
	}
	wg.Wait()
	if m.Count() != 0 || m.OldestLSN() != -1 {
		t.Fatalf("长期运行后应无残留：count=%d oldest=%d", m.Count(), m.OldestLSN())
	}
}
