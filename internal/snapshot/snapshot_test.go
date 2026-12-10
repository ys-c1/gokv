package snapshot

import (
	"testing"

	"gokv/internal/model"
)

func TestSnapshotRefs(t *testing.T) {
	m := New()
	a, _ := m.Create(10)
	b, _ := m.Create(4)
	if m.OldestLSN() != 4 {
		t.Fatalf("最老位点应为 4：%d", m.OldestLSN())
	}
	if err := m.Pin(a); err != nil {
		t.Fatal(err)
	}
	_ = m.Release(a)
	if m.Count() != 2 {
		t.Fatalf("引用未清零不应销毁：%d", m.Count())
	}
	_ = m.Release(a)
	_ = m.Release(b)
	if m.Count() != 0 || m.OldestLSN() != -1 {
		t.Fatalf("应全部销毁：%d %d", m.Count(), m.OldestLSN())
	}
	if err := m.Pin(99); err != model.ErrNotFound {
		t.Fatal("不存在的快照应报错")
	}
}
