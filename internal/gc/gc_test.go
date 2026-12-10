package gc

import "testing"

func TestPlanKeep(t *testing.T) {
	vs := []Version{{ID: 1, Bytes: 100}, {ID: 2, Bytes: 100}, {ID: 3, Bytes: 100, Pinned: true}}
	free, remain := Plan(vs, 1)
	if free != 100 {
		t.Fatalf("应回收 100 字节：%d", free)
	}
	if len(remain) != 2 {
		t.Fatalf("应保留 2 个：%d", len(remain))
	}
	if r := Ratio(vs, free); r < 0.33 || r > 0.34 {
		t.Fatalf("回收比例不对：%v", r)
	}
	if free2, _ := Plan(nil, 0); free2 != 0 {
		t.Fatal("空输入应为 0")
	}
}
