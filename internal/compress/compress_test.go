package compress

import "testing"

func TestPick(t *testing.T) {
	ss := []Sample{
		{Raw: 100, After: 60, Nanoseconds: 500},
		{Raw: 100, After: 30, Nanoseconds: 900},
		{Raw: 100, After: 20, Nanoseconds: 5000},
	}
	i, ok := Pick(ss, 1000)
	if !ok || i != 1 {
		t.Fatalf("应选第 2 个：%d %v", i, ok)
	}
	if _, ok := Pick(ss, 100); ok {
		t.Fatal("预算不足应返回 false")
	}
	if ss[0].Ratio() != 0.6 {
		t.Fatalf("压缩率不对：%v", ss[0].Ratio())
	}
}
