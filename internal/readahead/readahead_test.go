package readahead

import "testing"

func TestDecide(t *testing.T) {
	if got := Decide(9, 1, 8); got != 7 {
		t.Fatalf("窗口应为 7：%d", got)
	}
	if got := Decide(0, 0, 8); got != 1 {
		t.Fatalf("无历史应为 1：%d", got)
	}
	if got := Decide(0, 10, 8); got != 1 {
		t.Fatalf("低命中率下限为 1：%d", got)
	}
	if Decide(1, 1, 0) != 0 {
		t.Fatal("零窗口应为 0")
	}
	if w := Waste(10, 4); w != 0.6 {
		t.Fatalf("浪费比例不对：%v", w)
	}
}
