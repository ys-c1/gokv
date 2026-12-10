package ttl

import "testing"

func TestExpiredAndRatio(t *testing.T) {
	items := []Item{{Key: "a", Expire: 5}, {Key: "b", Expire: 0}, {Key: "c", Expire: 9}}
	if got := Expired(items, 6); len(got) != 1 || got[0] != "a" {
		t.Fatalf("过期键不对：%v", got)
	}
	if Live(items, 6) != 2 {
		t.Fatalf("有效条数不对：%d", Live(items, 6))
	}
	if r := ReclaimRatio(items, 10); r < 0.66 || r > 0.67 {
		t.Fatalf("回收比例不对：%v", r)
	}
	if ReclaimRatio(nil, 1) != 0 {
		t.Fatal("空集合应为 0")
	}
}
