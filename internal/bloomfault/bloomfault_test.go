package bloomfault

import "testing"

func TestDegrade(t *testing.T) {
	f := Filter{Bits: 1000, K: 4}
	if !Valid(f) {
		t.Fatal("参数应有效")
	}
	d := Degrade(f)
	if Valid(d) {
		t.Fatal("退化后应无效")
	}
	if FalsePositiveRate(d, 100) != 1 {
		t.Fatal("无效参数应返回 1")
	}
	if r := FalsePositiveRate(f, 100); r <= 0 || r >= 1 {
		t.Fatalf("误判率异常：%v", r)
	}
}
