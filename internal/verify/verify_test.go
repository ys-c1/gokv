package verify

import "testing"

func TestScan(t *testing.T) {
	r := Scan(10, func(i int) bool { return i != 3 && i != 7 })
	if r.Scanned != 10 || r.Bad != 2 || r.FirstBad != 3 {
		t.Fatalf("扫描结果不对：%+v", r)
	}
	if Healthy(r) {
		t.Fatal("有坏记录不应健康")
	}
	if Ratio(r) != 0.2 {
		t.Fatalf("比例不对：%v", Ratio(r))
	}
	if !Healthy(Scan(3, func(int) bool { return true })) {
		t.Fatal("全部通过应健康")
	}
}
