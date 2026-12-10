package manifestfault

import "testing"

func TestHalfWrite(t *testing.T) {
	es := []Edit{{Seq: 1, Apply: true, Valid: true}, {Seq: 2, Apply: true, Valid: true}}
	out := HalfWrite(es)
	if SafeSeq(out) != 1 {
		t.Fatalf("安全序号应为 1：%d", SafeSeq(out))
	}
	if Drift(out) != 1 {
		t.Fatalf("偏差应为 1：%d", Drift(out))
	}
	if Drift(es) != 0 {
		t.Fatal("完整记录不应有偏差")
	}
}
