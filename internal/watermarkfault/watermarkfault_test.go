package watermarkfault

import "testing"

func TestInvert(t *testing.T) {
	l := Level{Soft: 64, Hard: 128}
	if !Valid(l) {
		t.Fatal("原配置应有效")
	}
	bad := Invert(l)
	if Valid(bad) {
		t.Fatal("反转后应无效")
	}
	if !BackpressureMissed(bad, 200, false) {
		t.Fatal("反转配置应判漏背压")
	}
	if Overshoot(l, 200) != 72 {
		t.Fatalf("超出量不对：%d", Overshoot(l, 200))
	}
}
