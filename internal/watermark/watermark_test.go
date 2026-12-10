package watermark

import (
	"testing"

	"gokv/internal/model"
)

func TestDecide(t *testing.T) {
	l := Level{Soft: 64, Hard: 128}
	if a, _ := Decide(l, 10); a != 0 {
		t.Fatalf("低水位应继续写：%d", a)
	}
	if a, _ := Decide(l, 64); a != 1 {
		t.Fatalf("过软水位应刷盘：%d", a)
	}
	if a, _ := Decide(l, 200); a != 2 {
		t.Fatalf("过硬水位应背压：%d", a)
	}
	if _, err := Decide(Level{Soft: 10, Hard: 10}, 1); err != model.ErrBadOption {
		t.Fatal("水位配置非法应报错")
	}
	if Headroom(l, 100) != 28 {
		t.Fatalf("余量不对：%d", Headroom(l, 100))
	}
}
