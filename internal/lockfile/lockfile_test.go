package lockfile

import (
	"testing"

	"gokv/internal/model"
)

func TestAcquireRelease(t *testing.T) {
	tb := New()
	ok, err := tb.Acquire("/db", "a", 1)
	if err != nil || !ok {
		t.Fatalf("申请失败：%v %v", ok, err)
	}
	if ok, _ := tb.Acquire("/db", "b", 2); ok {
		t.Fatal("他人不应获得")
	}
	if err := tb.Release("/db", "b"); err != model.ErrBadOption {
		t.Fatal("非持有者释放应报错")
	}
	if err := tb.Release("/db", "a"); err != nil {
		t.Fatal(err)
	}
	if _, ok := tb.Holder("/db"); ok {
		t.Fatal("释放后不应有持有者")
	}
}
