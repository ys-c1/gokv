package lease

import (
	"testing"

	"gokv/internal/model"
)

func TestRemoveWhileOpen(t *testing.T) {
	tb := New()
	if n := tb.Open("/a"); n != 1 {
		t.Fatalf("引用数不对：%d", n)
	}
	_ = tb.Open("/a")
	removed, err := tb.Remove("/a")
	if err != nil || removed {
		t.Fatalf("仍被引用不应删除：%v %v", removed, err)
	}
	if removed, _ := tb.Close("/a"); removed {
		t.Fatal("第一次关闭不应删除")
	}
	if removed, _ := tb.Close("/a"); !removed {
		t.Fatal("最后一次关闭应删除")
	}
	if tb.Len() != 0 {
		t.Fatalf("应清空：%d", tb.Len())
	}
	if _, err := tb.Close("/zz"); err != model.ErrNotFound {
		t.Fatal("未打开应报错")
	}
}
