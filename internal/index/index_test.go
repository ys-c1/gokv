package index

import (
	"testing"

	"gokv/internal/model"
)

func TestAddFind(t *testing.T) {
	ix := &Index{}
	for i, k := range []string{"c", "f", "k"} {
		if err := ix.Add(k, int64(i*100)); err != nil {
			t.Fatal(err)
		}
	}
	e, ok := ix.Find("g")
	if !ok || e.Key != "f" || e.Offset != 100 {
		t.Fatalf("定位不对：%+v", e)
	}
	if _, ok := ix.Find("a"); ok {
		t.Fatal("小于首项应返回 false")
	}
	if err := ix.Add("b", 1); err != model.ErrBadOption {
		t.Fatal("乱序应报错")
	}
}
