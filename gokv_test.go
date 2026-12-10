package gokv_test

import (
	"testing"

	gokv "gokv"
	"gokv/internal/model"
)

// TestFacadeOpenPutGetRestart 验证顶层 gokv 包的公开 API 与重启恢复。
func TestFacadeOpenPutGetRestart(t *testing.T) {
	dir := t.TempDir()
	st, err := gokv.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	if err := st.Put("hello", []byte("world")); err != nil {
		t.Fatal(err)
	}
	if v, err := st.Get("hello"); err != nil || string(v) != "world" {
		t.Fatalf("Get 不对：%q %v", v, err)
	}
	if _, err := st.Get("nope"); err != model.ErrNotFound {
		t.Fatalf("应 ErrNotFound：%v", err)
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}

	st2, err := gokv.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer st2.Close()
	if v, err := st2.Get("hello"); err != nil || string(v) != "world" {
		t.Fatalf("重启后数据应在：%q %v", v, err)
	}
}
