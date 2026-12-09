package sstable

import (
	"path/filepath"
	"testing"

	"gokv/internal/model"
)

func TestWriteOpenGet(t *testing.T) {
	p := filepath.Join(t.TempDir(), "x.sst")
	w := NewWriter(p)
	_ = w.Add("a", []byte("1"))
	_ = w.Add("b", []byte("2"))
	if err := w.Add("a", []byte("3")); err != model.ErrBadOption {
		t.Fatalf("乱序应拒绝：%v", err)
	}
	if err := w.Finish(); err != nil {
		t.Fatal(err)
	}
	r, err := Open(p)
	if err != nil {
		t.Fatal(err)
	}
	if v, err := r.Get("b"); err != nil || string(v) != "2" {
		t.Fatalf("读回不对：%v %v", v, err)
	}
	if _, err := r.Get("z"); err != model.ErrNotFound {
		t.Fatalf("不存在应报错：%v", err)
	}
	if r.Len() != 2 {
		t.Fatalf("条数不对：%d", r.Len())
	}
}
