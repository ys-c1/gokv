package memtable

import (
	"testing"

	"gokv/internal/model"
)

func TestPutGetDelete(t *testing.T) {
	m := New(1024)
	if err := m.Put("a", []byte("1")); err != nil {
		t.Fatal(err)
	}
	if v, err := m.Get("a"); err != nil || string(v) != "1" {
		t.Fatalf("读回不对：%v %v", v, err)
	}
	m.Delete("a")
	if _, err := m.Get("a"); err != model.ErrNotFound {
		t.Fatalf("删除后应不存在：%v", err)
	}
}

func TestFullAndScan(t *testing.T) {
	m := New(8)
	if err := m.Put("aa", make([]byte, 8)); err != model.ErrFull {
		t.Fatalf("应报满：%v", err)
	}
	n := New(1024)
	_ = n.Put("b", []byte("1"))
	_ = n.Put("a", []byte("1"))
	_ = n.Put("c", []byte("1"))
	got := n.Scan("a", "c")
	if len(got) != 2 || got[0].Key != "a" || got[1].Key != "b" {
		t.Fatalf("扫描不对：%v", got)
	}
}
