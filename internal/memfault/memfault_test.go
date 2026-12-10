package memfault

import (
	"testing"

	"gokv/internal/model"
)

func TestCapacity(t *testing.T) {
	s, err := New(10)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Put(6); err != nil {
		t.Fatal(err)
	}
	if err := s.Put(6); err != model.ErrFull {
		t.Fatalf("超额应报错：%v", err)
	}
	if s.Used() != 6 || s.Count() != 1 {
		t.Fatalf("超额不应写入：%d %d", s.Used(), s.Count())
	}
	if s.Headroom() != 4 {
		t.Fatalf("余量应为 4：%d", s.Headroom())
	}
}
