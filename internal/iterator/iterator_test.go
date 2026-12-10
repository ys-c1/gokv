package iterator

import (
	"testing"

	"gokv/internal/model"
)

func TestMergeDedupAndTombstone(t *testing.T) {
	a := Source{Name: "a", Items: []Item{{Key: "b", Value: []byte("1")}, {Key: "a", Value: []byte("1")}}}
	b := Source{Name: "b", Items: []Item{{Key: "b", Value: []byte("2")}, {Key: "c", Deleted: true}}}
	m := New([]Source{a, b})
	if m.Len() != 2 {
		t.Fatalf("应剩两条：%d", m.Len())
	}
	it, _ := m.Next()
	if it.Key != "a" {
		t.Fatalf("应先出 a：%v", it)
	}
	it, _ = m.Next()
	if string(it.Value) != "2" {
		t.Fatalf("同 key 应取后者：%v", it)
	}
}

func TestRewind(t *testing.T) {
	m := New([]Source{{Items: []Item{{Key: "a"}, {Key: "b"}}}})
	_, _ = m.Next()
	p := m.Snapshot()
	_, _ = m.Next()
	if err := m.Rewind(p); err != nil {
		t.Fatal(err)
	}
	it, ok := m.Next()
	if !ok || it.Key != "b" {
		t.Fatalf("回放不对：%v", it)
	}
	if err := m.Rewind(99); err != model.ErrBadOption {
		t.Fatalf("越界应报错：%v", err)
	}
}
