package cache

import "testing"

func TestEvictionAndStats(t *testing.T) {
	c := New(2)
	c.Put("a", []byte("1"))
	c.Put("b", []byte("2"))
	if _, ok := c.Get("a"); !ok {
		t.Fatal("a 应命中")
	}
	c.Put("c", []byte("3"))
	if _, ok := c.Get("b"); ok {
		t.Fatal("b 应被淘汰")
	}
	hit, miss := c.Stats()
	if hit != 1 || miss != 1 {
		t.Fatalf("统计不对：%d %d", hit, miss)
	}
	if c.Len() != 2 {
		t.Fatalf("容量不对：%d", c.Len())
	}
}
