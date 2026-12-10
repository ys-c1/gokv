package pool

import (
	"testing"

	"gokv/internal/model"
)

func TestPoolLimit(t *testing.T) {
	p, err := New(8, 2)
	if err != nil {
		t.Fatal(err)
	}
	a, _ := p.Get()
	b, _ := p.Get()
	if _, err := p.Get(); err != model.ErrFull {
		t.Fatalf("超上限应报错：%v", err)
	}
	p.Put(a)
	p.Put(b)
	if p.InUse() != 0 {
		t.Fatalf("归还后应为 0：%d", p.InUse())
	}
	c, _ := p.Get()
	if len(c) != 8 {
		t.Fatalf("块大小不对：%d", len(c))
	}
}
