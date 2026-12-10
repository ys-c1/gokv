package throttle

import (
	"testing"

	"gokv/internal/model"
)

func TestAllowRefill(t *testing.T) {
	l, err := New(5, 10)
	if err != nil {
		t.Fatal(err)
	}
	if !l.Allow(6) {
		t.Fatal("应通过")
	}
	if l.Allow(6) {
		t.Fatal("令牌不足应拒绝")
	}
	l.Refill(1)
	if l.Tokens() != 9 {
		t.Fatalf("补充后应为 9：%d", l.Tokens())
	}
	l.Refill(10)
	if l.Tokens() != 10 {
		t.Fatalf("不应超过突发上限：%d", l.Tokens())
	}
	if _, err := New(0, 1); err != model.ErrBadOption {
		t.Fatal("零速率应报错")
	}
}
