package sstfault

import "testing"

func TestCorrupt(t *testing.T) {
	bs := []Block{{ID: 1, Data: []byte("a"), OK: true}, {ID: 2, Data: []byte("b"), OK: true}}
	out := Corrupt(bs, 1)
	if FirstBad(out) != 1 {
		t.Fatalf("应定位第 2 块：%d", FirstBad(out))
	}
	if Salvage(out) != 1 {
		t.Fatalf("可抢救 1 块：%d", Salvage(out))
	}
	if FirstBad(bs) != -1 {
		t.Fatal("原数据不应被改")
	}
}
