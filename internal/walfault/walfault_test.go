package walfault

import "testing"

func TestInject(t *testing.T) {
	recs := []Record{{Len: 3, Body: []byte("abc"), Good: true}, {Len: 3, Body: []byte("def"), Good: true}}
	out := Inject(recs, Truncate)
	if out[1].Good {
		t.Fatal("应被标坏")
	}
	if n := Recoverable(out); n != 1 {
		t.Fatalf("可重放应为 1：%d", n)
	}
	g, b := Report(out)
	if g != 1 || b != 1 {
		t.Fatalf("统计不对：%d %d", g, b)
	}
	if n := Recoverable(Inject(recs, BadLength)); n != 1 {
		t.Fatalf("超长长度也应停在 1：%d", n)
	}
}
