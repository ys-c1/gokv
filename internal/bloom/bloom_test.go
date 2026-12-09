package bloom

import "testing"

func TestNoFalseNegative(t *testing.T) {
	f := New(1000, 4)
	keys := []string{"a", "b", "c"}
	for _, k := range keys {
		f.Add(k)
	}
	for _, k := range keys {
		if !f.MayContain(k) {
			t.Fatalf("%s 不应漏判", k)
		}
	}
}

func TestMissRate(t *testing.T) {
	f := New(2000, 5)
	for i := 0; i < 500; i++ {
		f.Add(string(rune('a'+i%26)) + string(rune('0'+i%10)))
	}
	miss := 0
	for i := 0; i < 500; i++ {
		if f.MayContain("zz" + string(rune('0'+i%10))) {
			miss++
		}
	}
	if miss > 200 {
		t.Fatalf("误判过多：%d", miss)
	}
	if f.Count() != 500 {
		t.Fatalf("计数不对：%d", f.Count())
	}
}
