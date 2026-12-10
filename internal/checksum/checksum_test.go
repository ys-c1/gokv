package checksum

import "testing"

func TestLocate(t *testing.T) {
	bs := []Block{Encode([]byte("a")), Encode([]byte("b")), Encode([]byte("c"))}
	if Locate(bs) != -1 {
		t.Fatal("正常块不应报损坏")
	}
	bs[1] = Corrupt(bs[1], 0)
	if Locate(bs) != 1 {
		t.Fatalf("应定位到第 2 块：%d", Locate(bs))
	}
	if Locate(nil) != -1 {
		t.Fatal("空集合应为 -1")
	}
}
