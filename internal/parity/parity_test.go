package parity

import "testing"

func TestRebuild(t *testing.T) {
	data := [][]byte{[]byte("abc"), []byte("def")}
	s, err := Build(data)
	if err != nil {
		t.Fatal(err)
	}
	got, err := s.Rebuild(1)
	if err != nil || string(got) != "def" {
		t.Fatalf("重建不对：%s %v", got, err)
	}
	if _, err := s.Rebuild(9); err == nil {
		t.Fatal("越界应报错")
	}
	if _, err := Build([][]byte{[]byte("a"), []byte("bb")}); err == nil {
		t.Fatal("长度不一致应报错")
	}
}
