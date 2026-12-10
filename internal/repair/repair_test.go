package repair

import "testing"

func TestScanAndTruncate(t *testing.T) {
	magic := byte(0xAB)
	rec := func(n byte, body string) []byte {
		return append([]byte{magic, 0, 0, 0, n}, []byte(body)...)
	}
	raw := append(rec(2, "ab"), rec(2, "cd")...)
	raw = append(raw, magic, 0, 0, 0, 5, 'x') // 尾部不完整
	r := Scan(raw, magic)
	if r.Good != 2 || r.Truncated != 1 {
		t.Fatalf("扫描不对：%+v", r)
	}
	got, err := Truncate(raw, r)
	if err != nil || len(got) != 14 {
		t.Fatalf("截断长度不对：%d %v", len(got), err)
	}
	bad := Scan([]byte{0x00}, magic)
	if bad.BadMagic != 1 {
		t.Fatalf("坏魔数应被发现：%+v", bad)
	}
}
