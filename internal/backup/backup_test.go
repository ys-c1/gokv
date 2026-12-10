package backup

import "testing"

func TestChoose(t *testing.T) {
	pts := []Point{{LSN: 10, Bytes: 1000, Full: true}, {LSN: 20, Bytes: 100}, {LSN: 30, Bytes: 200}}
	lsn, ok := Choose(pts)
	if !ok || lsn != 20 {
		t.Fatalf("应选 20：%d %v", lsn, ok)
	}
	if n := IncrementalBytes(pts, 10); n != 300 {
		t.Fatalf("增量字节应为 300：%d", n)
	}
	if _, ok := Choose([]Point{{LSN: 5, Bytes: 10}}); ok {
		t.Fatal("没有全量点应返回 false")
	}
}
