package backupfault

import "testing"

func TestDropFull(t *testing.T) {
	ps := []Point{{LSN: 10, Full: true}, {LSN: 20, Bytes: 100}, {LSN: 30, Bytes: 200}}
	if !Usable(ps) {
		t.Fatal("应有可用点")
	}
	out := DropFull(ps)
	if Usable(out) {
		t.Fatal("删掉全量点后不应可用")
	}
	if LossHours(out, 35) != 15 {
		t.Fatalf("损失小时数不对：%d", LossHours(out, 35))
	}
}
