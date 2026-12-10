package stats

import "testing"

func TestAmplification(t *testing.T) {
	s := &Stats{}
	s.AddUser(100)
	s.AddDiskWrite(300)
	s.AddDiskRead(50)
	s.AddOp(true)
	s.AddOp(true)
	if got := s.WriteAmplification(); got != 3 {
		t.Fatalf("写放大应为 3：%v", got)
	}
	if got := s.ReadAmplification(); got != 25 {
		t.Fatalf("读放大应为 25：%v", got)
	}
	empty := &Stats{}
	if empty.WriteAmplification() != 0 || empty.ReadAmplification() != 0 {
		t.Fatal("空统计应返回 0")
	}
}
