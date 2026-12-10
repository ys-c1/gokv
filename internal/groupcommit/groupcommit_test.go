package groupcommit

import "testing"

func TestPlan(t *testing.T) {
	reqs := []Request{{ID: 1, Bytes: 4}, {ID: 2, Bytes: 6}, {ID: 3, Bytes: 8}}
	counts, bytesOut, err := Plan(reqs, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(counts) != 2 || counts[0] != 2 || bytesOut[0] != 10 || bytesOut[1] != 8 {
		t.Fatalf("分组不对：%v %v", counts, bytesOut)
	}
	if _, _, err := Plan(reqs, 0); err == nil {
		t.Fatal("零上限应报错")
	}
	if _, _, err := Plan([]Request{{Bytes: -1}}, 10); err == nil {
		t.Fatal("负字节应报错")
	}
}
