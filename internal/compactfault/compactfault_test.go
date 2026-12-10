package compactfault

import "testing"

func TestInterrupt(t *testing.T) {
	j := Job{Inputs: 10, Outputs: 10, Done: true}
	k := Interrupt(j, 4)
	if k.Done || k.Outputs != 4 {
		t.Fatalf("中断状态不对：%+v", k)
	}
	if !Resumable(k) {
		t.Fatal("写出一部分应可续做")
	}
	if LostBytes(k, 100) != 100 {
		t.Fatalf("应统计重复写：%d", LostBytes(k, 100))
	}
	if !Resumable(k) || Resumable(Interrupt(j, 0)) {
		t.Fatal("未写任何输出不应可续")
	}
}
