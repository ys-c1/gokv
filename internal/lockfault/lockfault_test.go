package lockfault

import "testing"

func TestStealable(t *testing.T) {
	l := Lock{Owner: "a", Heartbeat: 100}
	if Stealable(l, 105, 10) {
		t.Fatal("心跳新不应可抢")
	}
	if !Stealable(l, 200, 10) {
		t.Fatal("超时应可抢")
	}
	if !Stealable(Expire(l), 105, 10) {
		t.Fatal("心跳为零应可抢")
	}
	a := Lock{Owner: "a", Heartbeat: 100}
	b := Lock{Owner: "b", Heartbeat: 101}
	if !DoubleHold(a, b, 102, 10) {
		t.Fatal("两条都有效应判双持有")
	}
}
