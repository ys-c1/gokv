package parityfault

import "testing"

func TestRecoverable(t *testing.T) {
	s := Stripe{Total: 4}
	one := AddBad(s, 0)
	if !Recoverable(one) {
		t.Fatal("单块应可恢复")
	}
	two := AddBad(one, 2)
	if Recoverable(two) || Unrecoverable(two) != 1 {
		t.Fatalf("双块应不可恢复：%v %d", Recoverable(two), Unrecoverable(two))
	}
	if len(s.Bad) != 0 {
		t.Fatal("原条带不应被改")
	}
}
