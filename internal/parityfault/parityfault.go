// Package parityfault 注入双块损坏并判断可恢复性。
package parityfault

// Stripe 是一组块。
type Stripe struct {
	Total int
	Bad   []int
}

// AddBad 追加一个坏块。
func AddBad(s Stripe, idx int) Stripe {
	out := Stripe{Total: s.Total, Bad: append([]int(nil), s.Bad...)}
	out.Bad = append(out.Bad, idx)
	return out
}

// Recoverable 单块损坏可恢复，多块不可恢复。
func Recoverable(s Stripe) bool { return len(s.Bad) <= 1 }

// Unrecoverable 返回不可恢复的块数上限外的数量。
func Unrecoverable(s Stripe) int {
	n := len(s.Bad) - 1
	if n < 0 {
		return 0
	}
	return n
}
