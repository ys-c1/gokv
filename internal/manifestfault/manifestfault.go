// Package manifestfault 注入版本记录半写。
package manifestfault

// Edit 是一条版本编辑。
type Edit struct {
	Seq   int
	Apply bool
	Valid bool
}

// HalfWrite 把最后一条编辑变成半写状态。
func HalfWrite(es []Edit) []Edit {
	out := append([]Edit(nil), es...)
	if len(out) == 0 {
		return out
	}
	last := &out[len(out)-1]
	last.Apply = false
	last.Valid = false
	return out
}

// SafeSeq 返回可安全应用的最后一个序号。
func SafeSeq(es []Edit) int {
	safe := 0
	for _, e := range es {
		if !e.Valid || !e.Apply {
			break
		}
		safe = e.Seq
	}
	return safe
}

// Drift 返回编辑条数与实际应用条数之差。
func Drift(es []Edit) int {
	applied := 0
	for _, e := range es {
		if e.Valid && e.Apply {
			applied++
		}
	}
	return len(es) - applied
}
