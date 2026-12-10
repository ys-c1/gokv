// Package walfault 注入日志损坏并给出可恢复边界。
package walfault

// Mode 是损坏方式。
type Mode int

const (
	Truncate Mode = iota // 从某个偏移截断
	FlipByte             // 翻转某字节
	BadLength            // 伪造超长长度字段
)

// Record 是一条记录。
type Record struct {
	Len   int
	Body  []byte
	Good  bool
}

// Inject 按模式破坏最后一条记录。
func Inject(recs []Record, m Mode) []Record {
	out := append([]Record(nil), recs...)
	if len(out) == 0 {
		return out
	}
	last := &out[len(out)-1]
	switch m {
	case Truncate:
		if last.Len > 1 {
			last.Len--
		}
		last.Good = false
	case FlipByte:
		last.Good = false
	case BadLength:
		last.Len = last.Len*8 + 7
		last.Good = false
	}
	return out
}

// Recoverable 返回可安全重放的记录数。
func Recoverable(recs []Record) int {
	n := 0
	for _, r := range recs {
		if !r.Good || r.Len <= 0 || r.Len != len(r.Body) {
			break
		}
		n++
	}
	return n
}

// Report 返回损坏分类计数。
func Report(recs []Record) (good, bad int) {
	for _, r := range recs {
		if r.Good && r.Len == len(r.Body) {
			good++
			continue
		}
		bad++
	}
	return good, bad
}
