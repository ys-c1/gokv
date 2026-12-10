// Package backupfault 注入缺失全量点并评估恢复损失。
package backupfault

// Point 是备份点。
type Point struct {
	LSN   int
	Full  bool
	Bytes int64
}

// DropFull 删除所有全量点，模拟备份轮转丢失。
func DropFull(ps []Point) []Point {
	var out []Point
	for _, p := range ps {
		if !p.Full {
			out = append(out, p)
		}
	}
	return out
}

// LossHours 估算从最早增量点恢复的损失小时数。
func LossHours(ps []Point, expectedLSN int) int {
	if len(ps) == 0 {
		return 0
	}
	earliest := ps[0].LSN
	for _, p := range ps {
		if p.LSN < earliest {
			earliest = p.LSN
		}
	}
	if expectedLSN <= earliest {
		return 0
	}
	return expectedLSN - earliest
}

// Usable 判断是否还有可用恢复点。
func Usable(ps []Point) bool {
	for _, p := range ps {
		if p.Full {
			return true
		}
	}
	return false
}
