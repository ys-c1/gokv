// Package backup 做增量备份点选择。
package backup

// Point 是备份点。
type Point struct {
	LSN    int
	Bytes  int64
	Full   bool
}

// Choose 选出增量备份的起点：最近一次全量之后的最新点。
func Choose(points []Point) (int, bool) {
	best := -1
	for i, p := range points {
		if p.Full {
			best = i
			continue
		}
		if best >= 0 {
			best = i
			break
		}
	}
	if best < 0 {
		return 0, false
	}
	return points[best].LSN, true
}

// IncrementalBytes 统计全量点之后的增量字节。
func IncrementalBytes(points []Point, fromLSN int) int64 {
	var n int64
	for _, p := range points {
		if p.LSN > fromLSN && !p.Full {
			n += p.Bytes
		}
	}
	return n
}
