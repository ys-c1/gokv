// Package tier 做分层选择与写放大估算。
package tier

import "gokv/internal/model"

// Level 是一层。
type Level struct {
	Files int
	Bytes int64
}

// Pick 选出需要下沉的层：文件数超过上限的层优先。
func Pick(levels []Level, maxFiles int) (int, bool) {
	if maxFiles <= 0 {
		return 0, false
	}
	best := -1
	for i, l := range levels {
		if l.Files > maxFiles && (best < 0 || l.Files > levels[best].Files) {
			best = i
		}
	}
	if best < 0 {
		return 0, false
	}
	return best, true
}

// Amplification 估算写放大：总层字节除以用户字节。
func Amplification(levels []Level, userBytes int64) (float64, error) {
	if userBytes <= 0 {
		return 0, model.ErrBadOption
	}
	var total int64
	for _, l := range levels {
		total += l.Bytes
	}
	return float64(total) / float64(userBytes), nil
}

// Depth 返回层数。
func Depth(levels []Level) int { return len(levels) }
