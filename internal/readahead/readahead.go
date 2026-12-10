// Package readahead 做扫描预读窗口决策。
package readahead

// Decide 依据最近命中率给出预读块数。
func Decide(recentHits, recentMiss int, maxWindow int) int {
	if maxWindow <= 0 {
		return 0
	}
	total := recentHits + recentMiss
	if total == 0 {
		return 1
	}
	rate := float64(recentHits) / float64(total)
	w := int(rate * float64(maxWindow))
	if w < 1 {
		return 1
	}
	if w > maxWindow {
		return maxWindow
	}
	return w
}

// Waste 估算预读浪费比例：未命中块数除以预读块数。
func Waste(prefetched, used int) float64 {
	if prefetched <= 0 {
		return 0
	}
	if used > prefetched {
		used = prefetched
	}
	return float64(prefetched-used) / float64(prefetched)
}
