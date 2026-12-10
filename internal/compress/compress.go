// Package compress 权衡压缩率与 CPU 开销。
package compress

// Sample 是一次压缩采样。
type Sample struct {
	Raw         int64
	After       int64
	Nanoseconds int64
}

// Ratio 返回压缩率：压缩后除原始。
func (s Sample) Ratio() float64 {
	if s.Raw <= 0 {
		return 1
	}
	return float64(s.After) / float64(s.Raw)
}

// Pick 选出满足 CPU 预算内压缩率最低的方案下标。
func Pick(samples []Sample, cpuBudgetNs int64) (int, bool) {
	best := -1
	for i, s := range samples {
		if s.Nanoseconds < 0 || s.Raw <= 0 || s.After < 0 {
			continue
		}
		if s.Nanoseconds > cpuBudgetNs {
			continue
		}
		if best < 0 || s.Ratio() < samples[best].Ratio() {
			best = i
		}
	}
	return best, best >= 0
}
