// Package verify 做离线一致性扫描。
package verify

// Report 是扫描结果。
type Report struct {
	Scanned  int
	Bad      int
	FirstBad int
}

// Scan 逐条校验，cb 返回 false 视为坏记录。
func Scan(n int, cb func(i int) bool) Report {
	r := Report{FirstBad: -1}
	for i := 0; i < n; i++ {
		r.Scanned++
		if !cb(i) {
			r.Bad++
			if r.FirstBad < 0 {
				r.FirstBad = i
			}
		}
	}
	return r
}

// Healthy 判断是否全部通过。
func Healthy(r Report) bool { return r.Bad == 0 }

// Ratio 返回坏记录比例。
func Ratio(r Report) float64 {
	if r.Scanned == 0 {
		return 0
	}
	return float64(r.Bad) / float64(r.Scanned)
}
