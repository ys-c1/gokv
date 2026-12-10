// Package prefetch 做读路径预取决策。
package prefetch

import "gokv/internal/model"

// Req 是一次读请求。
type Req struct {
	Key  string
	Next []string
}

// Plan 依据顺序命中给出预取键，最多 limit 个。
func Plan(reqs []Req, limit int) []string {
	if limit <= 0 {
		return nil
	}
	seen := map[string]bool{}
	var out []string
	for _, r := range reqs {
		if r.Key != "" {
			seen[r.Key] = true
		}
	}
	for _, r := range reqs {
		for _, n := range r.Next {
			if seen[n] {
				continue
			}
			seen[n] = true
			out = append(out, n)
			if len(out) == limit {
				return out
			}
		}
	}
	return out
}

// HitRate 计算预取命中率：预取命中数除以预取数。
func HitRate(prefetched []string, accessed map[string]bool) (float64, error) {
	if len(prefetched) == 0 {
		return 0, nil
	}
	if accessed == nil {
		return 0, model.ErrBadOption
	}
	n := 0
	for _, k := range prefetched {
		if accessed[k] {
			n++
		}
	}
	return float64(n) / float64(len(prefetched)), nil
}
