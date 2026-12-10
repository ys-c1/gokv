// Package ttl 管理过期键清理。
package ttl

// Item 是带过期的键。
type Item struct {
	Key    string
	Expire int
}

// Expired 返回给定时刻应清理的键。
func Expired(items []Item, now int) []string {
	var out []string
	for _, it := range items {
		if it.Expire > 0 && it.Expire <= now {
			out = append(out, it.Key)
		}
	}
	return out
}

// Live 统计仍然有效的条数。
func Live(items []Item, now int) int {
	n := 0
	for _, it := range items {
		if it.Expire == 0 || it.Expire > now {
			n++
		}
	}
	return n
}

// ReclaimRatio 估算可回收比例：过期条数除以总数。
func ReclaimRatio(items []Item, now int) float64 {
	if len(items) == 0 {
		return 0
	}
	return float64(len(Expired(items, now))) / float64(len(items))
}
