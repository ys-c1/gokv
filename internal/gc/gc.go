// Package gc 计算过期版本的回收节奏。
package gc

// Version 是一个数据版本。
type Version struct {
	ID      int
	Bytes   int64
	Pinned  bool
}

// Plan 选出可回收版本：钉住的永不可回收，非钉住只保留最近 keep 个。
func Plan(vs []Version, keep int) (int64, []Version) {
	if keep < 1 {
		keep = 1
	}
	kept := make([]bool, len(vs))
	live := 0
	for i := len(vs) - 1; i >= 0; i-- {
		if vs[i].Pinned {
			kept[i] = true
			continue
		}
		if live < keep {
			kept[i] = true
			live++
		}
	}
	var free int64
	remain := make([]Version, 0, len(vs))
	for i, v := range vs {
		if kept[i] {
			remain = append(remain, v)
			continue
		}
		free += v.Bytes
	}
	return free, remain
}

// Ratio 返回可回收比例。
func Ratio(vs []Version, free int64) float64 {
	var total int64
	for _, v := range vs {
		total += v.Bytes
	}
	if total == 0 {
		return 0
	}
	return float64(free) / float64(total)
}
