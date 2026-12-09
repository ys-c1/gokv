// Package compact 做多路归并与墓碑清理。
package compact

import (
	"sort"

	"gokv/internal/model"
)

// Merge 归并多路有序输入，同 key 取后出现的，墓碑被丢弃。
func Merge(inputs [][]model.Entry) []model.Entry {
	best := map[string]model.Entry{}
	for _, in := range inputs {
		for _, e := range in {
			best[e.Key] = model.Entry{Key: e.Key, Value: e.Value, Deleted: e.Deleted}
		}
	}
	out := make([]model.Entry, 0, len(best))
	for _, e := range best {
		if e.Deleted {
			continue
		}
		out = append(out, e)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Key < out[j].Key })
	return out
}

// Level 是分层。
type Level struct {
	Files int
	Bytes int64
}

// Pick 选择要合并的层：返回源层与目标层，条件为源层文件数超过上限。
func Pick(levels []Level, maxFiles int) (int, int, bool) {
	for i := 0; i+1 < len(levels); i++ {
		if levels[i].Files > maxFiles {
			return i, i + 1, true
		}
	}
	return 0, 0, false
}

// Amplification 计算写放大：总写入字节除以用户字节。
func Amplification(levels []Level, userBytes int64) float64 {
	if userBytes <= 0 {
		return 0
	}
	var total int64
	for _, l := range levels {
		total += l.Bytes
	}
	return float64(total) / float64(userBytes)
}
