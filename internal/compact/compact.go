// Package compact 做多路归并与墓碑清理。
package compact

import (
	"sort"

	"gokv/internal/model"
)

// Merge 归并多路有序输入，同 key 取后出现的，墓碑被丢弃。
// 注意：inputs 必须按从旧到新排列；需要保留墓碑请用 MergeEntries。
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

// MergeEntries 显式按从旧到新归并多路有序输入，同 key 以最新输入为准，
// 墓碑保留（flush 到非底层 SST 时必须保留，否则删除语义会丢）。
// 每个输入自身必须按键升序。
func MergeEntries(inputs [][]model.Entry) []model.Entry {
	pos := make([]int, len(inputs))
	best := map[string]model.Entry{}
	for {
		// 找所有输入游标处最小的 key。
		minKey := ""
		found := false
		for i, in := range inputs {
			if pos[i] < len(in) {
				k := in[pos[i]].Key
				if !found || k < minKey {
					minKey = k
					found = true
				}
			}
		}
		if !found {
			break
		}
		// 所有输入中该 key 的条目全部消费，按输入顺序（旧→新）覆盖，
		// 最后留下的就是最新版本。
		for i, in := range inputs {
			if pos[i] < len(in) && in[pos[i]].Key == minKey {
				e := in[pos[i]]
				best[minKey] = model.Entry{Key: minKey, Value: e.Value, Deleted: e.Deleted}
				pos[i]++
			}
		}
	}
	out := make([]model.Entry, 0, len(best))
	for _, e := range best {
		out = append(out, e)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Key < out[j].Key })
	return out
}

// DropTombstones 返回去掉墓碑后的条目，仅用于最底层压缩。
func DropTombstones(entries []model.Entry) []model.Entry {
	out := make([]model.Entry, 0, len(entries))
	for _, e := range entries {
		if !e.Deleted {
			out = append(out, e)
		}
	}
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
