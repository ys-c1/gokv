package engine

import (
	"sort"

	"gokv/internal/model"
)

// Scan 返回 [lo, hi) 区间内的最新值（墓碑被剔除），按 key 字典序。
// 数据量较大时调用方应自行限制范围；该方法用于管理与测试。
func (s *Store) Scan(lo, hi string) ([]model.Entry, error) {
	s.memLock.RLock()
	active := s.active
	imm := make([]*immTable, len(s.imm))
	copy(imm, s.imm)
	var activeEntries []model.Entry
	if active != nil {
		activeEntries = active.Entries() // map 遍历必须在 RLock 内
	}
	s.memLock.RUnlock()

	v := s.cur.Load()
	if v == nil {
		return nil, model.ErrClosed
	}
	v.retainSnap()
	defer v.releaseSnap()

	// 按“旧 → 新”的顺序遍历，后写入的覆盖先写入的：
	// 深层 SST → L0（FID 升序）→ 冻结表（入队顺序）→ 活跃表。
	latest := map[string]model.Entry{}
	consider := func(e model.Entry) {
		if e.Key < lo || e.Key >= hi {
			return
		}
		latest[e.Key] = e
	}

	for li := len(v.levels) - 1; li >= 0; li-- {
		fs := v.levels[li]
		if li == 0 {
			// L0 存储为 FID 降序（新→旧），遍历归并时反转为旧→新。
			for i := len(fs) - 1; i >= 0; i-- {
				if err := scanFile(fs[i], consider); err != nil {
					return nil, err
				}
			}
		} else {
			for _, f := range fs {
				if err := scanFile(f, consider); err != nil {
					return nil, err
				}
			}
		}
	}
	for _, fm := range imm { // imm[0] 最早冻结
		for _, e := range fm.table.Entries() {
			consider(e)
		}
	}
	for _, e := range activeEntries {
		consider(e)
	}

	out := make([]model.Entry, 0, len(latest))
	for _, e := range latest {
		if e.Deleted {
			continue
		}
		out = append(out, e)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Key < out[j].Key })
	return out, nil
}

func scanFile(f *File, consider func(model.Entry)) error {
	it := f.r.NewIterator()
	for it.Next() {
		e := it.Entry()
		consider(model.Entry{Key: e.Key, Value: e.Value, Deleted: e.Deleted})
	}
	return it.Err()
}
