package engine

import (
	"sort"

	"gokv/internal/manifest"
)

func sortFileMetaByID(fs []*FileMeta) {
	sort.Slice(fs, func(i, j int) bool { return fs[i].ID < fs[j].ID })
}

func sortFileMetaByKey(fs []*FileMeta) {
	sort.Slice(fs, func(i, j int) bool { return fs[i].MinKey < fs[j].MinKey })
}

// flushEdit 构造一条 Flush 清单编辑（Flush 字段为指针）。
func flushEdit(m *FileMeta) manifest.Edit {
	fe := fileEdit(m)
	return manifest.Edit{Kind: manifest.KindFlush, Flush: &fe}
}

// rangesOverlap 判断两个有序键区间是否相交（闭区间）。
func rangesOverlap(a, b *FileMeta) bool {
	return a.MinKey <= b.MaxKey && b.MinKey <= a.MaxKey
}

// withCompact 返回提交一次整理后的新版本：移除 Inputs，加入 Outputs(L1)。
// 旧 Version 不可变，正在读的请求继续持有旧指针。
func (v *Version) withCompact(inputs []uint64, outputs []*FileMeta) *Version {
	remove := map[uint64]bool{}
	for _, id := range inputs {
		remove[id] = true
	}
	nv := &Version{}
	for _, f := range v.L0 {
		if !remove[f.ID] {
			nv.L0 = append(nv.L0, f)
		}
	}
	for _, f := range v.L1 {
		if !remove[f.ID] {
			nv.L1 = append(nv.L1, f)
		}
	}
	for _, o := range outputs {
		o.Level = 1
		nv.L1 = append(nv.L1, o)
	}
	sortFileMetaByKey(nv.L1)
	return nv
}
