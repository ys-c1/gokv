package engine

import (
	"sort"
)

// FileMeta 是一个 SST 文件在版本中的元数据（也是清单 Outputs 的内容）。
type FileMeta struct {
	ID      uint64 `json:"id"`
	Level   int    `json:"level"`
	Name    string `json:"name"`
	MinKey  string `json:"min_key"`
	MaxKey  string `json:"max_key"`
	Records uint64 `json:"records"`
	Bytes   int64  `json:"bytes"`
	MaxSeq  uint64 `json:"max_seq"`
}

// Version 是某一时刻的分层文件集合。Levels[0] 为 L0（文件间键区间可重叠，
// 按 ID/到达顺序从旧到新）；Levels[l]（l>=1）内文件键区间互不重叠且按
// MinKey 排序，因此点查每层至多二分定位一个文件。
type Version struct {
	Levels [][]*FileMeta
}

// NewVersion 创建有 maxLevels 个层槽（L0..LmaxLevels-1）的空版本。
func NewVersion(maxLevels int) *Version {
	if maxLevels < 2 {
		maxLevels = 8
	}
	return &Version{Levels: make([][]*FileMeta, maxLevels)}
}

// Depth 返回层槽总数（题目边界为 8）。
func (v *Version) Depth() int { return len(v.Levels) }

// MaxOccupiedLevel 返回有文件的最高层下标；全空返回 -1。
func (v *Version) MaxOccupiedLevel() int {
	for l := len(v.Levels) - 1; l >= 0; l-- {
		if len(v.Levels[l]) > 0 {
			return l
		}
	}
	return -1
}

// LevelBytes 返回某层文件总字节。
func (v *Version) LevelBytes(l int) int64 {
	if l < 0 || l >= len(v.Levels) {
		return 0
	}
	var total int64
	for _, f := range v.Levels[l] {
		total += f.Bytes
	}
	return total
}

// AllFiles 按 L0→最深、层内顺序返回全部文件元数据。
func (v *Version) AllFiles() []*FileMeta {
	var out []*FileMeta
	for l := range v.Levels {
		out = append(out, v.Levels[l]...)
	}
	return out
}

func cloneLevels(in [][]*FileMeta) [][]*FileMeta {
	out := make([][]*FileMeta, len(in))
	for l := range in {
		out[l] = append([]*FileMeta(nil), in[l]...)
	}
	return out
}

// WithFlush 返回追加一个 L0 文件后的新版本。
func (v *Version) WithFlush(f *FileMeta) *Version {
	nv := &Version{Levels: cloneLevels(v.Levels)}
	m := *f
	nv.Levels[0] = append(nv.Levels[0], &m)
	return nv
}

// WithCompact 返回整理后的新版本：删除 inputs 中的全部文件 ID，
// 把 outputs 放入 outLevel（L>=1 时按 MinKey 有序插入）。
func (v *Version) WithCompact(inputs []uint64, outputs []*FileMeta, outLevel int) *Version {
	nv := &Version{Levels: cloneLevels(v.Levels)}
	if outLevel < 0 || outLevel >= len(nv.Levels) {
		outLevel = len(nv.Levels) - 1
	}
	remove := make(map[uint64]bool, len(inputs))
	for _, id := range inputs {
		remove[id] = true
	}
	for l := range nv.Levels {
		kept := nv.Levels[l][:0]
		for _, f := range nv.Levels[l] {
			if !remove[f.ID] {
				kept = append(kept, f)
			}
		}
		nv.Levels[l] = kept
	}
	for _, o := range outputs {
		m := *o
		m.Level = outLevel
		if outLevel == 0 {
			nv.Levels[0] = append(nv.Levels[0], &m)
			continue
		}
		nv.Levels[outLevel] = insertSorted(nv.Levels[outLevel], &m)
	}
	return nv
}

// insertSorted 把 f 按 MinKey 插入有序层；区间不应重叠（整理不变量）。
func insertSorted(level []*FileMeta, f *FileMeta) []*FileMeta {
	pos := sort.Search(len(level), func(i int) bool { return level[i].MinKey >= f.MinKey })
	level = append(level, nil)
	copy(level[pos+1:], level[pos:])
	level[pos] = f
	return level
}

// applyEdits 按清单顺序重建版本。
func applyEdits(edits []Edit, maxLevels int) *Version {
	v := NewVersion(maxLevels)
	for _, e := range edits {
		switch e.Kind {
		case KindFlush:
			for i := range e.Outputs {
				f := e.Outputs[i]
				if f.Level != 0 {
					f.Level = 0
				}
				v = v.WithFlush(&f)
			}
		case KindCompact:
			outs := make([]*FileMeta, len(e.Outputs))
			for i := range e.Outputs {
				f := e.Outputs[i]
				outs[i] = &f
			}
			v = v.WithCompact(e.Inputs, outs, e.OutLevel)
		}
	}
	return v
}

// LevelStat 是一层的指标快照。
type LevelStat struct {
	Level int   `json:"level"`
	Files int   `json:"files"`
	Bytes int64 `json:"bytes"`
}

// Snapshot 是引擎指标快照。
type Snapshot struct {
	Reads           int64       `json:"reads"`
	ReadErrors      int64       `json:"read_errors"`
	Writes          int64       `json:"writes"`
	WALBytes        int64       `json:"wal_bytes"`
	Flushes         int64       `json:"flushes"`
	Compactions     int64       `json:"compactions"`
	CompactBytes    int64       `json:"compact_bytes"`
	CompactInputs   int64       `json:"compact_inputs"`
	SelectSwitches  int64       `json:"select_switches"`
	SelectDecisions int64       `json:"select_decisions"`
	Depth           int         `json:"depth"`
	MaxOccupied     int         `json:"max_occupied_level"`
	Levels          []LevelStat `json:"levels"`
	ReadP99Ns       int64       `json:"read_p99_ns"`
	CacheBytes      int64       `json:"cache_bytes"`
	MemtableBytes   int64       `json:"memtable_bytes"`
}
