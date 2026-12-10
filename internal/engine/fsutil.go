package engine

import (
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
)

// sstName 返回文件 ID 对应的正式 SST 文件名。
func sstName(id uint64) string { return strconv.FormatUint(id, 10) + ".sst" }

// tmpName 返回整理/刷盘期间的临时文件名。
func tmpName(id uint64) string { return strconv.FormatUint(id, 10) + ".sst.tmp" }

// syncDir fsync 目录，保证 rename 持久化。
func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

// parseSSTName 解析 "123.sst" / "123.sst.tmp" 中的 ID。
func parseSSTName(name string) (uint64, bool) {
	name = strings.TrimSuffix(name, ".tmp")
	name = strings.TrimSuffix(name, ".sst")
	id, err := strconv.ParseUint(name, 10, 64)
	if err != nil {
		return 0, false
	}
	return id, true
}

// scanMaxID 扫描目录下所有 SST（含 tmp）的最大文件 ID，作为 nextID 起点，
// 避免崩溃残留与新文件撞 ID。
func scanMaxID(dir string) uint64 {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return 0
	}
	var max uint64
	for _, e := range entries {
		name := e.Name()
		if strings.HasSuffix(name, ".sst") || strings.HasSuffix(name, ".sst.tmp") {
			if id, ok := parseSSTName(name); ok && id > max {
				max = id
			}
		}
	}
	return max
}

// gcOrphans 清理：
//   - 所有 *.sst.tmp 残留（写出中崩溃）；
//   - 未被清单引用的 *.sst（rename 后、清单提交前崩溃的孤儿）。
//
// 返回删除的文件数。
func gcOrphans(dir string, referenced map[uint64]bool) (int, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		if os.IsNotExist(err) {
			return 0, nil
		}
		return 0, err
	}
	removed := 0
	for _, e := range entries {
		name := e.Name()
		path := filepath.Join(dir, name)
		if strings.HasSuffix(name, ".sst.tmp") {
			if err := os.Remove(path); err == nil {
				removed++
			}
			continue
		}
		if strings.HasSuffix(name, ".sst") {
			id, ok := parseSSTName(name)
			if ok && !referenced[id] {
				if err := os.Remove(path); err == nil {
					removed++
				}
			}
		}
	}
	return removed, nil
}

// rangesOverlap 判断两个闭区间 [amin,amax] 与 [bmin,bmax] 是否相交。
func rangesOverlap(aMin, aMax, bMin, bMax string) bool {
	return aMin <= bMax && bMin <= aMax
}

// rangeOf 返回一组文件键区间的并集上下界（文件按 key 有序不做要求）。
func rangeOf(fs []*FileMeta) (lo, hi string) {
	for i, f := range fs {
		if i == 0 || f.MinKey < lo {
			lo = f.MinKey
		}
		if i == 0 || f.MaxKey > hi {
			hi = f.MaxKey
		}
	}
	return lo, hi
}

// sortMetasByID 按 ID 升序（清单/测试稳定输出用）。
func sortMetasByID(fs []*FileMeta) {
	sort.Slice(fs, func(i, j int) bool { return fs[i].ID < fs[j].ID })
}
