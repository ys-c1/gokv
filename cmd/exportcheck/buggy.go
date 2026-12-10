package main

import (
	"sort"

	"gokv/internal/engine"
)

// buggyExport 复现原事故的导出实现：
//   - 把所有键物化到内存再排序（内存随数据量线性增长）；
//   - 遍历时用“当前读”拼出键集，再逐个读当前值写入（与导出开始时的位点无关）。
//
// 当导出过程中有并发写入时，早期读到的键集和后期读到的值来自不同时刻，
// 于是出现与“同时刻读到的值”不一致的记录。
func buggyExport(db *engine.DB, orc *oracle, path string, rep *report, fail func(string, ...any)) error {
	startLSN := db.LatestLSN()
	// 1. 枚举键：逐个点查所有可能的键，物化到内存。
	keys := make([]string, 0, rep.Keys)
	for i := 0; i < rep.Keys; i++ {
		keys = append(keys, keyOf(i))
	}
	// 2. 排序（复现骨架的插入排序：小规模即可暴露数量级问题）。
	sort.Strings(keys)

	// 3. 物化“当前值”并写出。并发写入使不同键读到不同时刻的值。
	w, err := engine.CreateExportWriter(path)
	if err != nil {
		return err
	}
	type pair struct {
		k string
		v []byte
	}
	pairs := make([]pair, 0, len(keys))
	for _, k := range keys {
		v, err := db.Get(k)
		if err != nil {
			continue
		}
		pairs = append(pairs, pair{k: k, v: append([]byte(nil), v...)})
	}
	for _, p := range pairs {
		if err := w.Add(p.k, p.v); err != nil {
			return err
		}
	}
	if err := w.Finish(); err != nil {
		return err
	}
	rep.ExportRecords = len(pairs)
	rep.ExportLSN = startLSN
	rep.LiveAtLSN = 0
	rep.ExportMB = 0

	// 4. 以“导出开始时声称的位点”核对：这正是事故里被比较的口径。
	rep.LiveAtLSN = orc.countAt(startLSN)
	mism, extra, missing := 0, 0, 0
	seen := make(map[string]bool, len(pairs))
	for _, p := range pairs {
		seen[p.k] = true
		want, ok := orc.at(p.k, startLSN)
		if !ok || want.del {
			extra++
			continue
		}
		if hashVal(p.v) != want.hash {
			mism++
		}
	}
	for i := 0; i < rep.Keys; i++ {
		k := keyOf(i)
		if !seen[k] {
			if lv, ok := orc.at(k, startLSN); ok && !lv.del {
				missing++
			}
		}
	}
	rep.Mismatches, rep.Extra, rep.Missing = mism, extra, missing
	rep.TombstonesOut = extra
	if mism > 0 {
		fail("位点 %d 处有 %d 条记录不一致（导出期间值被改写）", startLSN, mism)
	}
	if missing > 0 {
		fail("位点 %d 处有 %d 条记录丢失", startLSN, missing)
	}
	if extra > 0 {
		fail("位点 %d 处有 %d 条记录本不可见却被导出", startLSN, extra)
	}
	return nil
}
