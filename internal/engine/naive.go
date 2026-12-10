package engine

import (
	"os"
	"time"

	"gokv/internal/compact"
	"gokv/internal/model"
	"gokv/internal/sstable"
)

// NaiveWriteLegacySST 用骨架自带的 v1 Writer 写一个有序 SST（整表内存缓冲、
// 逐条多次 Write），用于构造“修复前”形态的基线数据。
func NaiveWriteLegacySST(path string, entries []model.Entry) error {
	w := sstable.NewWriter(path)
	for _, e := range entries {
		if err := w.Add(e.Key, e.Value); err != nil {
			return err
		}
	}
	return w.Finish()
}

// NaiveCompact 复现修复前的后台整理路径：
//  1. 每个输入用 legacy Reader 整文件 ReadFile 入内存；
//  2. compact.Merge 用 map 全量去重 + 全量排序；
//  3. legacy Writer 内存缓冲后逐条字段写出（多次系统调用）并 Sync。
//
// 返回整理耗时与输出文件字节数，作为“原来的整理总耗时”基线。
func NaiveCompact(inputPaths []string, outPath string) (time.Duration, int64, error) {
	start := time.Now()
	inputs := make([][]model.Entry, 0, len(inputPaths))
	for _, p := range inputPaths {
		r, err := sstable.Open(p)
		if err != nil {
			return time.Since(start), 0, err
		}
		inputs = append(inputs, r.Entries())
	}
	merged := compact.Merge(inputs)
	w := sstable.NewWriter(outPath)
	for _, e := range merged {
		if err := w.Add(e.Key, e.Value); err != nil {
			return time.Since(start), 0, err
		}
	}
	if err := w.Finish(); err != nil {
		return time.Since(start), 0, err
	}
	st, err := os.Stat(outPath)
	if err != nil {
		return time.Since(start), 0, err
	}
	return time.Since(start), st.Size(), nil
}
