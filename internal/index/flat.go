package index

import (
	"sort"

	"gokv/internal/model"
)

// FlatIndex 是重设计前的朴素稀疏索引：单个有序切片 + 二分查找。
//
// 它没有块页概念，90000 条时二分约 17 次内存比较，且所有键与条目
// 结构常驻；在“小块多层、每条目带额外载荷”的旧形态下会对应十余次
// 块读与数百 MB 常驻。保留它用于对照实验与 benchmark，达标实现见
// BlockTree 与并发增长型 Index。
type FlatIndex struct {
	entries []Entry
}

// Add 追加，key 必须递增。
func (f *FlatIndex) Add(key string, off int64) error {
	if key == "" || off < 0 {
		return model.ErrBadOption
	}
	if n := len(f.entries); n > 0 && key <= f.entries[n-1].Key {
		return model.ErrBadOption
	}
	f.entries = append(f.entries, Entry{Key: key, Offset: off})
	return nil
}

// Find 返回不大于 key 的最后一项，用于块内继续查找。
func (f *FlatIndex) Find(key string) (Entry, bool) {
	if len(f.entries) == 0 {
		return Entry{}, false
	}
	i := sort.Search(len(f.entries), func(i int) bool { return f.entries[i].Key > key })
	if i == 0 {
		return Entry{}, false
	}
	return f.entries[i-1], true
}

// Len 返回条目数。
func (f *FlatIndex) Len() int { return len(f.entries) }

// Entries 返回底层有序切片（只读用途；调用方不应修改）。
func (f *FlatIndex) Entries() []Entry { return f.entries }
