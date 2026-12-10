// Package index 是稀疏索引，按 key 定位块。
package index

import (
	"sort"

	"gokv/internal/model"
)

// Entry 是索引项。
type Entry struct {
	Key    string
	Offset int64
}

// Index 是稀疏索引。
type Index struct {
	entries []Entry
}

// Add 追加，key 必须递增。
func (ix *Index) Add(key string, off int64) error {
	if key == "" || off < 0 {
		return model.ErrBadOption
	}
	if n := len(ix.entries); n > 0 && key <= ix.entries[n-1].Key {
		return model.ErrBadOption
	}
	ix.entries = append(ix.entries, Entry{Key: key, Offset: off})
	return nil
}

// Find 返回不大于 key 的最后一项，用于块内继续查找。
func (ix *Index) Find(key string) (Entry, bool) {
	if len(ix.entries) == 0 {
		return Entry{}, false
	}
	i := sort.Search(len(ix.entries), func(i int) bool { return ix.entries[i].Key > key })
	if i == 0 {
		return Entry{}, false
	}
	return ix.entries[i-1], true
}

// Len 返回条目数。
func (ix *Index) Len() int { return len(ix.entries) }
