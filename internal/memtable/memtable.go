// Package memtable 是有序内存表，支持写入、点查与区间扫描。
package memtable

import (
	"sort"

	"gokv/internal/model"
)

// Table 是内存表。
type Table struct {
	data  map[string][]byte
	dead  map[string]bool
	limit int
	bytes int
}

// New 建表，limit 为字节上限。
func New(limit int) *Table {
	return &Table{data: map[string][]byte{}, dead: map[string]bool{}, limit: limit}
}

// Put 写入，超限返回 ErrFull。
func (t *Table) Put(key string, val []byte) error {
	if key == "" {
		return model.ErrBadOption
	}
	if old, ok := t.data[key]; ok {
		t.bytes -= len(key) + len(old)
	}
	if t.dead[key] {
		t.bytes -= len(key) + 1
		delete(t.dead, key)
	}
	if t.bytes+len(key)+len(val) > t.limit {
		return model.ErrFull
	}
	cp := append([]byte(nil), val...)
	t.data[key] = cp
	t.bytes += len(key) + len(cp)
	return nil
}

// Delete 写墓碑。墓碑也计入字节，保证纯删除负载同样触发落盘。
func (t *Table) Delete(key string) {
	if old, ok := t.data[key]; ok {
		t.bytes -= len(key) + len(old)
		delete(t.data, key)
	}
	if !t.dead[key] {
		t.dead[key] = true
		t.bytes += len(key) + 1
	}
}

// Get 点查。
func (t *Table) Get(key string) ([]byte, error) {
	v, deleted, found := t.Lookup(key)
	if !found || deleted {
		return nil, model.ErrNotFound
	}
	return v, nil
}

// Lookup 点查并区分三种状态：存在、墓碑、不存在。
func (t *Table) Lookup(key string) (val []byte, deleted, found bool) {
	if t.dead[key] {
		return nil, true, true
	}
	v, ok := t.data[key]
	if !ok {
		return nil, false, false
	}
	return v, false, true
}

// Snapshot 返回全部条目（含墓碑），按 key 排序，用于落盘。
func (t *Table) Snapshot() []model.Entry {
	keys := make([]string, 0, len(t.data)+len(t.dead))
	for k := range t.data {
		keys = append(keys, k)
	}
	for k := range t.dead {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	out := make([]model.Entry, 0, len(keys))
	for _, k := range keys {
		if t.dead[k] {
			out = append(out, model.Entry{Key: k, Deleted: true})
		} else {
			out = append(out, model.Entry{Key: k, Value: t.data[k]})
		}
	}
	return out
}

// Scan 返回 [lo, hi) 内的键，按字典序。
func (t *Table) Scan(lo, hi string) []model.Entry {
	var keys []string
	for k := range t.data {
		if k >= lo && k < hi {
			keys = append(keys, k)
		}
	}
	sort.Strings(keys)
	out := make([]model.Entry, 0, len(keys))
	for _, k := range keys {
		out = append(out, model.Entry{Key: k, Value: t.data[k]})
	}
	return out
}

// Len 返回键数；Bytes 返回占用字节。
func (t *Table) Len() int   { return len(t.data) }
func (t *Table) Bytes() int { return t.bytes }
