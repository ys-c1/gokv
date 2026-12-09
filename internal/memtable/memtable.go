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
	if t.bytes+len(key)+len(val) > t.limit {
		return model.ErrFull
	}
	cp := append([]byte(nil), val...)
	t.data[key] = cp
	delete(t.dead, key)
	t.bytes += len(key) + len(cp)
	return nil
}

// Delete 写墓碑。
func (t *Table) Delete(key string) {
	if old, ok := t.data[key]; ok {
		t.bytes -= len(key) + len(old)
		delete(t.data, key)
	}
	t.dead[key] = true
}

// Get 点查。
func (t *Table) Get(key string) ([]byte, error) {
	if t.dead[key] {
		return nil, model.ErrNotFound
	}
	v, ok := t.data[key]
	if !ok {
		return nil, model.ErrNotFound
	}
	return v, nil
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
