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
// 失败时表内状态与字节计数保持原样，保证调用方可以按"未发生过写入"处理。
func (t *Table) Put(key string, val []byte) error {
	if key == "" {
		return model.ErrBadOption
	}
	old, existed := t.data[key]
	next := t.bytes
	if existed {
		next -= len(key) + len(old)
	}
	// 先在副本上做容量判断，任何失败路径都不改动实际状态。
	if next+len(key)+len(val) > t.limit {
		return model.ErrFull
	}
	cp := append([]byte(nil), val...)
	t.data[key] = cp
	delete(t.dead, key)
	t.bytes = next + len(key) + len(cp)
	return nil
}

// Delete 写墓碑，返回墓碑键数（不含活值键）。
func (t *Table) Delete(key string) {
	if key == "" {
		return
	}
	if old, ok := t.data[key]; ok {
		t.bytes -= len(key) + len(old)
		delete(t.data, key)
	}
	t.dead[key] = true
}

// Lookup 区分三种状态：命中返回值；墓碑返回 Deleted=true；
// 完全不存在返回 ErrNotFound。
func (t *Table) Lookup(key string) (val []byte, deleted bool, err error) {
	if t.dead[key] {
		return nil, true, nil
	}
	v, ok := t.data[key]
	if !ok {
		return nil, false, model.ErrNotFound
	}
	return v, false, nil
}

// Get 点查，墓碑与不存在都返回 ErrNotFound。
func (t *Table) Get(key string) ([]byte, error) {
	v, deleted, err := t.Lookup(key)
	if err != nil {
		return nil, err
	}
	if deleted {
		return nil, model.ErrNotFound
	}
	return v, nil
}

// Entries 按键序导出全部记录，含墓碑，供 flush 使用。
func (t *Table) Entries() []model.Entry {
	keys := make([]string, 0, len(t.data)+len(t.dead))
	for k := range t.data {
		keys = append(keys, k)
	}
	for k := range t.dead {
		if _, ok := t.data[k]; !ok {
			keys = append(keys, k)
		}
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

// Scan 返回 [lo, hi) 内的活值键，按字典序。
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

// Len 返回活值键数；Bytes 返回活值占用字节。
func (t *Table) Len() int { return len(t.data) }

// Tombstones 返回墓碑键数，用于估算 flush 需求。
func (t *Table) Tombstones() int { return len(t.dead) }

// Bytes 返回活值占用字节。
func (t *Table) Bytes() int { return t.bytes }
