// Package memtable 是有序内存表，支持写入、点查与区间扫描。
//
// 并发安全：所有公开方法都在同一把 RWMutex 下完成“改 map + 换切片”
// 的整组动作，读路径拿到的要么是完整旧值、要么是完整新值，不会读到
// 半个键值。Get/Scan 返回 value 的拷贝，调用方改写不会影响表内数据。
package memtable

import (
	"sort"
	"sync"

	"gokv/internal/model"
)

// Table 是内存表。
type Table struct {
	mu    sync.RWMutex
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
	cp := append([]byte(nil), val...) // 复制入参，调用方复用 buffer 不影响表内数据
	t.mu.Lock()
	defer t.mu.Unlock()
	if old, ok := t.data[key]; ok {
		t.bytes -= len(key) + len(old)
	}
	if t.bytes+len(key)+len(cp) > t.limit {
		// 回滚刚才的抵扣。
		if old, ok := t.data[key]; ok {
			t.bytes += len(key) + len(old)
		}
		return model.ErrFull
	}
	t.data[key] = cp
	delete(t.dead, key)
	t.bytes += len(key) + len(cp)
	return nil
}

// Delete 写墓碑。
func (t *Table) Delete(key string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if old, ok := t.data[key]; ok {
		t.bytes -= len(key) + len(old)
		delete(t.data, key)
	}
	t.dead[key] = true
}

// Get 点查，返回 value 的拷贝。
func (t *Table) Get(key string) ([]byte, error) {
	t.mu.RLock()
	defer t.mu.RUnlock()
	if t.dead[key] {
		return nil, model.ErrNotFound
	}
	v, ok := t.data[key]
	if !ok {
		return nil, model.ErrNotFound
	}
	return append([]byte(nil), v...), nil
}

// Scan 返回 [lo, hi) 内的键，按字典序；每条 value 都是拷贝。
func (t *Table) Scan(lo, hi string) []model.Entry {
	t.mu.RLock()
	defer t.mu.RUnlock()
	var keys []string
	for k := range t.data {
		if k >= lo && k < hi {
			keys = append(keys, k)
		}
	}
	sort.Strings(keys)
	out := make([]model.Entry, 0, len(keys))
	for _, k := range keys {
		out = append(out, model.Entry{Key: k, Value: append([]byte(nil), t.data[k]...)})
	}
	return out
}

// Len 返回键数；Bytes 返回占用字节。
func (t *Table) Len() int {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return len(t.data)
}

// Bytes 返回表内键值占用的字节数。
func (t *Table) Bytes() int {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.bytes
}
