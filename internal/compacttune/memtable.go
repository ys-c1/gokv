package compacttune

import (
	"sort"
	"sync"
)

// memTable 是带序列号的有序（快照时排序）内存表；同一 key 只保留最新记录。
// 字节统计按 key+value 计，作为 MemTableBytes 上限的依据。
type memTable struct {
	mu      sync.RWMutex
	records map[string]Record
	bytes   int64
}

func newMemTable() *memTable {
	return &memTable{records: make(map[string]Record)}
}

// apply 放入一条记录；序列号更旧的记录被忽略（恢复重放与表数据重叠时去重）。
func (m *memTable) apply(r Record) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if old, ok := m.records[r.Key]; ok && old.Seq >= r.Seq {
		return
	}
	if old, ok := m.records[r.Key]; ok {
		m.bytes -= int64(len(old.Key) + len(old.Value))
	}
	cp := Record{Seq: r.Seq, Key: r.Key, Deleted: r.Deleted}
	if !r.Deleted {
		cp.Value = append([]byte(nil), r.Value...)
	}
	m.records[r.Key] = cp
	m.bytes += int64(len(cp.Key) + len(cp.Value))
}

func (m *memTable) lookup(key string) (Record, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	r, ok := m.records[key]
	return r, ok
}

func (m *memTable) byteSize() int64 {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.bytes
}

func (m *memTable) len() int {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return len(m.records)
}

// sorted 返回按 key 升序的记录副本（value 已在 apply 时拷贝）。
func (m *memTable) sorted() []Record {
	m.mu.RLock()
	out := make([]Record, 0, len(m.records))
	for _, r := range m.records {
		out = append(out, r)
	}
	m.mu.RUnlock()
	sort.Slice(out, func(i, j int) bool { return out[i].Key < out[j].Key })
	return out
}
