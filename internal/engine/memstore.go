package engine

import (
	"sort"
	"sync"
)

// memEntry 是内存表中的一条记录。
type memEntry struct {
	val     []byte
	seq     uint64
	deleted bool
}

// memstore 是写时复制语义的有序键映射：点查 O(1)，快照时排序。
// 所有存储的值切片在写入后不再修改（put 时拷贝），因此读路径可无锁引用。
type memstore struct {
	mu    sync.RWMutex
	data  map[string]memEntry
	bytes int64
	limit int64
}

func newMemstore(limitBytes int) *memstore {
	if limitBytes <= 0 {
		limitBytes = DefaultMemtableBytes
	}
	return &memstore{
		data:  make(map[string]memEntry),
		limit: int64(limitBytes),
	}
}

// entryOverhead 是每条记录在记账中的固定开销（map 槽、字符串头、序号等）。
const entryOverhead = 40

func entryBytes(key string, e memEntry) int64 {
	return int64(len(key) + len(e.val) + entryOverhead)
}

func (m *memstore) put(key string, val []byte, deleted bool, seq uint64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if old, ok := m.data[key]; ok {
		m.bytes -= entryBytes(key, old)
	}
	e := memEntry{
		val:     append([]byte(nil), val...),
		seq:     seq,
		deleted: deleted,
	}
	m.data[key] = e
	m.bytes += entryBytes(key, e)
}

// get 返回值、是否存在、是否墓碑。
func (m *memstore) get(key string) (val []byte, ok bool, deleted bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	e, exists := m.data[key]
	if !exists {
		return nil, false, false
	}
	return e.val, true, e.deleted
}

func (m *memstore) full() bool {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.bytes >= m.limit
}

func (m *memstore) size() int64 {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.bytes
}

func (m *memstore) count() int {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return len(m.data)
}

// snapshot 返回按 key 升序的记录副本（值切片为不可变存储，直接引用）。
func (m *memstore) snapshot() []Record {
	m.mu.RLock()
	keys := make([]string, 0, len(m.data))
	for k := range m.data {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	out := make([]Record, 0, len(keys))
	for _, k := range keys {
		e := m.data[k]
		out = append(out, Record{Seq: e.seq, Key: k, Value: e.val, Deleted: e.deleted})
	}
	m.mu.RUnlock()
	return out
}
