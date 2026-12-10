package engine

import "sort"

// version 是一个键的某个版本。val 只在删除时为 nil。
type version struct {
	lsn uint64
	del bool
	val []byte
}

func (v version) size(key string) int {
	return len(key) + len(v.val) + 24
}

// memEntry 是内存表中的一项，versions 按 lsn 递增。
type memEntry struct {
	key  string
	vers []version
}

// memTable 是可变内存表。所有方法都要求调用方持有 DB.mu（写锁）。
type memTable struct {
	data  map[string]*memEntry
	bytes int
}

func newMemTable() *memTable {
	return &memTable{data: make(map[string]*memEntry)}
}

func (m *memTable) len() int { return len(m.data) }

// put 追加一个版本。同一 lsn 重复写入会被忽略，保证恢复重放幂等。
func (m *memTable) put(key string, v version) {
	e := m.data[key]
	if e == nil {
		e = &memEntry{key: key}
		m.data[key] = e
	}
	if n := len(e.vers); n > 0 && e.vers[n-1].lsn == v.lsn {
		return
	}
	e.vers = append(e.vers, v)
	m.bytes += v.size(key)
}

// get 返回 lsn<=maxLSN 的最新版本。
func (m *memTable) get(key string, maxLSN uint64) (version, bool) {
	e := m.data[key]
	if e == nil {
		return version{}, false
	}
	return latestAtOrBelow(e.vers, maxLSN)
}

func latestAtOrBelow(vs []version, maxLSN uint64) (version, bool) {
	for i := len(vs) - 1; i >= 0; i-- {
		if vs[i].lsn <= maxLSN {
			return vs[i], true
		}
	}
	return version{}, false
}

// sortedEntries 返回按键有序的条目副本。副本与底层版本切片共享值内存，
// 但调用方之后只能读，不能修改。
func (m *memTable) sortedEntries() []memEntry {
	out := make([]memEntry, 0, len(m.data))
	for _, e := range m.data {
		out = append(out, memEntry{key: e.key, vers: e.vers})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].key < out[j].key })
	return out
}

// memSnapshot 是某一时刻内存表的不可变视图，供快照读与导出使用。
type memSnapshot struct {
	entries []memEntry
}

func newMemSnapshot(m *memTable) *memSnapshot {
	return &memSnapshot{entries: m.sortedEntries()}
}

func (s *memSnapshot) get(key string, maxLSN uint64) (version, bool) {
	i := sort.Search(len(s.entries), func(i int) bool { return s.entries[i].key >= key })
	if i >= len(s.entries) || s.entries[i].key != key {
		return version{}, false
	}
	return latestAtOrBelow(s.entries[i].vers, maxLSN)
}

func (s *memSnapshot) len() int { return len(s.entries) }
