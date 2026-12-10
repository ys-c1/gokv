// Package snapshot 管理快照与读视图钉住。
//
// Manager 是快照注册表：每个快照在创建时记录一个提交位点 LSN，
// 并以引用计数管理生命周期，所有方法并发安全。
//
// 在注册表之上，store.go 提供带快照隔离的版本化键值存储 Store：
// 快照创建只是一次 O(1) 的位点登记，不复制任何数据；读按快照固定的
// LSN 取该键不超过该位点的最新版本，因此同一快照内重复读必然一致。
// GC 依据所有存活快照的位点回收不可见旧版本，使占用只与存活快照数
// 和活跃数据量相关，而不随累计写入量线性增长。
package snapshot

import (
	"sort"
	"sync"
	"sync/atomic"

	"gokv/internal/model"
)

// Snap 是一次快照。
type Snap struct {
	ID   int
	LSN  int
	Refs int
}

// Manager 管理快照。
type Manager struct {
	mu       sync.RWMutex
	next     int
	snaps    map[int]*Snap
	creates  atomic.Int64
	releases atomic.Int64
}

// New 建管理器。
func New() *Manager { return &Manager{snaps: make(map[int]*Snap)} }

// Create 建快照，返回快照 ID。lsn 是该快照固定的可见提交位点，
// 允许调用方（例如存储引擎）传入当前已提交的最大 LSN。
func (m *Manager) Create(lsn int) (int, error) {
	if lsn < 0 {
		return 0, model.ErrBadOption
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.next++
	id := m.next
	m.snaps[id] = &Snap{ID: id, LSN: lsn, Refs: 1}
	m.creates.Add(1)
	return id, nil
}

// Pin 增加引用。
func (m *Manager) Pin(id int) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	s, ok := m.snaps[id]
	if !ok {
		return model.ErrNotFound
	}
	s.Refs++
	return nil
}

// Release 减少引用，归零后销毁。
// 对不存在或已销毁的 ID 返回 model.ErrNotFound：重复释放不会把
// 引用计数减成负数，也不会误删别的快照。
func (m *Manager) Release(id int) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	s, ok := m.snaps[id]
	if !ok {
		return model.ErrNotFound
	}
	s.Refs--
	m.releases.Add(1)
	if s.Refs <= 0 {
		delete(m.snaps, id)
	}
	return nil
}

// OldestLSN 返回仍然存活的最小位点，没有快照返回 -1。
// 它是版本回收的最老水位：早于该水位边界的旧版本才可能被回收。
func (m *Manager) OldestLSN() int {
	m.mu.RLock()
	defer m.mu.RUnlock()
	oldest := -1
	for _, s := range m.snaps {
		if oldest < 0 || s.LSN < oldest {
			oldest = s.LSN
		}
	}
	return oldest
}

// LSNs 返回所有存活快照位点的升序副本（可能有重复，对应同位点的多个快照）。
// GC 据此为每个键计算每个快照的边界版本。
func (m *Manager) LSNs() []int {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if len(m.snaps) == 0 {
		return nil
	}
	out := make([]int, 0, len(m.snaps))
	for _, s := range m.snaps {
		out = append(out, s.LSN)
	}
	sort.Ints(out)
	return out
}

// Count 返回快照数。
func (m *Manager) Count() int {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return len(m.snaps)
}

// Counters 返回累计 Create 次数与成功 Release 次数，供长期运行的
// 并发配平检查使用。
func (m *Manager) Counters() (creates, releases int64) {
	return m.creates.Load(), m.releases.Load()
}
