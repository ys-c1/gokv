// Package snapshot 管理快照与读视图钉住。
//
// Manager 可被多个 goroutine 并发调用；OldestLSN 等只读接口取读锁，
// 保证快照边界附近长期运行时计数不会出现撕裂读。
package snapshot

import (
	"sync"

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
	mu    sync.RWMutex
	next  int
	snaps map[int]*Snap
}

// New 建管理器。
func New() *Manager { return &Manager{snaps: map[int]*Snap{}} }

// Create 建快照。
func (m *Manager) Create(lsn int) (int, error) {
	if lsn < 0 {
		return 0, model.ErrBadOption
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.next++
	m.snaps[m.next] = &Snap{ID: m.next, LSN: lsn, Refs: 1}
	return m.next, nil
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

// Release 减少引用，归零后销毁。重复释放不会让计数变成负数。
func (m *Manager) Release(id int) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	s, ok := m.snaps[id]
	if !ok {
		return model.ErrNotFound
	}
	if s.Refs > 0 {
		s.Refs--
	}
	if s.Refs == 0 {
		delete(m.snaps, id)
	}
	return nil
}

// OldestLSN 返回仍然存活的最小位点，没有快照返回 -1。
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

// Count 返回快照数。
func (m *Manager) Count() int {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return len(m.snaps)
}
