// Package versiongc 实现带钉住语义的多版本保留与回收。
//
// 策略：
//   - 钉住版本永不可回收（超保留数、内存紧张都不动它）；
//   - 非钉住版本只保留最近 Keep 个，其余列为候选；
//   - 仅当可回收比例达到 MinRatio 时才回收，避免抖动。比例口径为
//     可回收字节 / 非钉住版本总字节：钉住空间是永久基线，不进分母，
//     否则钉住占 60% 时全量口径的比例永远到不了 0.5；
//   - 常驻逻辑字节受 MemLimit 约束：写入超限先强制回收，仍不足则拒绝写入；
//   - 读视图（View）持有期间对应版本暂不回收，保证并发读写下读到一致快照。
//
// size 为逻辑计费字节，与负载的实际内存分配无关，便于用小负载模拟大磁盘。
package versiongc

import (
	"sync"

	"gokv/internal/model"
)

// Config 是回收策略配置。
type Config struct {
	Keep     int     // 非钉住版本保留数（最近 Keep 个），>=1
	MinRatio float64 // 触发回收的可回收比例下限，取值 [0,1]
	MemLimit int64   // 常驻内存上限（逻辑字节），>0
}

// Version 是一个不可变数据版本。
type Version struct {
	ID     int
	size   int64
	Pinned bool
	refs   int
	data   map[string][]byte
}

// Stats 是某一时刻的统计快照。
type Stats struct {
	Versions       int     // 当前版本数（含钉住）
	Pinned         int     // 其中钉住数
	DiskBytes      int64   // 全部版本累计逻辑字节（模拟磁盘占用）
	MemBytes       int64   // 常驻逻辑字节，本模型与 DiskBytes 一致
	Reclaimable    int64   // 按策略当前可回收字节
	ReclaimRatio   float64 // 可回收字节 / 非钉住总字节
	GCRuns         int     // 实际执行过的回收次数
	ReclaimedTotal int64   // 累计回收字节计数器
}

// Store 是并发安全的多版本存储。
type Store struct {
	mu        sync.RWMutex
	cfg       Config
	versions  []*Version // 按 ID 升序
	nextID    int
	bytes     int64 // 当前版本逻辑字节总量
	gcRuns    int
	reclaimed int64 // 累计回收字节
}

// New 建存储并校验配置。
func New(cfg Config) (*Store, error) {
	if cfg.Keep < 1 || cfg.MinRatio < 0 || cfg.MinRatio > 1 || cfg.MemLimit <= 0 {
		return nil, model.ErrBadOption
	}
	return &Store{cfg: cfg}, nil
}

// Append 写入一个新版本，返回版本 ID。data 会被拷贝，调用方之后修改不影响版本。
// 若加入后会超过 MemLimit，先强制回收一次；仍超限则返回 model.ErrFull 且不写入。
func (s *Store) Append(data map[string][]byte, size int64) (int, error) {
	if size < 0 {
		return 0, model.ErrBadOption
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.bytes+size > s.cfg.MemLimit {
		// 内存紧张：忽略比例门槛，能收的先收（钉住与被读视图钉住的除外）。
		s.gcLocked(true)
		if s.bytes+size > s.cfg.MemLimit {
			return 0, model.ErrFull
		}
	}

	s.nextID++
	copied := make(map[string][]byte, len(data))
	for k, v := range data {
		cp := make([]byte, len(v))
		copy(cp, v)
		copied[k] = cp
	}
	v := &Version{ID: s.nextID, size: size, data: copied}
	s.versions = append(s.versions, v)
	s.bytes += size
	return v.ID, nil
}

// Pin 钉住版本，幂等。
func (s *Store) Pin(id int) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	v := s.findLocked(id)
	if v == nil {
		return model.ErrNotFound
	}
	v.Pinned = true
	return nil
}

// Unpin 解除钉住，幂等。
func (s *Store) Unpin(id int) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	v := s.findLocked(id)
	if v == nil {
		return model.ErrNotFound
	}
	v.Pinned = false
	return nil
}

// IDs 返回当前所有版本 ID（升序）。
func (s *Store) IDs() []int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	ids := make([]int, len(s.versions))
	for i, v := range s.versions {
		ids[i] = v.ID
	}
	return ids
}

// Latest 返回最新版本 ID，没有版本返回 0。
func (s *Store) Latest() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if len(s.versions) == 0 {
		return 0
	}
	return s.versions[len(s.versions)-1].ID
}

// Count 返回当前版本数。
func (s *Store) Count() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.versions)
}

// MemBytes 返回常驻逻辑字节。
func (s *Store) MemBytes() int64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.bytes
}

// ReclaimedTotal 返回累计回收字节，用于并发回收计数校验。
func (s *Store) ReclaimedTotal() int64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.reclaimed
}

// Open 打开指定版本的一致读视图。视图 Close 前该版本不会被回收。
func (s *Store) Open(id int) (*View, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	v := s.findLocked(id)
	if v == nil {
		return nil, model.ErrNotFound
	}
	v.refs++
	return &View{store: s, ver: v}, nil
}

// Reclaimable 返回当前可回收字节与可回收比例（口径见包注释）。
func (s *Store) Reclaimable() (int64, float64) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	bytes, _, ratio := s.planLocked()
	return bytes, ratio
}

// GC 按策略回收。force=false 时比例未达 MinRatio 则空转；
// force=true 时忽略比例门槛（内存紧张路径使用）。返回本次释放字节数。
func (s *Store) GC(force bool) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.gcLocked(force)
}

// Stats 取统计快照。
func (s *Store) Stats() Stats {
	s.mu.RLock()
	defer s.mu.RUnlock()
	reclaim, _, ratio := s.planLocked()
	st := Stats{
		Versions:       len(s.versions),
		DiskBytes:      s.bytes,
		MemBytes:       s.bytes,
		Reclaimable:    reclaim,
		ReclaimRatio:   ratio,
		GCRuns:         s.gcRuns,
		ReclaimedTotal: s.reclaimed,
	}
	for _, v := range s.versions {
		if v.Pinned {
			st.Pinned++
		}
	}
	return st
}

func (s *Store) findLocked(id int) *Version {
	for _, v := range s.versions {
		if v.ID == id {
			return v
		}
	}
	return nil
}

// candidatesLocked 是回收口径的唯一事实来源：非钉住、无读视图引用、
// 且不属于最近 Keep 个非钉住版本。返回候选集合、可回收字节、非钉住总字节、比例。
func (s *Store) candidatesLocked() (map[*Version]bool, int64, int64, float64) {
	var unpinnedTotal int64
	unpinned := 0
	for _, v := range s.versions {
		if !v.Pinned {
			unpinnedTotal += v.size
			unpinned++
		}
	}
	if unpinned == 0 {
		return nil, 0, 0, 0
	}
	// 最近 Keep 个非钉住版本受保留数保护。
	keep := s.cfg.Keep
	if keep > unpinned {
		keep = unpinned
	}
	firstProtectedIdx := unpinned - keep

	drop := make(map[*Version]bool)
	var reclaimable int64
	idx := 0
	for _, v := range s.versions {
		if v.Pinned {
			continue
		}
		if idx < firstProtectedIdx && v.refs == 0 {
			drop[v] = true
			reclaimable += v.size
		}
		idx++
	}
	ratio := 0.0
	if unpinnedTotal > 0 {
		ratio = float64(reclaimable) / float64(unpinnedTotal)
	}
	return drop, reclaimable, unpinnedTotal, ratio
}

// planLocked 返回可回收字节、非钉住总字节、可回收比例。
func (s *Store) planLocked() (int64, int64, float64) {
	_, reclaimable, unpinnedTotal, ratio := s.candidatesLocked()
	return reclaimable, unpinnedTotal, ratio
}

func (s *Store) gcLocked(force bool) (int64, error) {
	drop, reclaimable, _, ratio := s.candidatesLocked()
	if reclaimable == 0 {
		return 0, nil
	}
	if !force && ratio < s.cfg.MinRatio {
		return 0, nil
	}

	// 分配新切片：不复用底层数组，避免被剔除版本的指针残留导致无法真正回收。
	out := make([]*Version, 0, len(s.versions)-len(drop))
	var freed int64
	for _, v := range s.versions {
		if drop[v] {
			freed += v.size
			continue
		}
		out = append(out, v)
	}
	s.versions = out
	s.bytes -= freed
	s.reclaimed += freed
	s.gcRuns++
	return freed, nil
}

// View 是一个版本的一致读视图。
type View struct {
	store  *Store
	ver    *Version
	closed bool
}

// ID 返回视图对应版本 ID。
func (v *View) ID() int { return v.ver.ID }

// Get 读取键值，返回值的副本，视图关闭后仍可安全使用。
func (v *View) Get(key string) ([]byte, bool) {
	val, ok := v.ver.data[key]
	if !ok {
		return nil, false
	}
	out := make([]byte, len(val))
	copy(out, val)
	return out, true
}

// Range 按映射遍历版本内容；回调返回 false 停止。值切片不可修改或长期持有。
func (v *View) Range(fn func(key string, val []byte) bool) {
	for k, val := range v.ver.data {
		if !fn(k, val) {
			return
		}
	}
}

// Close 释放视图，允许对应版本被回收；幂等。
func (v *View) Close() {
	v.store.mu.Lock()
	defer v.store.mu.Unlock()
	if v.closed {
		return
	}
	v.ver.refs--
	v.closed = true
}
