package snapshot

import (
	"sort"
	"sync"

	"gokv/internal/model"
)

// Version 是某个键在一个提交位点上的不可变版本。
// Value 为该版本自有的字节副本；Deleted 为 true 时表示墓碑。
type Version struct {
	LSN     int
	Value   []byte
	Deleted bool
}

// View 是一次快照的只读视图。
//
// 视图在创建时固定一个 LSN，之后所有 Get 都只读取该键 LSN 不超过
// view.lsn 的最新版本。写入与 GC 都不会改变已保留版本的内容，因此
// 同一视图内对同一键的任意次读取结果必然完全一致（可重复读）。
//
// View 持有底层 Manager 的一个引用，其生命周期内对应快照始终存活，
// GC 不会回收该视图仍可能读到的版本。用完必须调用 Release。
type View struct {
	store *Store
	id    int
	lsn   int
	once  sync.Once
}

// ID 返回底层快照 ID。
func (v *View) ID() int { return v.id }

// LSN 返回视图固定的可见提交位点。
func (v *View) LSN() int { return v.lsn }

// Get 在视图内读取键：返回的 value 是独立副本，调用方可安全持有或修改。
// 键在该快照位点不存在（或该位点之前已被删除）时返回 model.ErrNotFound。
func (v *View) Get(key string) ([]byte, error) {
	return v.store.getAt(v.lsn, key)
}

// Release 释放视图持有的快照引用，并触发一次全量回收。
// 重复调用安全：只有第一次生效，后续返回 nil。
func (v *View) Release() error {
	var err error
	v.once.Do(func() {
		err = v.store.mgr.Release(v.id)
		if err == nil {
			_ = v.store.GC()
		}
	})
	return err
}

// Store 是带快照隔离的版本化键值存储。
//
// 每次 Put/Delete 在同一把写锁内分配单调递增的 LSN 并追加一个不可变
// 版本；Snapshot 在同一把锁内读取当前 LSN 并向 Manager 登记快照，
// 因而“快照位点”与“已提交版本”之间没有空隙：快照要么看到某次提交
// 之前的状态，要么看到该次提交之后的状态，不会读到半提交或被 GC
// 提前删掉的版本。
//
// 空间回收是精确的：GC 对每个键只保留当前最新版本，以及每个存活快照
// 位点对应的边界版本（该键 LSN <= 快照位点的最新版本）。挂着 S 个
// 快照时，每个键至多保留 S+1 个版本，占用与累计写入量无关。
type Store struct {
	mu  sync.RWMutex
	mgr *Manager

	lsn    int
	chains map[string][]Version // 每个键的版本链，按 LSN 升序

	// 占用核算（单位字节，口径为保留版本的 len(key)+len(value)）。
	diskBytes       int64 // 所有保留版本的逻辑占用（模拟磁盘上的版本数据）
	liveBytes       int64 // 当前最新可见值的占用（墓碑不计值）
	reclaimBytes    int64 // GC 累计回收的字节数
	reclaimVersions int64 // GC 累计回收的版本数
}

// NewStore 建一个空的版本化存储。
func NewStore() *Store {
	return &Store{
		mgr:    New(),
		chains: make(map[string][]Version),
	}
}

// Manager 返回底层快照注册表，可用于直接 Pin/Count/Counters。
func (s *Store) Manager() *Manager { return s.mgr }

// Put 提交键的一个新版本，返回该版本的提交 LSN。
// 入参 value 会被复制，调用方在返回后复用或修改原切片不影响存储。
func (s *Store) Put(key string, value []byte) (int, error) {
	if key == "" {
		return 0, model.ErrBadOption
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	s.lsn++
	lsn := s.lsn
	cp := append([]byte(nil), value...)
	s.appendLocked(key, Version{LSN: lsn, Value: cp})
	s.diskBytes += int64(len(key) + len(cp))

	// 写入后立即按当前存活快照剪枝该键链，保证热键的版本深度有界。
	s.pruneKeyLocked(key)
	return lsn, nil
}

// Delete 提交一个墓碑版本，返回墓碑的提交 LSN。
func (s *Store) Delete(key string) (int, error) {
	if key == "" {
		return 0, model.ErrBadOption
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	s.lsn++
	lsn := s.lsn
	s.appendLocked(key, Version{LSN: lsn, Deleted: true})
	s.diskBytes += int64(len(key))

	s.pruneKeyLocked(key)
	return lsn, nil
}

// Get 读取当前最新已提交值（不受快照约束）。
func (s *Store) Get(key string) ([]byte, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	ch := s.chains[key]
	if len(ch) == 0 {
		return nil, model.ErrNotFound
	}
	head := ch[len(ch)-1]
	if head.Deleted {
		return nil, model.ErrNotFound
	}
	return append([]byte(nil), head.Value...), nil
}

// Snapshot 在当前已提交位点创建快照视图。
//
// 耗时只包含一次锁获取、一次位点读取和一次 map 插入，O(1)，
// 与数据量和快照数量无关，不复制任何版本。
func (s *Store) Snapshot() (*View, error) {
	// 与 Put/Delete 共用写锁临界区：位点读取与快照登记必须原子地
	// 落在两次提交之间，否则并发提交后的即时 GC 可能删掉该位点所需版本。
	s.mu.Lock()
	lsn := s.lsn
	id, err := s.mgr.Create(lsn)
	s.mu.Unlock()
	if err != nil {
		return nil, err
	}
	return &View{store: s, id: id, lsn: lsn}, nil
}

// GC 按当前所有存活快照的位点回收不可见旧版本，返回本次回收的字节数。
// 通常无需手动调用：每次写入会剪枝对应键，每个 View.Release 会触发
// 一次全量 GC；导出以便验收与运维主动回收。
func (s *Store) GC() int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.gcLocked()
}

// DiskBytes 返回当前保留版本的逻辑占用字节数。
func (s *Store) DiskBytes() int64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.diskBytes
}

// LiveBytes 返回当前最新可见数据的占用字节数（活跃数据集大小）。
func (s *Store) LiveBytes() int64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.liveBytes
}

// RetainedVersions 返回当前保留的版本总数（所有键链长度之和）。
func (s *Store) RetainedVersions() int64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	var n int64
	for _, ch := range s.chains {
		n += int64(len(ch))
	}
	return n
}

// ReclaimedBytes 返回 GC 累计回收的字节数。
func (s *Store) ReclaimedBytes() int64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.reclaimBytes
}

// ReclaimedVersions 返回 GC 累计回收的版本数。
func (s *Store) ReclaimedVersions() int64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.reclaimVersions
}

// SnapshotCount 返回存活快照（视图）数。
func (s *Store) SnapshotCount() int { return s.mgr.Count() }

// getAt 是视图读路径：在版本链上二分找到 LSN <= at 的最新版本。
func (s *Store) getAt(at int, key string) ([]byte, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	ch := s.chains[key]
	// sort.Search 返回第一个 LSN > at 的下标，其前一个即目标版本。
	i := sort.Search(len(ch), func(i int) bool { return ch[i].LSN > at }) - 1
	if i < 0 {
		return nil, model.ErrNotFound
	}
	v := ch[i]
	if v.Deleted {
		return nil, model.ErrNotFound
	}
	return append([]byte(nil), v.Value...), nil
}

// appendLocked 追加新版本并维护活跃数据核算。调用方持写锁。
func (s *Store) appendLocked(key string, nv Version) {
	ch := s.chains[key]
	if n := len(ch); n > 0 {
		if old := ch[n-1]; !old.Deleted {
			s.liveBytes -= int64(len(key) + len(old.Value))
		}
	}
	if !nv.Deleted {
		s.liveBytes += int64(len(key) + len(nv.Value))
	}
	s.chains[key] = append(ch, nv)
}

// pruneKeyLocked 用当前存活快照位点剪枝单个键的版本链。调用方持写锁。
func (s *Store) pruneKeyLocked(key string) {
	ch := s.chains[key]
	if len(ch) <= 1 {
		return
	}
	lsns := s.mgr.LSNs()
	kept, freed, removed := pruneChain(key, ch, lsns)
	if removed == 0 {
		return
	}
	s.chains[key] = kept
	s.diskBytes -= freed
	s.reclaimBytes += freed
	s.reclaimVersions += int64(removed)
}

// gcLocked 对所有键执行精确回收。调用方持写锁。
func (s *Store) gcLocked() int64 {
	lsns := s.mgr.LSNs()
	var freedTotal int64
	for key, ch := range s.chains {
		if len(ch) <= 1 {
			continue
		}
		kept, freed, removed := pruneChain(key, ch, lsns)
		if removed == 0 {
			continue
		}
		s.chains[key] = kept
		s.diskBytes -= freed
		s.reclaimBytes += freed
		s.reclaimVersions += int64(removed)
		freedTotal += freed
	}
	return freedTotal
}

// pruneChain 计算一条版本链在给定存活快照位点集合下需要保留的版本：
// 始终保留链尾（当前最新值，供当前读），并为每个快照位点保留
// “该键 LSN <= q 的最新版本”这一边界。其余版本均可回收。
// 返回压缩后的链、回收字节数与回收版本数。
func pruneChain(key string, ch []Version, snapshotLSNs []int) ([]Version, int64, int) {
	if len(ch) <= 1 {
		return ch, 0, 0
	}
	keep := make([]bool, len(ch))
	keep[len(ch)-1] = true
	for _, q := range snapshotLSNs {
		i := sort.Search(len(ch), func(i int) bool { return ch[i].LSN > q }) - 1
		if i >= 0 {
			keep[i] = true
		}
	}

	// 构造全新切片而不是在原链上原地压缩：被回收版本的 Value 引用随旧
	// 底层数组一起释放，避免旧数组尾部残留的切片头把已回收字节钉住。
	kept := make([]Version, 0, len(ch))
	var freed int64
	removed := 0
	for i, v := range ch {
		if keep[i] {
			kept = append(kept, v)
			continue
		}
		freed += int64(len(key) + len(v.Value))
		removed++
	}
	return kept, freed, removed
}
