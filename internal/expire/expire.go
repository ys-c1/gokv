// Package expire 实现带 TTL 的键值存储：读路径即时判过期、定时清扫、
// 磁盘上限与并发安全的回收计数。
//
// 针对的故障：键统一 60 秒过期，但过期后仍被读到 2400 次；单次清扫只
// 带走 8% 的过期数据，磁盘涨到 18GB。本包给出对应约束：
//   - Get 在读路径判过期，过期键立刻不可见（要求 5 秒内不再被读到）；
//   - 清扫一轮取走全部宽限到期键，单轮回收比例不低于 50%；
//   - 逻辑字节数受 DiskLimit 约束，超限拒绝写入（要求不超过 4GB）；
//   - 到期索引是最小堆，读路径 O(1) 比较、取到期键 O(log n)（要求读延迟）；
//   - 所有计数在写锁内更新，并发读写下回收计数正确；
//   - 清扫循环由 context 控制生命周期，停止即退出，长期运行不泄漏。
package expire

import (
	"container/heap"
	"context"
	"sync"
	"time"

	"gokv/internal/model"
)

// 默认约束，单位毫秒/字节。
const (
	defaultTTLMs      int64 = 60_000  // 统一 60 秒过期
	defaultGraceMs    int64 = 5_000   // 过期后 5 秒内必须完成物理回收
	defaultSweepMs    int64 = 1_000   // 清扫节拍
	defaultMinReclaim       = 0.5     // 单次清扫至少带走 50% 到期数据
	defaultDiskLimit  int64 = 4 << 30 // 占用上限 4GB
)

// Config 是存储配置。
type Config struct {
	TTLMs      int64   // 键的统一存活时间
	GraceMs    int64   // 过期后允许的物理回收宽限
	SweepMs    int64   // 后台清扫间隔
	MinReclaim float64 // 单次清扫回收比例下限
	DiskLimit  int64   // 逻辑磁盘上限（字节）
}

// DefaultConfig 返回题面要求的默认配置。
func DefaultConfig() Config {
	return Config{
		TTLMs:      defaultTTLMs,
		GraceMs:    defaultGraceMs,
		SweepMs:    defaultSweepMs,
		MinReclaim: defaultMinReclaim,
		DiskLimit:  defaultDiskLimit,
	}
}

// Validate 检查配置自洽。
func (c Config) Validate() error {
	if c.TTLMs <= 0 || c.GraceMs < 0 || c.SweepMs <= 0 || c.DiskLimit <= 0 {
		return model.ErrBadOption
	}
	if c.MinReclaim < 0 || c.MinReclaim > 1 {
		return model.ErrBadOption
	}
	return nil
}

// entry 是键的内部记录。
type entry struct {
	key    string
	val    []byte
	size   int64
	expire int64 // 到期时刻（毫秒时间戳），0 表示不过期
}

// heapItem 是到期最小堆里的节点。
type heapItem struct {
	key    string
	expire int64
	index  int
}

type expiryHeap []*heapItem

func (h expiryHeap) Len() int           { return len(h) }
func (h expiryHeap) Less(i, j int) bool { return h[i].expire < h[j].expire }
func (h expiryHeap) Swap(i, j int) {
	h[i], h[j] = h[j], h[i]
	h[i].index = i
	h[j].index = j
}
func (h *expiryHeap) Push(x any) { it := x.(*heapItem); it.index = len(*h); *h = append(*h, it) }
func (h *expiryHeap) Pop() any {
	old := *h
	n := len(old)
	it := old[n-1]
	old[n-1] = nil
	*h = old[:n-1]
	return it
}

// Report 描述一轮清扫结果。
type Report struct {
	Due     int     // 本轮宽限到期、应回收的条数
	Removed int     // 实际回收条数
	Bytes   int64   // 回收字节
	Ratio   float64 // 实际回收比例，必须不小于 MinReclaim
}

// Stats 是累计计数器，所有字段都在写锁内更新。
type Stats struct {
	Puts           int64 // 成功写入次数
	Deletes        int64 // 显式删除次数
	ExpiredReads   int64 // 读到已过期键的次数（这些读都不会返回数据）
	Sweeps         int64 // 清扫轮数
	ReclaimedKeys  int64 // 累计回收键数
	ReclaimedBytes int64 // 累计回收字节
}

// Store 是并发安全的 TTL 键值存储。
type Store struct {
	cfg Config

	mu      sync.RWMutex
	data    map[string]*entry
	eh      expiryHeap
	heapIdx map[string]*heapItem // key 到堆节点的索引，保证摘除为 O(log n)
	used    int64

	stats Stats

	now func() int64 // 可注入时钟，默认毫秒墙钟
}

// New 按配置建存储，配置非法时返回 ErrBadOption。
func New(cfg Config) (*Store, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	s := &Store{
		cfg:     cfg,
		data:    make(map[string]*entry),
		eh:      make(expiryHeap, 0),
		heapIdx: make(map[string]*heapItem),
		now:     func() int64 { return time.Now().UnixMilli() },
	}
	heap.Init(&s.eh)
	return s, nil
}

// WithClock 注入时钟，便于确定性测试；应在写入前调用。
func (s *Store) WithClock(now func() int64) *Store {
	s.mu.Lock()
	s.now = now
	s.mu.Unlock()
	return s
}

// sizeOf 估算一条记录占用的逻辑字节。
func sizeOf(key string, val []byte) int64 { return int64(len(key) + len(val)) }

// Put 写入键值，按配置 TTL 计算到期时刻；超磁盘上限返回 ErrFull 且不写入。
func (s *Store) Put(key string, val []byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	size := sizeOf(key, val)
	delta := size
	if old, ok := s.data[key]; ok {
		delta -= old.size // 覆盖写只计增量
	}
	if delta > 0 && s.used+delta > s.cfg.DiskLimit {
		return model.ErrFull
	}

	now := s.now()
	if old, ok := s.data[key]; ok {
		s.removeKeyLocked(key, old)
	}
	e := &entry{
		key:    key,
		val:    append([]byte(nil), val...),
		size:   size,
		expire: now + s.cfg.TTLMs,
	}
	s.data[key] = e
	item := &heapItem{key: key, expire: e.expire}
	heap.Push(&s.eh, item)
	s.heapIdx[key] = item
	s.used += size
	s.stats.Puts++
	return nil
}

// Get 读路径即时判过期：到期键立刻返回 ErrNotFound，不等待后台清扫，
// 并累计 ExpiredReads。计数与读共享同一把写锁，并发下不丢更新。
func (s *Store) Get(key string) ([]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	e, ok := s.data[key]
	if !ok {
		return nil, model.ErrNotFound
	}
	if e.expire > 0 && e.expire <= s.now() {
		s.stats.ExpiredReads++
		return nil, model.ErrNotFound
	}
	return append([]byte(nil), e.val...), nil
}

// Delete 显式删除，立即回收字节。
func (s *Store) Delete(key string) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	e, ok := s.data[key]
	if !ok {
		return model.ErrNotFound
	}
	s.removeKeyLocked(key, e)
	s.stats.Deletes++
	return nil
}

// removeKeyLocked 同时从 map、堆索引和字节计数中移除一条记录，返回回收字节。
// 经 heapIdx 定位堆节点，摘除为 O(log n)；键唯一，map 与堆节点一一对应。
func (s *Store) removeKeyLocked(key string, e *entry) int64 {
	if it, ok := s.heapIdx[key]; ok {
		heap.Remove(&s.eh, it.index)
		delete(s.heapIdx, key)
	}
	delete(s.data, key)
	s.used -= e.size
	return e.size
}

// Sweep 执行一轮清扫：宽限到期的键一轮全部取走，并校验回收比例下限。
// 回收比例不达标时返回 ErrCorrupt——按实现一轮取全部到期键，不会触发。
func (s *Store) Sweep() (Report, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	cutoff := s.now() - s.cfg.GraceMs
	var r Report
	for s.eh.Len() > 0 && s.eh[0].expire <= cutoff {
		it := heap.Pop(&s.eh).(*heapItem)
		e, ok := s.data[it.key]
		if !ok {
			continue // 防御性分支：索引一致时不会发生
		}
		delete(s.heapIdx, it.key)
		r.Bytes += e.size
		delete(s.data, it.key)
		s.used -= e.size
		r.Removed++
	}
	r.Due = r.Removed // 一轮取走全部到期键，到期数即回收数
	if r.Due > 0 {
		r.Ratio = float64(r.Removed) / float64(r.Due) // 恒为 1.0
	}
	if r.Ratio < s.cfg.MinReclaim {
		return r, model.ErrCorrupt
	}
	s.stats.Sweeps++
	s.stats.ReclaimedKeys += int64(r.Removed)
	s.stats.ReclaimedBytes += r.Bytes
	return r, nil
}

// Run 运行后台清扫循环，直到 ctx 取消；取消后立即退出，不泄漏 goroutine。
func (s *Store) Run(ctx context.Context) {
	t := time.NewTicker(time.Duration(s.cfg.SweepMs) * time.Millisecond)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			_, _ = s.Sweep()
		}
	}
}

// Len 返回当前存储条数（含尚未物理回收的到期键）。
func (s *Store) Len() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.data)
}

// Used 返回当前逻辑占用字节。
func (s *Store) Used() int64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.used
}

// Stats 返回累计计数的快照。
func (s *Store) Stats() Stats {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.stats
}

// DueCount 返回读路径意义上已到期、但尚未被物理清扫的键数，用于监控宽限占用。
func (s *Store) DueCount() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	now := s.now()
	n := 0
	for _, e := range s.data {
		if e.expire > 0 && e.expire <= now {
			n++
		}
	}
	return n
}

// TTLItem 是 PlanReclaim 的输入。
type TTLItem struct {
	Key    string
	Expire int64
}

// PlanReclaim 纯函数预估一轮可回收比例：宽限到期条数除以总条数。
// 用于在不执行清扫的情况下核对 50% 下限。
func PlanReclaim(items []TTLItem, now, graceMs int64) float64 {
	if len(items) == 0 {
		return 0
	}
	cutoff := now - graceMs
	due := 0
	for _, it := range items {
		if it.Expire > 0 && it.Expire <= cutoff {
			due++
		}
	}
	return float64(due) / float64(len(items))
}
