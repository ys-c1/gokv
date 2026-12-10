// Package versionkv 解决“键空间固定（200 万）、反复覆盖写入”场景下的
// 内存膨胀、删除不回收与读延迟退化问题。
//
// 故障模型见 NaiveStore：每次 Put/Delete 都把一个新版本永久追加到键的版本链，
// 旧版本与墓碑永不释放。内存随“累计写入次数”线性增长（与键数无关），
// 删除只是再追加一个墓碑；读路径沿越来越长的版本链反向查找，
// 叠加堆膨胀与 GC 压力，点查延迟从亚毫秒退化到数十毫秒。
//
// Store 的修复对应每一条症状：
//   - 每个键在分片哈希索引中只保留“最新版本”一条记录；覆盖时原地替换值，
//     旧值切片立即失去引用可被 GC 回收。保留版本数恒等于存活键数，
//     与覆盖轮数完全无关，这是内存有界的根本原因；
//   - Delete 直接移除索引项并释放值，不保留墓碑（纯内存表没有快照读者，
//     墓碑只会成为新的膨胀源）；
//   - 64 个分片各自携带 RWMutex：点查在 RLock 内取出并复制整段值，
//     与并发覆盖/删除互斥，一次 Get 看到的一定是某一次完整写入，不会撕裂；
//   - 维护精确的键/值字节记账，Reclaim 触发 GC 并把空闲堆页归还 OS，
//     验收程序据此核对“删除后占用回收”与 800MB 常驻上限。
package versionkv

import (
	"runtime"
	"runtime/debug"
	"sync"
	"sync/atomic"
	"time"

	"gokv/internal/model"
)

// defaultShards 是默认分片数：64 个锁把并发覆盖的争用摊薄，
// 同时每个 map 足够小，GC 扫描与扩容代价都低。
const defaultShards = 64

// Options 控制 Store 的行为。
type Options struct {
	// Shards 分片数，<=0 时取 defaultShards，上限 1024。
	Shards int
}

// Record 是一个键当前唯一保留的版本。覆盖写入时复用该对象、替换 value，
// 因此版本对象数量也恒等于键数，不会随覆盖次数增长。
type Record struct {
	seq   uint64 // 该版本在 Store 内的单调序号
	value []byte // 始终归 Store 所有；Get 返回其副本
}

// Shard 是一个独立的哈希分片，拥有自己的锁、索引与记账。
type Shard struct {
	mu    sync.RWMutex
	m     map[string]*Record
	keys  int64
	bytes int64 // Σ(len(key)+len(value))，仅统计用户可见字节
}

// Store 是覆盖写场景下的有界内存 KV。
//
// Store 可被多个 goroutine 并发使用；零值不可用，请用 New/NewWithOptions 创建。
type Store struct {
	shards  []*Shard
	nextSeq atomic.Uint64
}

// New 创建一个使用默认参数的 Store。
func New() *Store { return NewWithOptions(Options{}) }

// NewWithOptions 按选项创建 Store。
func NewWithOptions(o Options) *Store {
	n := o.Shards
	if n <= 0 {
		n = defaultShards
	}
	if n > 1024 {
		n = 1024
	}
	s := &Store{shards: make([]*Shard, n)}
	for i := range s.shards {
		s.shards[i] = &Shard{m: make(map[string]*Record)}
	}
	return s
}

// shardOf 用 FNV-1a 把键固定映射到一个分片。这里不需要随机种子：
// 分片只用于锁拆分，键分布由调用方的键空间（k0000000…）保证均匀。
func (s *Store) shardOf(key string) *Shard {
	const (
		offset32 = uint32(2166136261)
		prime32  = uint32(16777619)
	)
	h := offset32
	for i := 0; i < len(key); i++ {
		h ^= uint32(key[i])
		h *= prime32
	}
	return s.shards[int(h%uint32(len(s.shards)))]
}

// Put 写入（或覆盖）一个键，返回本次版本的单调序号。
//
// 入参 value 会被复制，调用方在 Put 返回后即可修改或复用原切片；
// 覆盖旧值时旧切片随即不可达，等待 GC 回收，Store 不保留任何历史版本。
func (s *Store) Put(key string, value []byte) (uint64, error) {
	if key == "" {
		return 0, model.ErrBadOption
	}
	cp := make([]byte, len(value))
	copy(cp, value)
	seq := s.nextSeq.Add(1)

	sh := s.shardOf(key)
	sh.mu.Lock()
	defer sh.mu.Unlock()

	if rec, ok := sh.m[key]; ok {
		// 键长不变，记账只随值长变化；旧值字节被新值替换。
		sh.bytes += int64(len(cp) - len(rec.value))
		rec.value = cp
		rec.seq = seq
		return seq, nil
	}

	sh.m[key] = &Record{seq: seq, value: cp}
	sh.keys++
	sh.bytes += int64(len(key)) + int64(len(cp))
	return seq, nil
}

// Get 返回键的最新值副本与版本序号。
//
// 返回的切片归调用方所有，可安全持有和修改；键不存在时返回 model.ErrNotFound。
// 复制在分片读锁内完成，因此并发 Put/Delete 不会让调用方读到半写或被复用的内存。
func (s *Store) Get(key string) ([]byte, uint64, error) {
	sh := s.shardOf(key)
	sh.mu.RLock()
	rec, ok := sh.m[key]
	if !ok {
		sh.mu.RUnlock()
		return nil, 0, model.ErrNotFound
	}
	out := make([]byte, len(rec.value))
	copy(out, rec.value)
	seq := rec.seq
	sh.mu.RUnlock()
	return out, seq, nil
}

// Delete 删除一个键。键不存在返回 false。
//
// 与“追加墓碑、等待压缩”的实现不同，纯内存最新值表在删除时直接移除索引项，
// 值与记录对象立即不可达，因此删除后占用应当可被回收（见 Reclaim）。
func (s *Store) Delete(key string) bool {
	sh := s.shardOf(key)
	sh.mu.Lock()
	defer sh.mu.Unlock()

	rec, ok := sh.m[key]
	if !ok {
		return false
	}
	delete(sh.m, key)
	sh.keys--
	sh.bytes -= int64(len(key)) + int64(len(rec.value))
	return true
}

// Stats 是 Store 的记账快照。
type Stats struct {
	// Keys 当前存活键数。
	Keys int64
	// UserBytes Σ(len(key)+len(value))，不含 map 桶与对象头等运行时开销。
	UserBytes int64
	// VersionsRetained 索引中保留的版本总数；最新值模型下恒等于 Keys。
	// 该指标随覆盖轮数增长即为版本泄漏（NaiveStore 正是如此）。
	VersionsRetained int64
	// Shards 分片数。
	Shards int
}

// Stats 返回当前记账快照（逐分片加锁读取）。
func (s *Store) Stats() Stats {
	var st Stats
	st.Shards = len(s.shards)
	for _, sh := range s.shards {
		sh.mu.RLock()
		st.Keys += sh.keys
		st.UserBytes += sh.bytes
		sh.mu.RUnlock()
	}
	st.VersionsRetained = st.Keys
	return st
}

// Len 返回存活键数。
func (s *Store) Len() int64 { return s.Stats().Keys }

// Reclaim 执行一次完整 GC 并把空闲堆页归还操作系统，
// 返回回收前后的 HeapAlloc 与进程 RSS（字节）。
//
// 批量删除后调用可把“已释放对象”对应的内存真正还给 OS；
// 长期运行时也可由 StartReclaimLoop 周期性触发并发 GC 防止堆水位漂移。
//
// 注意：这是包级函数，调用点若已不再持有 Store 引用，GC 可能连同整个
// Store（含空 map 桶）一起回收，测得的降幅会混入“Store 自身死亡”。
// 需要在 Store 仍存活、仍要继续服务时核对删除回收，请用 (*Store).ReclaimMemory。
func Reclaim() (heapBefore, rssBefore, heapAfter, rssAfter int64) {
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	heapBefore = int64(ms.HeapAlloc)
	rssBefore = ProcessRSSBytes()

	debug.FreeOSMemory() // 内部先 GC，再执行 scavenge 归还空闲页

	runtime.ReadMemStats(&ms)
	heapAfter = int64(ms.HeapAlloc)
	rssAfter = ProcessRSSBytes()
	return
}

// ReclaimMemory 在 Store 仍然存活并继续可用的前提下执行 GC 与归还，
// 返回回收前后的 HeapAlloc 与进程 RSS。接收者 s 是整个调用期间的 GC 根，
// 因此各分片的 map 桶（即使已删空）仍然保留；此时观测到的 RSS 下降
// 只来自被删除键的键串/值/Record 与随之空闲的堆页，口径对应题面
// “删除键之后占用是否回收”，而不是进程结束前的整体释放。
func (s *Store) ReclaimMemory() (heapBefore, rssBefore, heapAfter, rssAfter int64) {
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	heapBefore = int64(ms.HeapAlloc)
	rssBefore = ProcessRSSBytes()

	debug.FreeOSMemory()

	runtime.ReadMemStats(&ms)
	heapAfter = int64(ms.HeapAlloc)
	rssAfter = ProcessRSSBytes()
	runtime.KeepAlive(s)
	return
}

// ReclaimLoop 是后台周期性 GC 器。
type ReclaimLoop struct {
	stop chan struct{}
	done chan struct{}
}

// StartReclaimLoop 每隔 interval 做一次并发 GC（不强制归还 OS，
// Go scavenger 会自行回收空闲页），用于长稳跑期间抑制堆水位随 churn 漂移。
func (s *Store) StartReclaimLoop(interval time.Duration) *ReclaimLoop {
	r := &ReclaimLoop{stop: make(chan struct{}), done: make(chan struct{})}
	go func() {
		defer close(r.done)
		t := time.NewTicker(interval)
		defer t.Stop()
		for {
			select {
			case <-r.stop:
				return
			case <-t.C:
				runtime.GC()
			}
		}
	}()
	return r
}

// Stop 停止后台 GC 器并等待其退出。
func (r *ReclaimLoop) Stop() {
	close(r.stop)
	<-r.done
}
