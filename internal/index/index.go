// Package index 是按 key 定位数据块的稀疏索引。
//
// 重设计后的核心是 BlockTree：把有序索引项按条目数均衡打包成定长块页
// （带 CRC 与页内偏移表，支持块内二分），上层内部块常驻内存、叶块按需
// 读取并经有界 LRU 缓存。90000 条、常见键长、8KiB 页下树高为 3，
// 单次定位最多经过 3 个块；树按条目数切分，与键分布无关，因此键极度
// 不均匀（热点/聚簇）时深度与块数都不退化。
//
// Index 是面向并发读写的增长型索引：Add 仅按追加序写入有序日志，
// 达到阈值或显式 Seal 时把全量条目重建为一棵不可变 BlockTree；
// Find 在读写锁保护下把“已密封树 + 追加尾段”拼成一致视图，
// 并发 Add 与 Find 不会读到半成品。所有定位次数与块访问由 Meter 统计。
//
// FlatIndex 保留重设计前的朴素单切片实现，仅用于对照与基准。
package index

import (
	"sort"
	"sync"
	"sync/atomic"
	"unsafe"

	"gokv/internal/model"
)

// Entry 是索引项：Key 为分隔键，Offset 为目标数据块/记录的偏移。
type Entry struct {
	Key    string
	Offset int64
}

// DefaultAutoSealEntries 是追加尾段达到多少条后自动重建块树。
const DefaultAutoSealEntries = 8192

// IndexOptions 配置增长型索引。
type IndexOptions struct {
	// BlockSize 块页打包上限，默认 DefaultBlockSize（8KiB）。
	BlockSize int
	// CacheBytes 叶块缓存字节预算，默认 DefaultCacheBytes；-1 禁用缓存。
	CacheBytes int64
	// AutoSealEntries 尾段自动密封阈值，默认 DefaultAutoSealEntries；-1 关闭自动密封。
	AutoSealEntries int
	// Meter 外部注入的计数器；nil 时内部新建。
	Meter *Meter
}

// Index 是并发安全的增长型稀疏索引，零值可用（&Index{}）。
type Index struct {
	once sync.Once

	mu sync.RWMutex
	// entries 是权威追加日志，始终严格递增；Len 即条目总数。
	entries []Entry
	// tree 覆盖 entries[:sealed] 的不可变块树；sealed 为已密封条目数。
	tree   *BlockTree
	sealed int

	// sealMu 串行化密封重建；sealing 保证同一时刻至多一个后台密封 goroutine。
	sealMu  sync.Mutex
	sealing atomic.Bool

	blockSize  int
	cacheBytes int64
	autoSeal   int
	meter      *Meter
}

// NewIndex 按选项创建索引。
func NewIndex(opts IndexOptions) *Index {
	ix := &Index{
		blockSize:  opts.BlockSize,
		cacheBytes: opts.CacheBytes,
		autoSeal:   opts.AutoSealEntries,
		meter:      opts.Meter,
	}
	ix.ensure()
	return ix
}

func (ix *Index) ensure() {
	ix.once.Do(func() {
		if ix.meter == nil {
			ix.meter = NewMeter()
		}
		if ix.blockSize <= 0 {
			ix.blockSize = DefaultBlockSize
		}
		if ix.cacheBytes == 0 {
			ix.cacheBytes = DefaultCacheBytes
		}
		if ix.autoSeal == 0 {
			ix.autoSeal = DefaultAutoSealEntries
		}
	})
}

// Add 追加一条索引项，key 必须严格大于已有最后一个 key。
// 追加本身只持有写锁做一次 slice append（O(1)）；尾段达到自动密封阈值时
// 触发一个后台密封，重建块树在锁外进行，不阻塞并发 Find。
func (ix *Index) Add(key string, off int64) error {
	if key == "" || off < 0 {
		return model.ErrBadOption
	}
	ix.ensure()
	ix.mu.Lock()
	if n := len(ix.entries); n > 0 && key <= ix.entries[n-1].Key {
		ix.mu.Unlock()
		return model.ErrBadOption
	}
	ix.entries = append(ix.entries, Entry{Key: key, Offset: off})
	needSeal := ix.autoSeal > 0 && len(ix.entries)-ix.sealed >= ix.autoSeal
	ix.mu.Unlock()
	if needSeal {
		ix.maybeBackgroundSeal()
	}
	return nil
}

// maybeBackgroundSeal 启动至多一个后台密封；已有密封在跑时跳过，
// 下一次 Add 达到阈值会再次触发。
func (ix *Index) maybeBackgroundSeal() {
	if !ix.sealing.CompareAndSwap(false, true) {
		return
	}
	go func() {
		defer ix.sealing.Store(false)
		_ = ix.Seal()
	}()
}

// Seal 把当前全部条目重建为一棵均衡块树并原子切换密封前缀。
// 编码在读写锁外完成（只拷贝条目切片头与 Entry，键字符串不可变共享），
// 仅最后切换指针时短暂持写锁，因此密封不会拉长并发读的延迟尾。
// Seal 串行化；显式调用会等待正在进行的后台密封结束。
func (ix *Index) Seal() error {
	ix.ensure()
	ix.sealMu.Lock()
	defer ix.sealMu.Unlock()

	ix.mu.RLock()
	n := len(ix.entries)
	snap := make([]Entry, n)
	copy(snap, ix.entries)
	ix.mu.RUnlock()

	if n == 0 {
		ix.mu.Lock()
		old := ix.tree
		ix.tree = nil
		ix.sealed = 0
		ix.mu.Unlock()
		if old != nil {
			_ = old.Close()
		}
		return nil
	}

	tree, err := BuildTree(snap, BuildOptions{
		BlockSize:  ix.blockSize,
		CacheBytes: ix.cacheBytes,
		Meter:      ix.meter,
	})
	if err != nil {
		return err
	}

	ix.mu.Lock()
	old := ix.tree
	ix.tree = tree
	// snap 是切换时刻 entries[:n] 的独立拷贝，故新树恰好覆盖前 n 条。
	ix.sealed = n
	ix.mu.Unlock()
	// 切换在写锁内完成，此前所有使用旧树的 Find 均已结束，可释放旧代块存储。
	if old != nil {
		_ = old.Close()
	}
	return nil
}

// Find 返回不大于 key 的最后一项；小于首项时 ok=false。
func (ix *Index) Find(key string) (Entry, bool) {
	e, ok, _, err := ix.FindDetailed(key)
	if err != nil {
		// 块损坏属于存储故障；普通定位契约不返回错误，这里按未命中处理，
		// 需要感知损坏的调用方使用 FindDetailed。
		return Entry{}, false
	}
	return e, ok
}

// FindDetailed 与 Find 同语义，额外返回本次定位的块访问明细与块错误。
// 每次调用恰好计入 Meter 一次定位。
func (ix *Index) FindDetailed(key string) (Entry, bool, LookupInfo, error) {
	ix.ensure()
	ix.mu.RLock()
	defer ix.mu.RUnlock()

	n := len(ix.entries)
	sealed := ix.sealed

	// 有未密封尾段：所有尾段键都大于已密封前缀的最大键。
	if sealed < n {
		tail := ix.entries[sealed:]
		if key >= tail[0].Key {
			i := sort.Search(len(tail), func(i int) bool { return tail[i].Key > key })
			info := LookupInfo{Height: ix.treeHeightLocked()}
			if i == 0 {
				ix.meter.record(info, false)
				return Entry{}, false, info, nil
			}
			e := tail[i-1]
			ix.meter.record(info, true)
			return e, true, info, nil
		}
		// key 小于尾段首键：答案只可能在密封树中。
	}

	if ix.tree != nil {
		return ix.tree.FindDetailed(key)
	}

	// 从未密封：直接在追加日志上二分（与 FlatIndex 同口径，0 块读）。
	i := sort.Search(n, func(i int) bool { return ix.entries[i].Key > key })
	info := LookupInfo{}
	if i == 0 {
		ix.meter.record(info, false)
		return Entry{}, false, info, nil
	}
	e := ix.entries[i-1]
	ix.meter.record(info, true)
	return e, true, info, nil
}

func (ix *Index) treeHeightLocked() int {
	if ix.tree == nil {
		return 0
	}
	return ix.tree.Height()
}

// Len 返回条目总数（含已密封与尾段）。
func (ix *Index) Len() int {
	ix.mu.RLock()
	defer ix.mu.RUnlock()
	return len(ix.entries)
}

// Sealed 返回已密封条目数。
func (ix *Index) Sealed() int {
	ix.mu.RLock()
	defer ix.mu.RUnlock()
	return ix.sealed
}

// Stats 返回定位与块访问计数快照。
func (ix *Index) Stats() Snapshot {
	ix.ensure()
	return ix.meter.Snapshot()
}

// LookupCount 返回累计定位次数。
func (ix *Index) LookupCount() int64 {
	ix.ensure()
	return ix.meter.LookupCount()
}

// ResidentBytes 估算索引在进程内的常驻字节：追加日志（含键字符串）+
// 当前块树的常驻上层节点、叶块缓存与内存块页。
func (ix *Index) ResidentBytes() int64 {
	ix.mu.RLock()
	defer ix.mu.RUnlock()
	var b int64 = int64(len(ix.entries)) * int64(unsafe.Sizeof(Entry{}))
	for i := range ix.entries {
		b += int64(len(ix.entries[i].Key))
	}
	if ix.tree != nil {
		b += ix.tree.ResidentBytes()
	}
	return b
}
