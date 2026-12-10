package index

import "sync/atomic"

// Meter 统计定位次数与块访问，全部为原子计数，可在并发读写下直接使用。
//
// 计数口径：
//   - Lookups：Find/FindDetailed 被调用的次数（“定位次数”），每次点查 +1；
//   - Found/Misses：命中（返回索引项）/ 未命中（小于首项等）次数；
//   - BlocksConsulted：一次定位沿树经过的索引块层数（含常驻内存的上层块）；
//   - StoreReads：实际向 BlockStore 发起的块读取（缓存/常驻层不产生）；
//   - CacheHits/CacheMisses：叶块缓存命中与未命中；
//   - MaxBlocks：单次定位经过的最大块层数；
//   - BlockHist：单次定位块层数的分布（下标即块数，超过 histLen 归入末桶）。
type Meter struct {
	lookups         atomic.Int64
	found           atomic.Int64
	misses          atomic.Int64
	blocksConsulted atomic.Int64
	storeReads      atomic.Int64
	cacheHits       atomic.Int64
	cacheMisses     atomic.Int64
	maxBlocks       atomic.Int64

	blockHist [histBuckets]atomic.Int64
}

// histBuckets 覆盖 0..histBuckets-1 个块；更大的块数归入最后一桶。
const histBuckets = 16

// LookupInfo 是单次定位的块访问明细，由遍历过程就地累计，避免并发下共享计数器。
type LookupInfo struct {
	// Blocks 为本次定位经过的索引块层数（树高路径长度），即题面“读块数”口径。
	Blocks int
	// StoreReads 为实际落到 BlockStore 的块读次数（叶块缓存未命中时）。
	StoreReads int
	// CacheHits 为叶块缓存命中次数。
	CacheHits int
	// CacheMisses 为叶块缓存未命中次数。
	CacheMisses int
	// Height 为索引树总高度（层数）。
	Height int
}

// Snapshot 是 Meter 的一次一致性读数（各计数器独立加载，不要求跨计数器线性一致）。
type Snapshot struct {
	Lookups         int64   `json:"lookups"`
	Found           int64   `json:"found"`
	Misses          int64   `json:"misses"`
	BlocksConsulted int64   `json:"blocks_consulted"`
	StoreReads      int64   `json:"store_reads"`
	CacheHits       int64   `json:"cache_hits"`
	CacheMisses     int64   `json:"cache_misses"`
	MaxBlocks       int64   `json:"max_blocks_per_lookup"`
	BlockHist       []int64 `json:"blocks_histogram"`
}

// NewMeter 建一个空计数器。
func NewMeter() *Meter { return &Meter{} }

func (m *Meter) record(info LookupInfo, found bool) {
	if m == nil {
		return
	}
	m.lookups.Add(1)
	if found {
		m.found.Add(1)
	} else {
		m.misses.Add(1)
	}
	m.blocksConsulted.Add(int64(info.Blocks))
	m.storeReads.Add(int64(info.StoreReads))
	m.cacheHits.Add(int64(info.CacheHits))
	m.cacheMisses.Add(int64(info.CacheMisses))
	for {
		old := m.maxBlocks.Load()
		if int64(info.Blocks) <= old || m.maxBlocks.CompareAndSwap(old, int64(info.Blocks)) {
			break
		}
	}
	bucket := info.Blocks
	if bucket < 0 {
		bucket = 0
	}
	if bucket >= histBuckets {
		bucket = histBuckets - 1
	}
	m.blockHist[bucket].Add(1)
}

// Snapshot 返回当前计数快照。
func (m *Meter) Snapshot() Snapshot {
	if m == nil {
		return Snapshot{BlockHist: make([]int64, histBuckets)}
	}
	h := make([]int64, histBuckets)
	for i := range m.blockHist {
		h[i] = m.blockHist[i].Load()
	}
	return Snapshot{
		Lookups:         m.lookups.Load(),
		Found:           m.found.Load(),
		Misses:          m.misses.Load(),
		BlocksConsulted: m.blocksConsulted.Load(),
		StoreReads:      m.storeReads.Load(),
		CacheHits:       m.cacheHits.Load(),
		CacheMisses:     m.cacheMisses.Load(),
		MaxBlocks:       m.maxBlocks.Load(),
		BlockHist:       h,
	}
}

// LookupCount 返回累计定位次数。
func (m *Meter) LookupCount() int64 {
	if m == nil {
		return 0
	}
	return m.lookups.Load()
}
