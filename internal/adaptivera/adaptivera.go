// Package adaptivera 做自适应预读：顺序/随机模式识别、窗口伸缩、
// 版本化块缓存与并发安全的命中统计。
//
// 背景：固定 8 块窗口在顺序扫描命中率仅 0.3、每分钟浪费约 21000 块读取；
// 切到随机读后预读只带来 3ms→60ms 的延迟恶化。本包按最近窗口的命中/浪费
// 动态调整预读窗口，随机模式下降为单块同步读，避免无意义预读。
//
// 记账约定（每块只结算一次，杜绝重复计数）：
//   - 每次读请求向定长样本环压一条 hit/miss（命中新鲜缓存即 hit）；
//   - 预读块在缓存中带 prefetched 标记，被访问则标记命中；
//   - 预读块被淘汰或因失效丢弃时仍未被访问，计一次浪费。
package adaptivera

import (
	"sync"

	"gokv/internal/model"
)

// 模式。
const (
	ModeSequential = 1 // 顺序：预读窗口有效
	ModeRandom     = 2 // 随机：只同步读请求块，不预读
)

// Config 是自适应预读参数。
type Config struct {
	MaxWindow       int     // 最大预读窗口（块）
	MinWindow       int     // 最小预读窗口（块），顺序模式下限
	WindowSamples   int     // 模式切换使用的最近请求样本数
	RingSamples     int     // 浪费/预读命中统计环容量（0 表示与 WindowSamples 相同）
	SeqHitTarget    float64 // 顺序模式请求命中率目标（达到才允许扩窗）
	WasteLimit      float64 // 浪费比例上限，超过则缩窗
	RandomThresh    float64 // 请求命中率低于该值且连续跳跃判为随机
	BackToSeqThresh float64 // 恢复顺序要求的预读命中率
	CacheBlocks     int     // 版本化缓存最多保留多少块
}

// DefaultConfig 给出可直接使用的参数：目标命中率 0.8、浪费上限 0.2。
func DefaultConfig() Config {
	return Config{
		MaxWindow:       16,
		MinWindow:       1,
		WindowSamples:   64,
		SeqHitTarget:    0.8,
		WasteLimit:      0.2,
		RandomThresh:    0.5,
		BackToSeqThresh: 0.7,
		CacheBlocks:     512, // 覆盖 32 个最大窗口，避免窗口爬坡期自淘汰拉低命中率
		RingSamples:     256, // 浪费/命中环容量大于若干轮预读，避免启动抖动长期占环
	}
}

func (c Config) valid() bool {
	ring := c.RingSamples
	if ring == 0 {
		ring = c.WindowSamples
	}
	return c.MaxWindow >= 1 &&
		c.MinWindow >= 1 && c.MinWindow <= c.MaxWindow &&
		c.WindowSamples >= 2 &&
		ring >= c.WindowSamples &&
		c.SeqHitTarget > 0 && c.SeqHitTarget <= 1 &&
		c.WasteLimit >= 0 && c.WasteLimit < 1 &&
		c.RandomThresh >= 0 && c.RandomThresh <= 1 &&
		c.BackToSeqThresh > c.RandomThresh && c.BackToSeqThresh <= 1 &&
		c.CacheBlocks >= 1
}

// ringCap 返回统计环容量（未配置时退回 WindowSamples）。
func (c Config) ringCap() int {
	if c.RingSamples > 0 {
		return c.RingSamples
	}
	return c.WindowSamples
}

// block 是带版本号与预读标记的缓存块。
type block struct {
	data       []byte
	version    uint64
	prefetched bool // 由预读放入、尚未被前台访问；淘汰时仍为 true 即浪费
}

// Reader 是底层块设备：同步读单块。blockNo 从 0 起。
type Reader interface {
	ReadBlock(blockNo int) ([]byte, error)
}

// ReaderFunc 让普通函数满足 Reader。
type ReaderFunc func(blockNo int) ([]byte, error)

func (f ReaderFunc) ReadBlock(blockNo int) ([]byte, error) { return f(blockNo) }

// Rafter 是可选的批量预读接口：一次发起多块读取，返回与 blockNos 对齐的数据。
// 底层不支持时 R 退化为逐块 ReadBlock。
type Rafter interface {
	ReadAhead(blockNos []int) ([][]byte, error)
}

// R 是自适应预读器。
type R struct {
	cfg Config
	r   Reader

	mu sync.Mutex

	mode   int // ModeSequential / ModeRandom
	window int // 当前预读窗口

	// 预读水位：所有 < raHorizon 的块都已（同步或预读）取过，
	// 下一次顺序 miss 落在水位附近时才发起新一轮预读，避免每个 miss
	// 都重复预读同一批块。这是 Linux readahead “预读标记”的简化版。
	raHorizon int

	// 顺序性探测：相邻块号连续访问的步长计数，用于在尚无缓存命中时
	// 引导预读窗口爬坡（鸡生蛋问题：窗口 1 不预读就永远没有命中）。
	lastBlock    int
	hasLast      bool
	seqRun       int  // 当前连续顺序步长
	randStreak   int  // 连续非顺序请求数
	backCooldown int  // 切回顺序后的观察期，期间只爬坡不切回随机
	recovered    bool // 随机模式下已观测到连续顺序形态，允许靠首个预读命中恢复

	// 最近请求命中样本环：true=缓存命中。
	samples []bool
	shead   int
	sfill   int

	// 版本化缓存：块号 -> 块，cacheLRU 队首最旧。
	cache    map[int]*block
	cacheLRU []int
	version  uint64

	// inFlight 记录已登记预算、IO 尚未回锁的预读块：块号 -> 发起时版本。
	inFlight map[int]uint64

	// 计数器（均在 mu 下更新，并发扫描时计数正确）。
	hits        int64 // 缓存命中次数
	misses      int64 // 同步读次数
	prefetched  int64 // 预读放入缓存的块数
	wasted      int64 // 预读了但淘汰/失效前未被访问的块数
	invalidated int64 // 版本失效丢弃的缓存块数

	// 近期浪费环：只统计最近 ringCap 个已结算预读块，
	// 让历史随机阶段的浪费不永久阻塞切回顺序模式。
	recentWaste    []bool // true=该预读块被浪费
	rwHead, rwFill int
	rwHits         int // 环内被实际访问的预读块数
	rwWasted       int // 环内被浪费的预读块数
}

// New 建预读器。
func New(cfg Config, r Reader) (*R, error) {
	if !cfg.valid() {
		return nil, model.ErrBadOption
	}
	if r == nil {
		return nil, model.ErrBadOption
	}
	return &R{
		cfg:         cfg,
		r:           r,
		mode:        ModeSequential,
		window:      cfg.MinWindow,
		lastBlock:   -1,
		raHorizon:   -1,
		samples:     make([]bool, cfg.WindowSamples),
		recentWaste: make([]bool, cfg.ringCap()),
		cache:       make(map[int]*block),
		inFlight:    make(map[int]uint64),
	}, nil
}

// Read 读一块。命中新鲜缓存直接返回；否则同步读该块，顺序模式下顺带预读后续块。
func (x *R) Read(blockNo int) ([]byte, error) {
	if blockNo < 0 {
		return nil, model.ErrBadOption
	}

	x.mu.Lock()
	// 顺序性探测：与上一块相邻即延长顺序步长，否则记一次随机跳跃。
	if x.hasLast {
		if blockNo == x.lastBlock+1 || blockNo == x.lastBlock-1 {
			x.seqRun++
			x.randStreak = 0
		} else {
			x.randStreak++
			x.seqRun = 0
			// 跳跃到旧水位之外：旧预读与新位置无关，重置水位，
			// 让新位置能立即发起自己的预读，避免漏预读或重复预读。
			if blockNo > x.raHorizon || blockNo < x.raHorizon-x.cfg.MaxWindow {
				x.raHorizon = blockNo - 1
			}
		}
	} else {
		x.raHorizon = blockNo - 1
	}
	x.lastBlock = blockNo
	x.hasLast = true

	// 1. 缓存命中且版本一致。
	if b, ok := x.cache[blockNo]; ok && b.version == x.version {
		x.hits++
		x.pushSample(true)
		x.touchLRU(blockNo)
		// 预读块第一次被前台访问：结算为预读命中（不再是浪费候选）。
		if b.prefetched {
			b.prefetched = false
			x.pushWaste(false)
		}
		data := b.data
		hitRate, _ := x.statsLocked()
		x.adapt(hitRate)
		x.mu.Unlock()
		return data, nil
	} else if ok {
		// 版本过期：丢弃旧副本，保证“读到的一致”。
		x.evictBlock(blockNo) // 内部按当前版本处理失效/浪费计数
	}
	x.misses++
	x.pushSample(false)
	prefetchNos := x.planPrefetchLocked(blockNo)
	readVersion := x.version // 记录发起 IO 时的版本
	x.mu.Unlock()

	// 2. 锁外同步读请求块。重读循环保证拿到与当前版本一致的数据：
	// 每次重读前记录版本，回锁后若版本又前进就再来一轮，
	// 调用方永远收不到跨版本内容（“读到的一致”）。
	var data []byte
	for {
		d, err := x.r.ReadBlock(blockNo)
		if err != nil {
			return nil, err
		}
		x.mu.Lock()
		if x.version == readVersion {
			data = d
			x.mu.Unlock()
			break
		}
		// IO 期间又发生失效：丢弃旧数据，按新版本重读。
		x.invalidated++
		readVersion = x.version
		x.mu.Unlock()
	}

	// 3. 锁外预读（内部自行加锁）。
	if len(prefetchNos) > 0 {
		x.fetchPrefetch(prefetchNos)
	}

	// 4. 回锁放入请求块并做自适应调整。此时 data 与当前版本一致。
	x.mu.Lock()
	// 预读可能已把该块带回（版本一致），不要用请求块覆盖预读副本的记账。
	if cur, ok := x.cache[blockNo]; ok && cur.version == readVersion {
		x.touchLRU(blockNo)
	} else {
		x.putCache(blockNo, data, readVersion, false)
		x.touchLRU(blockNo)
	}
	hitRate, _ := x.statsLocked()
	x.adapt(hitRate)
	x.mu.Unlock()

	return data, nil
}

// Invalidate 使块失效（写路径调用）：版本号 +1 并清掉对应缓存；
// 不传块号时全量失效。旧版本副本永不会再被命中。
func (x *R) Invalidate(blockNos ...int) {
	x.mu.Lock()
	defer x.mu.Unlock()
	x.version++
	if len(blockNos) == 0 {
		for bn := range x.cache {
			x.evictBlock(bn)
		}
		// 在途预读属于旧版本，回来时必须丢弃，先按浪费结算预算。
		for bn := range x.inFlight {
			delete(x.inFlight, bn)
			x.wasted++
			x.pushWaste(true)
		}
		return
	}
	for _, n := range blockNos {
		if _, ok := x.cache[n]; ok {
			x.evictBlock(n)
		}
		if _, ok := x.inFlight[n]; ok {
			delete(x.inFlight, n)
			x.wasted++
			x.pushWaste(true)
		}
	}
}

// planPrefetchLocked 依据模式、窗口与预读水位给出本轮预读块号并登记计数。
// 随机模式默认不预读；仅恢复探测期以最小窗口试探。顺序模式只在请求块
// 抵达预读水位（上一轮预读边界）时发起新一轮，预读块号从水位之后开始，
// 因此不会与在途/已缓存块重叠。返回块同时记入 inFlight。
func (x *R) planPrefetchLocked(blockNo int) []int {
	if x.mode == ModeRandom && !x.recovered {
		return nil
	}
	n := x.window
	if n < x.cfg.MinWindow {
		n = x.cfg.MinWindow
	}

	// 已有预读覆盖到更靠后的位置：本轮不重复预读。
	if blockNo < x.raHorizon {
		return nil
	}

	start := x.raHorizon + 1
	if start <= blockNo {
		start = blockNo + 1 // 首轮或跳跃后，从请求块的下一块开始
	}
	out := make([]int, 0, n)
	for bn := start; bn < start+n; bn++ {
		if b, ok := x.cache[bn]; ok && b.version == x.version {
			continue // 已是新鲜缓存
		}
		if _, inflight := x.inFlight[bn]; inflight {
			continue // 并发预读在途
		}
		out = append(out, bn)
	}
	if len(out) == 0 {
		return nil
	}
	x.raHorizon = start + n - 1
	x.prefetched += int64(len(out))
	for _, bn := range out {
		x.inFlight[bn] = x.version
	}
	return out
}

// fetchPrefetch 在锁外执行预读 IO，再回锁写入缓存；期间版本前进则丢弃。
func (x *R) fetchPrefetch(blockNos []int) {
	var datas [][]byte
	if ra, ok := x.r.(Rafter); ok {
		got, err := ra.ReadAhead(blockNos)
		if err != nil || len(got) != len(blockNos) {
			// 预读失败不影响前台读；预算已登记，按浪费结算。
			x.mu.Lock()
			x.settleFailedPrefetch(blockNos)
			x.mu.Unlock()
			return
		}
		datas = got
	} else {
		datas = make([][]byte, len(blockNos))
		for i, bn := range blockNos {
			d, err := x.r.ReadBlock(bn)
			if err != nil {
				x.mu.Lock()
				x.settleFailedPrefetch(blockNos)
				x.mu.Unlock()
				return
			}
			datas[i] = d
		}
	}

	x.mu.Lock()
	defer x.mu.Unlock()
	for i, bn := range blockNos {
		wantVer, inflight := x.inFlight[bn]
		if !inflight {
			continue // 已被其他路径结算，不重复计数
		}
		delete(x.inFlight, bn)
		if datas[i] == nil {
			x.wasted++
			x.pushWaste(true)
			continue
		}
		// 预读期间发生失效（版本前进）：丢弃，避免脏读，计浪费。
		if x.version != wantVer {
			x.invalidated++
			x.wasted++
			x.pushWaste(true)
			continue
		}
		// 并发请求可能已把该块读入新鲜缓存，不覆盖。
		if cur, ok := x.cache[bn]; ok && cur.version == x.version {
			continue
		}
		x.putCache(bn, datas[i], wantVer, true)
	}
}

// settleFailedPrefetch 预读 IO 失败：把仍在 inFlight 中的预算结算为浪费。
func (x *R) settleFailedPrefetch(blockNos []int) {
	for _, bn := range blockNos {
		if _, ok := x.inFlight[bn]; !ok {
			continue
		}
		delete(x.inFlight, bn)
		x.wasted++
		x.pushWaste(true)
	}
}

// adapt 依据顺序步长、命中率与近期浪费调整模式和窗口。
//
// 模式切换以访问形态（相邻步长）为主、命中率为辅，避免“窗口 1 不预读 →
// 永远无命中 → 永远不扩窗”的冷启动死锁：
//   - 顺序模式下连续随机跳跃且命中率低迷，切随机并停止预读；
//   - 随机模式下重新出现连续相邻访问，切回顺序并从最小窗口爬坡。
//
// 窗口控制统一用近期浪费环（recentWasteRate），避免扫描尾部一次性浪费
// 永久污染决策；hitRate 为累计口径，用于扩窗的命中率门槛。
func (x *R) adapt(hitRate float64) {
	rw := x.recentWasteRate()
	recentHit := x.recentHitRate()
	if x.mode == ModeSequential {
		// 连续随机跳跃且瞬时命中率低于阈值：判定工作负载已转为随机读。
		if x.randStreak >= x.cfg.WindowSamples/2 && recentHit < x.cfg.RandomThresh {
			x.mode = ModeRandom
			x.window = x.cfg.MinWindow
			x.backCooldown = x.cfg.WindowSamples
			x.recovered = false
			// 模式切换后旧预读的命中/浪费与新工作负载无关，清空近期窗口，
			// 让随机→顺序恢复只评估新模式下的表现。
			x.resetRecentWaste()
			return
		}

		// 窗口伸缩。顺序步长是扩窗引导信号，让最小窗口也能起步。
		// 扩窗用“先加后倍”：小窗口阶段线性爬坡，给浪费反馈留出时间；
		// 窗口变大后再倍增，跟得上持续顺序扫描。缩窗用减半但保留一档，
		// 扫描尾部的一次性浪费不会把窗口直接砸回最小值。
		switch {
		case rw > x.cfg.WasteLimit:
			shrunk := x.window / 2
			if shrunk < x.cfg.MinWindow+1 {
				shrunk = x.cfg.MinWindow + 1 // 缩窗地板：保持试探预读能力
			}
			if shrunk > x.window {
				shrunk = x.window
			}
			x.window = shrunk
		case (hitRate >= x.cfg.SeqHitTarget || x.seqRun >= 2) &&
			rw <= x.cfg.WasteLimit:
			next := x.window + 1
			if x.window >= x.cfg.MaxWindow/2 {
				next = x.window * 2 // 大窗口倍增，快速吃满带宽
			}
			if next > x.cfg.MaxWindow {
				next = x.cfg.MaxWindow
			}
			x.window = next
		}
		return
	}

	// 随机模式恢复分两步，破解“不预读→无命中→永不恢复”的死锁：
	// 1) 先看到连续相邻访问，标记 recovered，并允许从最小窗口试探性预读；
	// 2) 试探预读自身的命中率（近期浪费环）达到回切阈值、浪费达标后，
	//    正式切回顺序并继续爬坡。用预读命中率而非请求命中率，因为小缓存
	//    下请求命中率受容量限制，不能反映预读决策本身的质量。
	if x.backCooldown > 0 {
		x.backCooldown--
	}
	if !x.recovered && x.seqRun >= x.cfg.WindowSamples/2 && x.backCooldown == 0 {
		x.recovered = true
		x.window = x.cfg.MinWindow // window≥1，planPrefetch 即开始试探预读
		return
	}
	if x.recovered && x.rwFill >= x.cfg.WindowSamples/2 &&
		x.recentPrefetchHitRate() >= x.cfg.BackToSeqThresh &&
		x.recentWasteRate() <= x.cfg.WasteLimit {
		x.mode = ModeSequential
		x.window = x.cfg.MinWindow
		x.recovered = false
		x.resetRecentWaste()
	}
}

// pushSample 向定长环写一条命中样本，覆盖最旧数据。
// 长期运行内存占用恒定，不随运行时间膨胀。
func (x *R) pushSample(hit bool) {
	if x.sfill < x.cfg.WindowSamples {
		x.samples[x.sfill] = hit
		x.sfill++
		return
	}
	x.samples[x.shead] = hit
	x.shead = (x.shead + 1) % x.cfg.WindowSamples
}

// pushWaste 向近期浪费环写一条预读结算：wasted=true 表示该预读块未被访问。
// 环只保留最近 ringCap 条，长期运行内存与统计口径都恒定。
func (x *R) pushWaste(wasted bool) {
	ringCap := x.cfg.ringCap()
	if x.rwFill == ringCap {
		// 覆盖最旧样本，先撤销它的计数。
		old := x.recentWaste[x.rwHead]
		if old {
			x.rwWasted--
		} else {
			x.rwHits--
		}
		x.recentWaste[x.rwHead] = wasted
		x.rwHead = (x.rwHead + 1) % ringCap
	} else {
		x.recentWaste[x.rwFill] = wasted
		x.rwFill++
	}
	if wasted {
		x.rwWasted++
	} else {
		x.rwHits++
	}
}

// resetRecentWaste 清空近期浪费环（模式切换时调用）。
func (x *R) resetRecentWaste() {
	x.rwHead, x.rwFill, x.rwHits, x.rwWasted = 0, 0, 0, 0
	for i := range x.recentWaste {
		x.recentWaste[i] = false
	}
}

// recentWasteRate 返回近期预读浪费比例，无样本时返回 0。
func (x *R) recentWasteRate() float64 {
	if x.rwFill == 0 {
		return 0
	}
	return float64(x.rwWasted) / float64(x.rwFill)
}

// recentPrefetchHitRate 返回近期预读块被实际访问的比例。
func (x *R) recentPrefetchHitRate() float64 {
	if x.rwFill == 0 {
		return 0
	}
	return float64(x.rwHits) / float64(x.rwFill)
}

// recentHitRate 返回定长样本环内的瞬时请求命中率，用于模式切换的快速反应。
func (x *R) recentHitRate() float64 {
	if x.sfill == 0 {
		return 0
	}
	hits := 0
	for i := 0; i < x.sfill; i++ {
		if x.samples[i] {
			hits++
		}
	}
	return float64(hits) / float64(x.sfill)
}

// statsLocked 命中率与近期预读浪费比例。
//
// 命中率口径为“累计命中 ÷ 累计访问”，随运行时间收敛到长期真实水平，
// 不会因样本环滚动而忽高忽低；模式切换另用 recentHitRate 的瞬时口径。
// 浪费比例只看近期环，历史阶段（如随机期）的浪费不会永久污染窗口决策。
func (x *R) statsLocked() (hitRate, waste float64) {
	total := x.hits + x.misses
	if total > 0 {
		hitRate = float64(x.hits) / float64(total)
	}
	waste = x.recentWasteRate()
	return hitRate, waste
}

// putCache 写入版本化缓存块并执行容量淘汰。
func (x *R) putCache(blockNo int, data []byte, version uint64, prefetched bool) {
	if _, ok := x.cache[blockNo]; ok {
		// 覆盖已有块：更新内容，LRU 位置由调用方 touchLRU 维护。
		x.cache[blockNo] = &block{data: data, version: version, prefetched: prefetched}
		return
	}
	// 先淘汰再插入，保证新块不会被自己触发的淘汰挤掉。
	for len(x.cacheLRU) >= x.cfg.CacheBlocks {
		oldest := x.cacheLRU[0]
		x.evictBlock(oldest)
	}
	x.cacheLRU = append(x.cacheLRU, blockNo)
	x.cache[blockNo] = &block{data: data, version: version, prefetched: prefetched}
}

// evictBlock 淘汰一个缓存块：未被访问的预读块计浪费，过期块计失效。
func (x *R) evictBlock(blockNo int) {
	b, ok := x.cache[blockNo]
	if !ok {
		return
	}
	x.settleEviction(blockNo, b.version != x.version)
	delete(x.cache, blockNo)
	x.removeLRU(blockNo)
}

// settleEviction 处理淘汰时的计数，每块最多结算一次。
func (x *R) settleEviction(blockNo int, stale bool) {
	b, ok := x.cache[blockNo]
	if !ok {
		return
	}
	if stale {
		x.invalidated++
	}
	if b.prefetched {
		// 预读块到淘汰/失效都没被前台访问：浪费。
		b.prefetched = false
		x.wasted++
		x.pushWaste(true)
	}
}

// touchLRU 把块移到 LRU 队尾。
func (x *R) touchLRU(blockNo int) {
	x.removeLRU(blockNo)
	x.cacheLRU = append(x.cacheLRU, blockNo)
}

func (x *R) removeLRU(blockNo int) {
	for i, bn := range x.cacheLRU {
		if bn == blockNo {
			x.cacheLRU = append(x.cacheLRU[:i], x.cacheLRU[i+1:]...)
			return
		}
	}
}

// Snapshot 是只读统计视图。
type Snapshot struct {
	Mode        int
	Window      int
	Hits        int64
	Misses      int64
	Prefetched  int64
	Wasted      int64
	Invalidated int64
	HitRate     float64
	WasteRate   float64
	CacheBlocks int
	Version     uint64
}

// Stats 返回统计快照，所有计数在并发下一致。
func (x *R) Stats() Snapshot {
	x.mu.Lock()
	defer x.mu.Unlock()
	hitRate, waste := x.statsLocked()
	return Snapshot{
		Mode:        x.mode,
		Window:      x.window,
		Hits:        x.hits,
		Misses:      x.misses,
		Prefetched:  x.prefetched,
		Wasted:      x.wasted,
		Invalidated: x.invalidated,
		HitRate:     hitRate,
		WasteRate:   waste,
		CacheBlocks: len(x.cache),
		Version:     x.version,
	}
}

// Mode 返回当前模式。
func (x *R) Mode() int {
	x.mu.Lock()
	defer x.mu.Unlock()
	return x.mode
}

// Window 返回当前预读窗口。
func (x *R) Window() int {
	x.mu.Lock()
	defer x.mu.Unlock()
	return x.window
}
