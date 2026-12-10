// Package tinylfu 实现 W-TinyLFU 缓存。
//
// 设计针对三类回归：
//   - 扫描污染：窗口段只占 1% 容量，窗口溢出者必须通过 TinyLFU 频率准入
//     才能进入主段，一次性扫描键进不了主段，命中率不随容量边界附近的
//     大范围访问持续下滑；
//   - 内存失控：按字节而非条数定容，窗口段与主段（探查级/受保护级 2:8）
//     合计常驻字节永不超 maxBytes；
//   - 行为不可复现：无时钟、无全局随机源，淘汰决策只依赖访问序列与种子。
package tinylfu

import (
	"container/list"

	"gokv/internal/model"
)

const (
	// 默认窗口段占比：Caffeine/W-TinyLFU 的经验值 1%。
	defaultWindowPct = 1
	// 主段内部：受保护级占 80%，探查级占 20%。
	protectedPct = 80
	// 自适应窗口的爬坡范围与步长（Caffeine hill climber 的简化版）。
	minWindowPct = 1
	maxWindowPct = 15
	adaptStepPct = 5
	// 每这么多次访问做一次窗口爬坡。
	adaptPeriod = 1000
)

// Stats 是缓存计数。
type Stats struct {
	Hits        int
	Misses      int
	Evictions   int   // 被彻底淘汰出缓存的条数（含准入拒绝与容量淘汰）
	Rejects     int   // 频率准入拒绝、未能进主段的条数
	Resident    int64 // 当前常驻字节
	MaxBytes    int64
	WindowBytes int64
	MainBytes   int64
}

// Config 是缓存参数。
type Config struct {
	MaxBytes   int64  // 常驻字节硬上限
	WindowPct  int    // 窗口段占容量百分比（1..50），默认 1
	SketchSize int    // 频率草图槽位数，默认 64
	Seed       uint32 // 准入平局随机源种子，固定即可复现
}

type entry struct {
	key  string
	val  []byte
	size int64
	slru int // 0=窗口，1=主段探查级，2=主段受保护级
}

// Cache 是 W-TinyLFU 缓存。
type Cache struct {
	maxBytes      int64
	windowMax     int64
	probationMax  int64
	protectedMax  int64
	windowPct     int // 当前窗口占比，随命中率自适应
	window        *list.List
	probation     *list.List
	protected     *list.List
	items         map[string]*list.Element
	sketch        *Sketch
	used          int64
	windowUsed    int64
	probationUsed int64
	protectedUsed int64
	hits          int
	misses        int
	evictions     int
	rejects       int
	rng           uint32
	// 自适应爬坡状态：周期内命中数、访问数与上一周期命中率。
	periodHits    int
	periodTotal   int
	prevHitRate   float64
	adaptGrowStep bool // 上一步是否在扩窗，用于越过峰顶后反向
}

// New 按配置建缓存。
func New(cfg Config) (*Cache, error) {
	if cfg.MaxBytes <= 0 {
		return nil, model.ErrBadOption
	}
	wp := cfg.WindowPct
	if wp == 0 {
		wp = defaultWindowPct
	}
	if wp < 1 || wp > 50 {
		return nil, model.ErrBadOption
	}
	win := cfg.MaxBytes * int64(wp) / 100
	if win < 1 {
		win = 1
	}
	main := cfg.MaxBytes - win
	prot := main * protectedPct / 100
	sketchSize := cfg.SketchSize
	if sketchSize <= 0 {
		sketchSize = 64
	}
	seed := cfg.Seed
	if seed == 0 {
		seed = 0x13572468
	}
	return &Cache{
		maxBytes:      cfg.MaxBytes,
		windowMax:     win,
		probationMax:  main - prot,
		protectedMax:  prot,
		windowPct:     wp,
		window:        list.New(),
		probation:     list.New(),
		protected:     list.New(),
		items:         map[string]*list.Element{},
		sketch:        NewSketch(sketchSize),
		rng:           seed,
		adaptGrowStep: false,
	}, nil
}

// resizeSegments 按当前 windowPct 重算三段字节上限，并把越界条目收敛回去。
func (c *Cache) resizeSegments() {
	win := c.maxBytes * int64(c.windowPct) / 100
	if win < 1 {
		win = 1
	}
	c.windowMax = win
	main := c.maxBytes - win
	prot := main * protectedPct / 100
	c.protectedMax = prot
	c.probationMax = main - prot
	c.enforce()
}

// adapt 是简化的 hill climber：每个周期比较命中率，改善则沿原方向调窗，
// 恶化则反向。窗口在 1%..15% 之间爬坡，扫描期扩窗吸热、稳态缩回。
func (c *Cache) adapt(hit bool) {
	c.periodTotal++
	if hit {
		c.periodHits++
	}
	if c.periodTotal < adaptPeriod {
		return
	}
	rate := float64(c.periodHits) / float64(c.periodTotal)
	grow := c.adaptGrowStep
	if rate < c.prevHitRate {
		grow = !grow // 上一步让命中率变差，掉头
		c.adaptGrowStep = grow
	} else {
		c.adaptGrowStep = grow
	}
	oldPct := c.windowPct
	if grow {
		c.windowPct += adaptStepPct
		if c.windowPct > maxWindowPct {
			c.windowPct = maxWindowPct
		}
	} else {
		c.windowPct -= adaptStepPct
		if c.windowPct < minWindowPct {
			c.windowPct = minWindowPct
		}
	}
	if c.windowPct != oldPct {
		c.resizeSegments()
	}
	c.prevHitRate = rate
	c.periodHits, c.periodTotal = 0, 0
}

// Get 命中返回值副本并刷新频率与位置；未命中由调用方回源后 Put。
func (c *Cache) Get(key string) ([]byte, bool) {
	e, ok := c.items[key]
	if !ok {
		c.misses++
		c.adapt(false)
		return nil, false
	}
	en := e.Value.(*entry)
	c.sketch.Add(key)
	c.touch(e, en)
	c.hits++
	c.adapt(true)
	return append([]byte(nil), en.val...), true
}

// Put 写入（值会被拷贝）并触发准入/淘汰，保证常驻字节不超上限。
// 单条超过总容量时返回 ErrFull 且不写入。
func (c *Cache) Put(key string, val []byte) error {
	size := entrySize(key, val)
	if size > c.maxBytes {
		return model.ErrFull
	}
	if e, ok := c.items[key]; ok {
		en := e.Value.(*entry)
		old := en.size
		en.val = append([]byte(nil), val...)
		en.size = size
		c.used += size - old
		c.segAdd(en.slru, size-old)
		c.sketch.Add(key)
		c.touch(e, en)
		c.enforce()
		return nil
	}
	en := &entry{key: key, val: append([]byte(nil), val...), size: size, slru: 0}
	c.items[key] = c.window.PushFront(en)
	c.used += size
	c.windowUsed += size
	c.sketch.Add(key)
	c.enforce()
	return nil
}

// touch 按命中位置推进 LRU/SLRU 层级。
func (c *Cache) touch(e *list.Element, en *entry) {
	switch en.slru {
	case 0:
		c.window.MoveToFront(e)
	case 1:
		// 探查级命中：晋升受保护级，必要时先给受保护级腾位。
		for c.protectedUsed+en.size > c.protectedMax && c.demuteProtected() {
		}
		c.probation.Remove(e)
		c.probationUsed -= en.size
		en.slru = 2
		c.items[en.key] = c.protected.PushFront(en)
		c.protectedUsed += en.size
	case 2:
		c.protected.MoveToFront(e)
	}
}

// enforce 先收敛窗口段（溢出者走 TinyLFU 准入），再收敛主段两级。
func (c *Cache) enforce() {
	for c.windowUsed > c.windowMax {
		back := c.window.Back()
		if back == nil {
			break
		}
		en := back.Value.(*entry)
		c.window.Remove(back)
		c.windowUsed -= en.size
		c.admit(en)
	}
	for c.probationUsed > c.probationMax {
		c.evictProbation()
	}
	for c.protectedUsed > c.protectedMax && c.demuteProtected() {
	}
	for c.used > c.maxBytes && c.evictProbation() {
	}
}

// admit 是 TinyLFU 准入：探查级尚有空闲时直接接纳（不浪费容量）；
// 探查级满了才与队尾受害者比频率，平局时 99% 接纳候选、仅 1% 保留受害者
// （Caffeine 的 skepticism 缝隙，避免受害者被无限钉住）。
func (c *Cache) admit(en *entry) {
	if c.probationUsed < c.probationMax {
		c.toProbation(en)
		return
	}
	victim := c.probation.Back()
	if victim == nil {
		c.toProbation(en)
		return
	}
	v := victim.Value.(*entry)
	candFreq := c.sketch.Estimate(en.key)
	victimFreq := c.sketch.Estimate(v.key)
	keepVictim := candFreq < victimFreq ||
		(candFreq == victimFreq && c.nextRand()%100 == 0)
	if keepVictim {
		c.drop(en)
		return
	}
	c.probation.Remove(victim)
	delete(c.items, v.key)
	c.used -= v.size
	c.probationUsed -= v.size
	c.evictions++
	c.toProbation(en)
}

func (c *Cache) drop(en *entry) {
	delete(c.items, en.key)
	c.used -= en.size
	c.rejects++
}

func (c *Cache) toProbation(en *entry) {
	en.slru = 1
	c.items[en.key] = c.probation.PushFront(en)
	c.probationUsed += en.size
}

// demuteProtected 受保护级最久未用条目降回探查级，返回是否发生降级。
func (c *Cache) demuteProtected() bool {
	back := c.protected.Back()
	if back == nil {
		return false
	}
	en := back.Value.(*entry)
	en.slru = 1
	c.protected.Remove(back)
	c.protectedUsed -= en.size
	c.items[en.key] = c.probation.PushFront(en)
	c.probationUsed += en.size
	return true
}

// evictProbation 从探查级尾部彻底淘汰一条，返回是否有淘汰。
func (c *Cache) evictProbation() bool {
	back := c.probation.Back()
	if back == nil {
		return false
	}
	en := back.Value.(*entry)
	c.probation.Remove(back)
	delete(c.items, en.key)
	c.used -= en.size
	c.probationUsed -= en.size
	c.evictions++
	return true
}

// nextRand 是 xorshift 确定性随机数，保证淘汰序列可复现。
func (c *Cache) nextRand() uint32 {
	x := c.rng
	x ^= x << 13
	x ^= x >> 17
	x ^= x << 5
	c.rng = x
	return x
}

func (c *Cache) segAdd(seg int, delta int64) {
	switch seg {
	case 0:
		c.windowUsed += delta
	case 1:
		c.probationUsed += delta
	case 2:
		c.protectedUsed += delta
	}
}

// ResetStats 清零计数（不清缓存内容），便于分段统计。
func (c *Cache) ResetStats() {
	c.hits, c.misses, c.evictions, c.rejects = 0, 0, 0, 0
}

// Stats 返回计数快照。
func (c *Cache) Stats() Stats {
	return Stats{
		Hits: c.hits, Misses: c.misses, Evictions: c.evictions,
		Rejects: c.rejects, Resident: c.used, MaxBytes: c.maxBytes,
		WindowBytes: c.windowUsed, MainBytes: c.probationUsed + c.protectedUsed,
	}
}

// HitRate 返回累计命中率，无访问时为 0。
func (c *Cache) HitRate() float64 {
	total := c.hits + c.misses
	if total == 0 {
		return 0
	}
	return float64(c.hits) / float64(total)
}

// Len 返回当前条目数。
func (c *Cache) Len() int { return len(c.items) }

// entrySize 计条目自身字节：值 + 键 + 固定簿记开销的保守估计。
func entrySize(key string, val []byte) int64 {
	return int64(len(val) + len(key) + 48)
}
