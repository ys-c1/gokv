// Package engine 把 WAL、有序内存表、块式 SSTable（索引 + 布隆 + 块缓存）、
// 崩溃安全清单与带迟滞/去抖的分层整理接线为一个并发安全、可重启恢复的
// LSM 键值存储。
//
// 本包针对的事故：层数从 3 涨到 8 后，一次点查要逐层探测最多 8 个位置，
// 朴素实现每层全量读文件/全表扫描使读 p99 从 3ms 升到 52ms；相邻两层
// 文件数接近时，朴素「取文件数最多层」的后台选择每秒来回切换约 40 次，
// 切换与读延迟尖刺同步。设计对策：
//
//   - 读路径：内存表 → L0（新到旧）→ L1..L7。每层先用文件级键区间
//     与布隆过滤器短路，层内按 min/max 索引二分定位至多一个文件，
//     文件内按块索引二分、只读一个数据块；热点块走字节预算 LRU 缓存。
//   - 选择器：复用 internal/tier 的 StableSelector（门槛 + 1.25 倍迟滞
//   - 500ms 换层去抖），把切换率钳在 2 次/秒以内；选择目标稳定后，
//     现任层仍每轮持续整理，不会被防抖饿死。
//   - 写路径：WAL 帧 CRC + 写锁内分配序号；memtable 满后无锁轮转，
//     SST 走 tmp→fsync→原子 rename→目录 fsync，MANIFEST 是唯一提交点；
//     启动重放清单、清理孤儿文件、重放 WAL 并检查点，重开逐键可核对。
//   - 资源：块缓存/内存表/历史样本全部有界；整理写出经令牌桶节流并按
//     前台读 p99 自适应让步，避免后台 I/O 与前台读争抢。
package engine

import (
	"time"

	"gokv/internal/tier"
)

// 常量默认值与题面 SLO 对齐：p99 ≤ 12ms、切换 ≤ 3/s、常驻 ≤ 300MB。
const (
	DefaultMemtableBytes   = 4 << 20
	DefaultBlockTarget     = 64 << 10
	DefaultBlockCacheBytes = int64(48 << 20)
	DefaultBloomFPRate     = 0.01
	DefaultLevelBaseBytes  = int64(2 << 20)
	DefaultLevelRatio      = 4
	DefaultLevelMaxFiles   = 8
	DefaultMaxLevels       = 8 // L0..L7，共 8 层，边界不再加深
	DefaultL0Trigger       = 4
	DefaultCompactRateBps  = int64(64 << 20)
	DefaultCompactChunk    = 64 << 10
	DefaultMaxOutputBytes  = int64(8 << 20)
	DefaultCompactInterval = 50 * time.Millisecond
	DefaultSwitchGap       = 500 * time.Millisecond
	DefaultSelectorMargin  = 1.25
	DefaultLatencyBuckets  = 262144 // 1µs 一桶，覆盖 0..262ms
)

// Options 控制引擎资源预算与后台行为。零值经 normalize 补默认。
type Options struct {
	// Dir 数据目录。
	Dir string
	// MemtableBytes 单个活跃内存表字节上限，达到后轮转刷盘。
	MemtableBytes int
	// BlockTarget 单个 SST 数据块的目标载荷字节。
	BlockTarget int
	// BlockCacheBytes 数据块 LRU 缓存字节预算（常驻内存主要可控项）。
	BlockCacheBytes int64
	// BloomFPRate 每个 SST 布隆过滤器的目标误判率。
	BloomFPRate float64
	// LevelBaseBytes L1 的字节目标；L_i 目标 = Base * Ratio^(i-1)。
	LevelBaseBytes int64
	// LevelRatio 相邻层字节目标倍数。
	LevelRatio int
	// LevelMaxFiles L>=1 单层文件数触发线（与字节目标取先到者）。
	LevelMaxFiles int
	// L0Trigger L0 文件数触发线。
	L0Trigger int
	// MaxLevels 总层数（含 L0），默认 8；最深层原地归并，不再加深。
	MaxLevels int
	// CompactRateBps 整理写出的字节/秒令牌预算；<=0 不做速率限制。
	CompactRateBps int64
	// CompactChunk 限流写出的单块粒度。
	CompactChunk int
	// MaxOutputBytes 单个输出 SST 的字节上限，超出分片。
	MaxOutputBytes int64
	// CompactInterval 后台维护检查周期。
	CompactInterval time.Duration
	// SwitchGap 稳定选择器两次换层的最小间隔（切换率硬上界）。
	SwitchGap time.Duration
	// SelectorMargin 换层迟滞倍数。
	SelectorMargin float64
	// SyncWrites 每次写是否 fsync WAL（验收默认 true 以覆盖崩溃语义）。
	SyncWrites bool
	// Background 是否启动后台刷盘/整理 goroutine。
	Background bool
	// SelectTrace 每次分层选择决策的回调，供验收工具统计切换。
	SelectTrace func(tier.Decision)
}

// DefaultOptions 返回面向本机验收负载的默认选项。
func DefaultOptions(dir string) Options {
	return Options{
		Dir:             dir,
		MemtableBytes:   DefaultMemtableBytes,
		BlockTarget:     DefaultBlockTarget,
		BlockCacheBytes: DefaultBlockCacheBytes,
		BloomFPRate:     DefaultBloomFPRate,
		LevelBaseBytes:  DefaultLevelBaseBytes,
		LevelRatio:      DefaultLevelRatio,
		LevelMaxFiles:   DefaultLevelMaxFiles,
		L0Trigger:       DefaultL0Trigger,
		MaxLevels:       DefaultMaxLevels,
		CompactRateBps:  DefaultCompactRateBps,
		CompactChunk:    DefaultCompactChunk,
		MaxOutputBytes:  DefaultMaxOutputBytes,
		CompactInterval: DefaultCompactInterval,
		SwitchGap:       DefaultSwitchGap,
		SelectorMargin:  DefaultSelectorMargin,
		SyncWrites:      true,
		Background:      true,
	}
}

func (o Options) normalize() Options {
	d := o
	if d.MemtableBytes <= 0 {
		d.MemtableBytes = DefaultMemtableBytes
	}
	if d.BlockTarget <= 0 {
		d.BlockTarget = DefaultBlockTarget
	}
	if d.BlockCacheBytes <= 0 {
		d.BlockCacheBytes = DefaultBlockCacheBytes
	}
	if d.BloomFPRate <= 0 || d.BloomFPRate >= 1 {
		d.BloomFPRate = DefaultBloomFPRate
	}
	if d.LevelBaseBytes <= 0 {
		d.LevelBaseBytes = DefaultLevelBaseBytes
	}
	if d.LevelRatio < 2 {
		d.LevelRatio = DefaultLevelRatio
	}
	if d.LevelMaxFiles <= 0 {
		d.LevelMaxFiles = DefaultLevelMaxFiles
	}
	if d.L0Trigger <= 0 {
		d.L0Trigger = DefaultL0Trigger
	}
	if d.MaxLevels < 2 {
		d.MaxLevels = DefaultMaxLevels
	}
	if d.CompactChunk <= 0 {
		d.CompactChunk = DefaultCompactChunk
	}
	if d.MaxOutputBytes <= 0 {
		d.MaxOutputBytes = DefaultMaxOutputBytes
	}
	if d.CompactInterval <= 0 {
		d.CompactInterval = DefaultCompactInterval
	}
	if d.SwitchGap <= 0 {
		d.SwitchGap = DefaultSwitchGap
	}
	if d.SelectorMargin <= 1 {
		d.SelectorMargin = DefaultSelectorMargin
	}
	return d
}

// levelTargetBytes 返回第 l 层（l>=1，l=1 即 L1）的字节目标。
func (o Options) levelTargetBytes(l int) int64 {
	t := o.LevelBaseBytes
	for i := 1; i < l; i++ {
		if t > (1<<62)/int64(o.LevelRatio) {
			return 1 << 62
		}
		t *= int64(o.LevelRatio)
	}
	return t
}

// stableConfig 把引擎选项映射为 tier.StableConfig。
func (o Options) stableConfig() tier.StableConfig {
	return tier.StableConfig{
		MinSwitchGap: o.SwitchGap,
		Margin:       o.SelectorMargin,
		Threshold:    1.0,
	}
}
