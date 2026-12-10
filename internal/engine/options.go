// Package engine 把 memtable、WAL、块式 SSTable、布隆、块缓存、
// 清单与分层压缩接线为一个可重启恢复、并发安全的 KV 存储。
package engine

import (
	"time"

	"gokv/internal/iocount"
	"gokv/internal/table"
)

// Options 控制引擎的资源预算与后台行为。零值经 DefaultOptions/normalize 补默认。
type Options struct {
	// Dir 数据目录（必须在仓库之外或由调用方保证不被提交）。
	Dir string

	// MemtableBytes 单个活跃内存表的字节上限，达到后冻结并刷盘。
	MemtableBytes int

	// BlockCacheBytes 数据块缓存的字节预算（LRU）。
	// 重启后稀疏索引与布隆常驻、块缓存有界，因此前后两次运行的
	// 每查询磁盘读次数口径一致，且常驻内存可控。
	BlockCacheBytes int64

	// BlockSize 数据块目标大小。
	BlockSize int

	// BloomFPRate SST 布隆过滤器目标误判率。
	BloomFPRate float64

	// L0Trigger L0 文件数达到该值触发 L0→L1 合并。
	L0Trigger int

	// LevelBaseBytes L1 的字节目标，L_i 目标为 Base*10^(i-1)。
	LevelBaseBytes int64

	// LevelMaxFiles 单层文件数软上限。
	LevelMaxFiles int

	// MaxLevels 最大层数（含 L0）。
	MaxLevels int

	// CommitInterval 组提交兜底周期；写入到达会立即唤醒一次提交。
	CommitInterval time.Duration

	// ReadOnly 为 true 时不启动后台刷盘/压缩与 WAL 提交线程，
	// 用于纯读压测：数据集静止，磁盘读计数只来自查询路径。
	ReadOnly bool
}

// DefaultOptions 返回面向本机验收负载的默认预算。
func DefaultOptions(dir string) *Options {
	return &Options{
		Dir:             dir,
		MemtableBytes:   32 << 20,
		BlockCacheBytes: 64 << 20,
		BlockSize:       16 << 10,
		BloomFPRate:     0.01,
		L0Trigger:       4,
		LevelBaseBytes:  64 << 20,
		LevelMaxFiles:   32,
		MaxLevels:       7,
		CommitInterval:  2 * time.Millisecond,
	}
}

func (o *Options) normalize() *Options {
	d := *o
	if d.MemtableBytes <= 0 {
		d.MemtableBytes = 32 << 20
	}
	if d.BlockCacheBytes < 0 {
		d.BlockCacheBytes = 64 << 20
	}
	if d.BlockSize <= 0 {
		d.BlockSize = 16 << 10
	}
	if d.BloomFPRate <= 0 || d.BloomFPRate >= 1 {
		d.BloomFPRate = 0.01
	}
	if d.L0Trigger <= 0 {
		d.L0Trigger = 4
	}
	if d.LevelBaseBytes <= 0 {
		d.LevelBaseBytes = 64 << 20
	}
	if d.LevelMaxFiles <= 0 {
		d.LevelMaxFiles = 32
	}
	if d.MaxLevels <= 0 {
		d.MaxLevels = 7
	}
	if d.CommitInterval <= 0 {
		d.CommitInterval = 2 * time.Millisecond
	}
	return &d
}

// LevelStat 是单层统计。
type LevelStat struct {
	Level int   `json:"level"`
	Files int   `json:"files"`
	Bytes int64 `json:"bytes"`
}

// Metrics 是引擎可观测快照，供压测与验收脚本采集。
type Metrics struct {
	IO            iocount.Snapshot `json:"io"`
	Cache         table.CacheStats `json:"cache"`
	MemtableBytes int64            `json:"memtable_bytes"`
	ActiveKeys    int              `json:"active_keys"`
	ImmTables     int              `json:"immutable_tables"`
	Levels        []LevelStat      `json:"levels"`
	SSTFiles      int              `json:"sst_files"`
	SSTBytes      int64            `json:"sst_bytes"`
	Flushes       int64            `json:"flushes"`
	Compactions   int64            `json:"compactions"`
}
