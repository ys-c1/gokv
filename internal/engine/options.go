// Package engine 在 memtable/WAL/SSTable/compact 之上组装完整的 LSM KV 引擎：
// 崩溃安全的 flush/compaction 提交协议、分块限流与自适应调度，保证后台整理
// 不形成前台读延迟尖刺，并在强杀重启后不丢不重、校验一致。
package engine

import (
	"sync/atomic"
	"time"
)

// 默认参数。
const (
	DefaultMemtableBytes   = 8 << 20   // 活跃 memtable 目标上限
	DefaultBlockTarget     = 64 << 10  // SST 数据块目标大小
	DefaultMaxOutputBytes  = 8 << 20   // compaction 输出分片目标大小
	DefaultCompactRateBps  = 512 << 20 // 整理写入速率上限（令牌桶），自适应倍率可下调
	DefaultCompactInterval = 250 * time.Millisecond
	DefaultL0Trigger       = 2
	manifestFileName       = "MANIFEST"
	walPrefix              = "wal-"
	walSuffix              = ".log"
	sstDirName             = "sst"
	lockFileName           = "LOCK"
)

// Options 控制引擎行为。零值会被填充为默认值。
type Options struct {
	// Dir 数据目录（必须位于真实磁盘文件系统；tmpfs 上无法复现磁盘竞争）。
	Dir string

	// MemtableBytes 活跃 memtable 字节上限，超过后由后台 flush 轮转。
	MemtableBytes int
	// BlockTarget SST 数据块目标载荷字节。
	BlockTarget int
	// MaxOutputBytes 一次 compaction 每个输出 SST 的目标字节。
	MaxOutputBytes int64
	// CompactRateBytesPerSec 整理路径写入速率上限；<=0 表示不限（仍有自适应让步）。
	CompactRateBytesPerSec int64
	// L0Trigger 自动整理时 L0 文件数阈值。
	L0Trigger int
	// AutoCompaction 是否启动后台定时整理循环。默认 false（由调用方驱动 CompactOnce）。
	AutoCompaction bool
	// CompactInterval 后台整理循环检查间隔。
	CompactInterval time.Duration

	// OnChunk 每个整理数据块写出后的测试钩子（可用于故障注入/同步）；生产为 nil。
	OnChunk func(stage string)
}

func (o *Options) withDefaults() {
	if o.MemtableBytes <= 0 {
		o.MemtableBytes = DefaultMemtableBytes
	}
	if o.BlockTarget <= 0 {
		o.BlockTarget = DefaultBlockTarget
	}
	if o.MaxOutputBytes <= 0 {
		o.MaxOutputBytes = DefaultMaxOutputBytes
	}
	if o.CompactRateBytesPerSec == 0 {
		o.CompactRateBytesPerSec = DefaultCompactRateBps
	}
	if o.L0Trigger <= 0 {
		o.L0Trigger = DefaultL0Trigger
	}
	if o.CompactInterval <= 0 {
		o.CompactInterval = DefaultCompactInterval
	}
}

// FileMeta 是版本中一个 SSTable 的元数据（不可变文件）。
type FileMeta struct {
	ID      uint64
	Level   int
	Path    string
	MinKey  string
	MaxKey  string
	Records uint64
	Bytes   int64
	MaxSeq  uint64
}

// Version 是某一时刻的分层文件集合快照；替换靠指针原子切换。
type Version struct {
	L0 []*FileMeta // 按 ID 升序（flush 先后）
	L1 []*FileMeta // 按 MinKey 升序，键区间互不重叠
}

// CompactReport 描述一次整理。
type CompactReport struct {
	Noop        bool
	Promoted    bool
	Inputs      []uint64
	Outputs     []*FileMeta
	InputBytes  int64
	OutputBytes int64
	RecordsIn   uint64
	RecordsOut  uint64
	Duration    time.Duration
	PacerWait   time.Duration
	Chunks      int64
}

// MetricsData 是指标快照。
type MetricsData struct {
	Reads               int64
	ReadErrors          int64
	Writes              int64
	WALBytesWritten     int64
	FlushBytesWritten   int64
	CompactBytesWritten int64
	CompactInputBytes   int64
	CompactRuns         int64
	CompactWaitNs       int64
	ReadP99Ns           int64
	ReadP999Ns          int64
}

// Metrics 是并发安全的计数器。
type Metrics struct {
	Reads               atomic.Int64
	ReadErrors          atomic.Int64
	Writes              atomic.Int64
	WALBytesWritten     atomic.Int64
	FlushBytesWritten   atomic.Int64
	CompactBytesWritten atomic.Int64
	CompactInputBytes   atomic.Int64
	CompactRuns         atomic.Int64
	CompactWaitNs       atomic.Int64
}

func (m *Metrics) snapshot(ring *latencyRing) MetricsData {
	d := MetricsData{
		Reads:               m.Reads.Load(),
		ReadErrors:          m.ReadErrors.Load(),
		Writes:              m.Writes.Load(),
		WALBytesWritten:     m.WALBytesWritten.Load(),
		FlushBytesWritten:   m.FlushBytesWritten.Load(),
		CompactBytesWritten: m.CompactBytesWritten.Load(),
		CompactInputBytes:   m.CompactInputBytes.Load(),
		CompactRuns:         m.CompactRuns.Load(),
		CompactWaitNs:       m.CompactWaitNs.Load(),
	}
	if ring != nil {
		d.ReadP99Ns = int64(ring.percentile(0.99))
		d.ReadP999Ns = int64(ring.percentile(0.999))
	}
	return d
}
