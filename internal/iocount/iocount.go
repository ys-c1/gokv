// Package iocount 统计引擎发起的磁盘 I/O 次数与字节数。
//
// 这里计数的是引擎在数据/元数据文件上发出的 read/pread 系统调用次数：
// 块缓存命中不会产生任何计数，因此“重启前后同一批查询的磁盘读次数”
// 可以用同一口径直接对比，不受操作系统页缓存冷热影响。
package iocount

import "sync/atomic"

// Counters 是一组原子计数器，可被多个读 goroutine 并发更新。
type Counters struct {
	Reads       atomic.Int64 // 读系统调用次数（每次 ReadAt/Read 计一次）
	ReadBytes   atomic.Int64 // 读取字节数
	Writes      atomic.Int64 // 写系统调用次数
	WriteBytes  atomic.Int64 // 写入字节数
	CacheHits   atomic.Int64 // 块缓存命中
	CacheMisses atomic.Int64 // 块缓存未命中（触发一次块读）
	BloomSkips  atomic.Int64 // 布隆过滤器判定不存在而跳过 SST 的次数
	Gets        atomic.Int64 // Get 调用次数
	PutOps      atomic.Int64 // Put/Delete 调用次数
}

// AddRead 记一次读调用。
func (c *Counters) AddRead(n int64) {
	c.Reads.Add(1)
	c.ReadBytes.Add(n)
}

// AddWrite 记一次写调用。
func (c *Counters) AddWrite(n int64) {
	c.Writes.Add(1)
	c.WriteBytes.Add(n)
}

// Snapshot 是计数器的不可变快照。
type Snapshot struct {
	Reads       int64 `json:"reads"`
	ReadBytes   int64 `json:"read_bytes"`
	Writes      int64 `json:"writes"`
	WriteBytes  int64 `json:"write_bytes"`
	CacheHits   int64 `json:"cache_hits"`
	CacheMisses int64 `json:"cache_misses"`
	BloomSkips  int64 `json:"bloom_skips"`
	Gets        int64 `json:"gets"`
	PutOps      int64 `json:"put_ops"`
}

// Snapshot 取当前值。
func (c *Counters) Snapshot() Snapshot {
	return Snapshot{
		Reads:       c.Reads.Load(),
		ReadBytes:   c.ReadBytes.Load(),
		Writes:      c.Writes.Load(),
		WriteBytes:  c.WriteBytes.Load(),
		CacheHits:   c.CacheHits.Load(),
		CacheMisses: c.CacheMisses.Load(),
		BloomSkips:  c.BloomSkips.Load(),
		Gets:        c.Gets.Load(),
		PutOps:      c.PutOps.Load(),
	}
}

// Reset 把所有计数清零（用于区分预热窗口与正式测量窗口）。
func (c *Counters) Reset() {
	c.Reads.Store(0)
	c.ReadBytes.Store(0)
	c.Writes.Store(0)
	c.WriteBytes.Store(0)
	c.CacheHits.Store(0)
	c.CacheMisses.Store(0)
	c.BloomSkips.Store(0)
	c.Gets.Store(0)
	c.PutOps.Store(0)
}
