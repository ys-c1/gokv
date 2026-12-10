package bloomcheck

import (
	"encoding/binary"
	"sort"
	"sync/atomic"
	"time"

	"gokv/internal/bloom"
)

// BlockSize 是模拟磁盘块大小（工单按磁盘块计数）。
const BlockSize = 4096

// ExtentBlocks 是退化读路径一次读取的连续块组数：粗粒度索引把
// 每 3 个块编成一个 extent，点查必须读整组，于是命中平均读 3 块。
const ExtentBlocks = 3

// BlockDevice 是只计数的内存块设备：ReadBlock 每被调用一次就记一次
// 磁盘块读。块数据常驻内存，测量的是“读路径发起了多少次块读”，
// 不引入真实 syscall 延迟。
type BlockDevice struct {
	blocks [][]byte
	reads  atomic.Int64
}

// NewBlockDevice 用给定块建设备。
func NewBlockDevice(blocks [][]byte) *BlockDevice {
	return &BlockDevice{blocks: blocks}
}

// ReadBlock 读取第 i 块并把块读计数加一。
func (d *BlockDevice) ReadBlock(i int) []byte {
	d.reads.Add(1)
	return d.blocks[i]
}

// Reads 返回累计块读次数。
func (d *BlockDevice) Reads() int64 { return d.reads.Load() }

// Blocks 返回块内容（共享底层切片，只读）。
func (d *BlockDevice) Blocks() [][]byte { return d.blocks }

// encodeRecord 把一条记录编码成自描述帧：
// [keylen u16][key][vallen u32][value]。
func encodeRecord(key string, val []byte) []byte {
	frame := make([]byte, 2+len(key)+4+len(val))
	binary.LittleEndian.PutUint16(frame[0:2], uint16(len(key)))
	copy(frame[2:], key)
	binary.LittleEndian.PutUint32(frame[2+len(key):][0:4], uint32(len(val)))
	copy(frame[2+len(key)+4:], val)
	return frame
}

// scanBlock 在一个块内顺序查找 key，返回值副本。
func scanBlock(block []byte, key string) ([]byte, bool) {
	off := 0
	for off+2 <= len(block) {
		kl := int(binary.LittleEndian.Uint16(block[off : off+2]))
		off += 2
		if kl <= 0 || off+kl+4 > len(block) {
			return nil, false
		}
		k := string(block[off : off+kl])
		off += kl
		vl := int(binary.LittleEndian.Uint32(block[off : off+4]))
		off += 4
		if vl < 0 || off+vl > len(block) {
			return nil, false
		}
		if k == key {
			return append([]byte(nil), block[off:off+vl]...), true
		}
		off += vl
	}
	return nil, false
}

// Table 是按块打包的有序表及其两级索引：
//   - BlockFirstKey：每个数据块的首键，构成稀疏块索引（二分定位候选块）；
//   - ExtentFirstKey/Extents：退化路径的粗粒度 extent 索引，每 ExtentBlocks 块一组。
type Table struct {
	Blocks         [][]byte
	BlockFirstKey  []string
	ExtentFirstKey []string
	Extents        [][]int
	KeyCount       int
}

// BuildTable 把 keys/vals 按 BlockSize 打包成块，并建立块/extent 索引。
// 要求 keys 有序（验收数据按 user:%08d 顺序生成）。
func BuildTable(keys []string, vals [][]byte, blockSize, extentSize int) *Table {
	t := &Table{KeyCount: len(keys)}
	var cur []byte
	flush := func() {
		if len(cur) > 0 {
			t.Blocks = append(t.Blocks, cur)
			cur = nil
		}
	}
	for i, k := range keys {
		frame := encodeRecord(k, vals[i])
		if len(cur)+len(frame) > blockSize && len(cur) > 0 {
			flush()
		}
		if cur == nil {
			cur = make([]byte, 0, blockSize)
		}
		cur = append(cur, frame...)
	}
	flush()

	for _, b := range t.Blocks {
		if k, ok := firstKeyInBlock(b); ok {
			t.BlockFirstKey = append(t.BlockFirstKey, k)
		} else {
			t.BlockFirstKey = append(t.BlockFirstKey, "")
		}
	}
	for b := 0; b < len(t.Blocks); b += extentSize {
		end := b + extentSize
		if end > len(t.Blocks) {
			end = len(t.Blocks)
		}
		group := make([]int, 0, end-b)
		for x := b; x < end; x++ {
			group = append(group, x)
		}
		t.Extents = append(t.Extents, group)
		t.ExtentFirstKey = append(t.ExtentFirstKey, t.BlockFirstKey[b])
	}
	return t
}

func firstKeyInBlock(block []byte) (string, bool) {
	if len(block) < 2 {
		return "", false
	}
	kl := int(binary.LittleEndian.Uint16(block[0:2]))
	if kl <= 0 || 2+kl > len(block) {
		return "", false
	}
	return string(block[2 : 2+kl]), true
}

// candidateBlock 用稀疏块索引二分找到 key 应在的块（最后一个首键 ≤ key 的块）。
func (t *Table) candidateBlock(key string) int {
	i := sort.SearchStrings(t.BlockFirstKey, key)
	b := i - 1
	if b < 0 {
		b = 0
	}
	if b >= len(t.Blocks) {
		b = len(t.Blocks) - 1
	}
	return b
}

// candidateExtent 用粗粒度 extent 索引二分定位 key 应在的 extent。
func (t *Table) candidateExtent(key string) int {
	i := sort.SearchStrings(t.ExtentFirstKey, key)
	e := i - 1
	if e < 0 {
		e = 0
	}
	if e >= len(t.Extents) {
		e = len(t.Extents) - 1
	}
	return e
}

// LatencyStats 是一批查询延迟的分位统计（单位毫秒）。
type LatencyStats struct {
	N       int     `json:"n"`
	P50MS   float64 `json:"p50_ms"`
	P95MS   float64 `json:"p95_ms"`
	P99MS   float64 `json:"p99_ms"`
	P999MS  float64 `json:"p999_ms"`
	MaxMS   float64 `json:"max_ms"`
	Over4MS int     `json:"over_4ms"`
}

// StatsFromDurations 计算分位数（样本已按需要排序由调用方保证或这里排序）。
func StatsFromDurations(d []time.Duration) LatencyStats {
	if len(d) == 0 {
		return LatencyStats{}
	}
	sorted := append([]time.Duration(nil), d...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	pick := func(q float64) time.Duration {
		idx := int(float64(len(sorted)-1) * q)
		return sorted[idx]
	}
	var over int
	for _, x := range sorted {
		if x > 4*time.Millisecond {
			over++
		}
	}
	return LatencyStats{
		N:       len(sorted),
		P50MS:   float64(pick(0.50).Nanoseconds()) / 1e6,
		P95MS:   float64(pick(0.95).Nanoseconds()) / 1e6,
		P99MS:   float64(pick(0.99).Nanoseconds()) / 1e6,
		P999MS:  float64(pick(0.999).Nanoseconds()) / 1e6,
		MaxMS:   float64(sorted[len(sorted)-1].Nanoseconds()) / 1e6,
		Over4MS: over,
	}
}

// PathMetrics 是一条读路径在同一查询序列上的实测指标。
type PathMetrics struct {
	FilterPositive      int          `json:"filter_positive"`
	FalsePositivePasses int          `json:"false_positive_passes"`
	TrueHitQueries      int          `json:"true_hit_queries"`
	TotalBlockReads     int64        `json:"total_block_reads"`
	ReadsPerQuery       float64      `json:"reads_per_query"`
	HitBlockReads       int64        `json:"hit_block_reads"`
	BlocksPerTrueHit    float64      `json:"blocks_per_true_hit"`
	AbsentBlockReads    int64        `json:"absent_block_reads"`
	Latency             LatencyStats `json:"latency"`
}

// FixedPath 是热修后的读路径：internal/bloom.Filter 门控 + 精确块索引，
// 每个过滤器阳性查询只读 1 个候选块；过滤器阴性直接 0 块。
type FixedPath struct {
	device *BlockDevice
	table  *Table
	filter *bloom.Filter
}

// NewFixedPath 组装修复后读路径。
func NewFixedPath(table *Table, filter *bloom.Filter) *FixedPath {
	return &FixedPath{device: NewBlockDevice(table.Blocks), table: table, filter: filter}
}

// Device 暴露块设备计数器。
func (p *FixedPath) Device() *BlockDevice { return p.device }

// Get 执行一次点查，返回是否找到、块读次数与耗时。
func (p *FixedPath) Get(key string) (found bool, blocks int, lat time.Duration) {
	start := time.Now()
	defer func() { lat = time.Since(start) }()
	if !p.filter.MayContain(key) {
		return false, 0, lat
	}
	b := p.table.candidateBlock(key)
	block := p.device.ReadBlock(b)
	if _, ok := scanBlock(block, key); ok {
		return true, 1, lat
	}
	return false, 1, lat
}

// LegacyPath 是工单退化读路径的模型：LegacyFilter 门控 + 粗粒度 extent，
// 过滤器阳性时读整个 extent（典型 3 块）再扫描。
type LegacyPath struct {
	device *BlockDevice
	table  *Table
	filter *LegacyFilter
}

// NewLegacyPath 组装退化读路径。
func NewLegacyPath(table *Table, filter *LegacyFilter) *LegacyPath {
	return &LegacyPath{device: NewBlockDevice(table.Blocks), table: table, filter: filter}
}

// Device 暴露块设备计数器。
func (p *LegacyPath) Device() *BlockDevice { return p.device }

// Get 执行一次退化点查。粗粒度索引的 I/O 单位是整个 extent：
// 先把组内所有块都读入（每块计一次块读），再逐块扫描，
// 因此无论键落在组内哪一块，真实命中的块读都约等于 extent 大小（典型 3）。
func (p *LegacyPath) Get(key string) (found bool, blocks int, lat time.Duration) {
	start := time.Now()
	defer func() { lat = time.Since(start) }()
	if !p.filter.MayContain(key) {
		return false, 0, lat
	}
	e := p.table.candidateExtent(key)
	for _, b := range p.table.Extents[e] {
		block := p.device.ReadBlock(b)
		blocks++
		if _, ok := scanBlock(block, key); ok {
			found = true
		}
	}
	return found, blocks, lat
}

// RunReadComparison 在同一查询序列上跑两条路径并汇总指标。
// existing[i] 表示第 i 个查询的键确实在表中。
func RunReadComparison(table *Table, fixed *bloom.Filter, legacy *LegacyFilter, queries []string, existing []bool) (legacyM, fixedM PathMetrics, fixedLat []time.Duration, legacyLat []time.Duration) {
	lp := NewLegacyPath(table, legacy)
	fp := NewFixedPath(table, fixed)

	legacyLat = make([]time.Duration, 0, len(queries))
	fixedLat = make([]time.Duration, 0, len(queries))
	for i, q := range queries {
		lFound, lBlocks, lLat := lp.Get(q)
		legacyLat = append(legacyLat, lLat)
		legacyM.TotalBlockReads += int64(lBlocks)
		if existing[i] {
			legacyM.TrueHitQueries++
			legacyM.HitBlockReads += int64(lBlocks)
			if lBlocks > 0 {
				legacyM.FilterPositive++
			}
			_ = lFound
		} else {
			if lBlocks > 0 {
				legacyM.FalsePositivePasses++
				legacyM.AbsentBlockReads += int64(lBlocks)
				legacyM.FilterPositive++
			}
		}

		fFound, fBlocks, fLat := fp.Get(q)
		fixedLat = append(fixedLat, fLat)
		fixedM.TotalBlockReads += int64(fBlocks)
		if existing[i] {
			fixedM.TrueHitQueries++
			fixedM.HitBlockReads += int64(fBlocks)
			if fBlocks > 0 {
				fixedM.FilterPositive++
			}
			_ = fFound
		} else {
			if fBlocks > 0 {
				fixedM.FalsePositivePasses++
				fixedM.AbsentBlockReads += int64(fBlocks)
				fixedM.FilterPositive++
			}
		}
	}
	q := float64(len(queries))
	legacyM.ReadsPerQuery = float64(legacyM.TotalBlockReads) / q
	fixedM.ReadsPerQuery = float64(fixedM.TotalBlockReads) / q
	if legacyM.TrueHitQueries > 0 {
		legacyM.BlocksPerTrueHit = float64(legacyM.HitBlockReads) / float64(legacyM.TrueHitQueries)
	}
	if fixedM.TrueHitQueries > 0 {
		fixedM.BlocksPerTrueHit = float64(fixedM.HitBlockReads) / float64(fixedM.TrueHitQueries)
	}
	legacyM.Latency = StatsFromDurations(legacyLat)
	fixedM.Latency = StatsFromDurations(fixedLat)
	return legacyM, fixedM, fixedLat, legacyLat
}
