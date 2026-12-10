package engine

import (
	"bytes"
	"context"
	"fmt"
	"math"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"gokv/internal/tier"
)

// KeyOf 是验收负载的确定性键编码（k + 7 位序号）。
func KeyOf(n int) string { return fmt.Sprintf("k%07d", n) }

// canonicalPrefix 是值的自校验前缀。
func canonicalPrefix(n int) string { return fmt.Sprintf("v%07d-", n) }

// CanonicalValue 生成键 n 的标准值：前缀编码键号，填充字节由 (位置,键号)
// 确定性派生。种子与所有写者都写同一标准值，因此任意时刻读到的值都必须
// 逐字节等于它（可检测块损坏、撕裂读、错键与版本错乱）。
func CanonicalValue(n, valueBytes int) []byte {
	if valueBytes < 16 {
		valueBytes = 64
	}
	v := make([]byte, valueBytes)
	prefix := canonicalPrefix(n)
	copy(v, prefix)
	for i := len(prefix); i < valueBytes; i++ {
		v[i] = byte('A' + (i+n)%26)
	}
	return v
}

// CheckValue 校验返回值是否为键 n 的合法标准值。
func CheckValue(n int, v []byte, valueBytes int) bool {
	if valueBytes < 16 {
		valueBytes = 64
	}
	if len(v) != valueBytes {
		return false
	}
	prefix := []byte(canonicalPrefix(n))
	if len(v) < len(prefix) || !bytes.Equal(v[:len(prefix)], prefix) {
		return false
	}
	for i := len(prefix); i < valueBytes; i++ {
		if want := byte('A' + (i+n)%26); v[i] != want {
			return false
		}
	}
	return true
}

// WorkloadConfig 描述一次确定性 SLO 负载。
type WorkloadConfig struct {
	Dir             string
	Keys            int
	ValueBytes      int
	Readers         int
	Writers         int
	Duration        time.Duration
	MemtableBytes   int
	BlockCacheBytes int64
	LevelBaseBytes  int64
	L0Trigger       int
	SwitchGap       time.Duration
	// Seed 是否在测量前直接构造 L1..L7 的 8 层边界布局。
	Seed bool
	// SeedFilesPerLevel 每层种子文件数。
	SeedFilesPerLevel int
	// DrainTimeout 测量结束后等待整理稳定的上限。
	DrainTimeout time.Duration
	// SyncWrites 是否 fsync 每次写。
	SyncWrites bool
}

func (c *WorkloadConfig) normalize() {
	if c.Keys <= 0 {
		c.Keys = 40000
	}
	if c.ValueBytes < 16 {
		c.ValueBytes = 64
	}
	if c.Readers <= 0 {
		c.Readers = 6
	}
	if c.Writers <= 0 {
		c.Writers = 2
	}
	if c.Duration <= 0 {
		c.Duration = 5 * time.Second
	}
	if c.SeedFilesPerLevel <= 0 {
		c.SeedFilesPerLevel = 2
	}
	if c.DrainTimeout <= 0 {
		c.DrainTimeout = 60 * time.Second
	}
}

// WorkloadResult 是一次负载的全部测量结果（JSON 报告由 cmd 序列化）。
type WorkloadResult struct {
	Duration time.Duration

	Keys       int
	ValueBytes int
	Readers    int
	Writers    int
	Seeded     bool

	Reads       int64
	ReadErrors  int64
	ValueErrors int64
	WriteOps    int64
	WriteErrors int64

	P50  time.Duration
	P99  time.Duration
	P999 time.Duration
	Max  time.Duration

	Switches          int64
	Decisions         int64
	SwitchPerS        float64
	FirstWindowP99    time.Duration
	LastWindowP99     time.Duration
	FirstWindowSwPerS float64
	LastWindowSwPerS  float64

	Depth       int
	MaxOccupied int
	Levels      []LevelStat

	ResidentMB     float64
	ResidentPeakMB float64
	HeapInuseMB    float64
	CompactBytes   int64
	CacheBytes     int64
	MemtableBytes  int64

	ReopenOK      bool
	ReopenChecked int
	ReopenBad     int
	FirstBadKey   string
}

// latencyHist 是 1µs 分辨率的定容延迟直方图（约 2MB/个），
// 避免保存数百万个延迟样本导致内存随请求数增长。
type latencyHist struct {
	mu       sync.Mutex
	buckets  []uint64
	overflow uint64
	count    uint64
	sumNs    int64
	maxNs    int64
}

const histMaxUs = 262144

func newLatencyHist() *latencyHist {
	return &latencyHist{buckets: make([]uint64, histMaxUs+1)}
}

func (h *latencyHist) record(d time.Duration) {
	us := int64(d / time.Microsecond)
	if us < 0 {
		us = 0
	}
	h.mu.Lock()
	h.count++
	h.sumNs += int64(d)
	if int64(d) > h.maxNs {
		h.maxNs = int64(d)
	}
	if us > histMaxUs {
		h.overflow++
	} else {
		h.buckets[us]++
	}
	h.mu.Unlock()
}

func (h *latencyHist) percentile(q float64) time.Duration {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.count == 0 {
		return 0
	}
	target := uint64(math.Ceil(q * float64(h.count)))
	var cum uint64
	for us, c := range h.buckets {
		cum += c
		if cum >= target {
			return time.Duration(us) * time.Microsecond
		}
	}
	// 落在溢出桶的极慢样本：用 max 近似。
	return time.Duration(h.maxNs)
}

func (h *latencyHist) max() time.Duration {
	h.mu.Lock()
	defer h.mu.Unlock()
	return time.Duration(h.maxNs)
}

// switchRecorder 统计稳定选择器决策/切换，并记录切换时刻用于首/尾窗口速率。
// Freeze 后（测量窗口结束、进入 Drain 阶段）不再计数，保证切换率只反映
// 正式测量窗口，不被收尾整理的级联切换污染。
type switchRecorder struct {
	mu        sync.Mutex
	start     time.Time
	frozen    atomic.Bool
	decisions int64
	switches  int64
	events    []time.Duration
}

func (r *switchRecorder) trace(d tier.Decision) {
	if r.frozen.Load() {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.decisions++
	if d.Switched {
		r.switches++
		r.events = append(r.events, time.Since(r.start))
	}
}

func (r *switchRecorder) freeze() { r.frozen.Store(true) }

func (r *switchRecorder) snapshot() (decisions, switches int64, events []time.Duration) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.decisions, r.switches, append([]time.Duration(nil), r.events...)
}

func (r *switchRecorder) windowRates(duration time.Duration) (first, last float64) {
	_, _, events := r.snapshot()
	q := duration / 4
	var nf, nl int
	for _, e := range events {
		if e < q {
			nf++
		}
		if e >= 3*q {
			nl++
		}
	}
	return float64(nf) / q.Seconds(), float64(nl) / q.Seconds()
}

// SeedDepth8 在 dir 中直接构造 L1..L7 的分层种子布局（每层
// filesPerLevel 个互不重叠的有序文件，键空间按层连续切分），
// 使验收负载从第一个读请求起就处于 8 层边界。
func SeedDepth8(dir string, o Options, keys, valueBytes, filesPerLevel int) error {
	if filesPerLevel <= 0 {
		filesPerLevel = 2
	}
	seedOpts := o.normalize()
	seedOpts.Dir = dir
	seedOpts.Background = false
	seedOpts.SelectTrace = nil
	db, err := Open(dir, seedOpts)
	if err != nil {
		return err
	}
	defer db.Close()

	const seedLevels = 7 // L1..L7
	per := keys / seedLevels
	for l := 1; l <= seedLevels && l < seedOpts.MaxLevels; l++ {
		start := (l - 1) * per
		end := l * per
		if l == seedLevels {
			end = keys
		}
		if end <= start {
			continue
		}
		var metas []FileMeta
		for f := 0; f < filesPerLevel; f++ {
			fs := start + (end-start)*f/filesPerLevel
			fe := start + (end-start)*(f+1)/filesPerLevel
			if fe <= fs {
				continue
			}
			recs := make([]Record, 0, fe-fs)
			for n := fs; n < fe; n++ {
				recs = append(recs, Record{
					Seq:   uint64(n + 1),
					Key:   KeyOf(n),
					Value: CanonicalValue(n, valueBytes),
				})
			}
			meta, werr := db.writeSeedSST(l, recs)
			if werr != nil {
				return werr
			}
			metas = append(metas, *meta)
		}
		if len(metas) > 0 {
			if aerr := db.appendEdit(Edit{Kind: KindCompact, OutLevel: l, Outputs: metas}); aerr != nil {
				return aerr
			}
		}
	}
	return nil
}

// writeSeedSST 写一个指定层的种子 SST（不落内存版本，清单是唯一来源）。
func (db *DB) writeSeedSST(level int, recs []Record) (*FileMeta, error) {
	id := db.nextID.Add(1)
	tmpPath := fmt.Sprintf("%s/%s", db.dir, tmpName(id))
	finalPath := fmt.Sprintf("%s/%s", db.dir, sstName(id))
	if err := WriteFile(tmpPath, recs, db.opts.BlockTarget, db.opts.BloomFPRate); err != nil {
		_ = os.Remove(tmpPath)
		return nil, err
	}
	if err := os.Rename(tmpPath, finalPath); err != nil {
		_ = os.Remove(tmpPath)
		return nil, err
	}
	if err := syncDir(db.dir); err != nil {
		return nil, err
	}
	st, err := os.Stat(finalPath)
	if err != nil {
		return nil, err
	}
	meta := &FileMeta{
		ID: id, Level: level, Name: sstName(id),
		Records: uint64(len(recs)), Bytes: st.Size(),
	}
	if len(recs) > 0 {
		meta.MinKey = recs[0].Key
		meta.MaxKey = recs[len(recs)-1].Key
		for _, r := range recs {
			if r.Seq > meta.MaxSeq {
				meta.MaxSeq = r.Seq
			}
		}
	}
	return meta, nil
}

// RunWorkload 执行一次确定性混合读写负载并返回完整测量结果。
func RunWorkload(cfg WorkloadConfig) (*WorkloadResult, error) {
	cfg.normalize()
	o := DefaultOptions(cfg.Dir)
	o.MemtableBytes = cfg.MemtableBytes
	if cfg.BlockCacheBytes > 0 {
		o.BlockCacheBytes = cfg.BlockCacheBytes
	}
	if cfg.LevelBaseBytes > 0 {
		o.LevelBaseBytes = cfg.LevelBaseBytes
	}
	if cfg.L0Trigger > 0 {
		o.L0Trigger = cfg.L0Trigger
	}
	if cfg.SwitchGap > 0 {
		o.SwitchGap = cfg.SwitchGap
	}
	o.SyncWrites = cfg.SyncWrites
	o.Background = true

	if cfg.Seed {
		if err := SeedDepth8(cfg.Dir, o, cfg.Keys, cfg.ValueBytes, cfg.SeedFilesPerLevel); err != nil {
			return nil, fmt.Errorf("构造 8 层种子失败: %w", err)
		}
	}

	rec := &switchRecorder{}
	o.SelectTrace = rec.trace
	rec.start = time.Now()

	db, err := Open(cfg.Dir, o)
	if err != nil {
		return nil, fmt.Errorf("打开引擎失败: %w", err)
	}

	start := time.Now()
	deadline := start.Add(cfg.Duration)
	hist := newLatencyHist()
	var quarter [4]*latencyHist
	for i := range quarter {
		quarter[i] = newLatencyHist()
	}

	var reads, readErrs, valueErrs, writeOps, writeErrs atomic.Int64
	var wg sync.WaitGroup

	// 读者：确定性随机键，值逐字节自校验；延迟进全局直方图与所属季度窗口。
	for r := 0; r < cfg.Readers; r++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			rng := splitMix64(0x1234_5678 ^ uint64(id+1)*0x9e3779b9)
			for time.Now().Before(deadline) {
				rng = splitMix64(rng)
				n := int(rng % uint64(cfg.Keys))
				k := KeyOf(n)
				t0 := time.Now()
				v, gerr := db.Get(k)
				lat := time.Since(t0)
				hist.record(lat)
				q := int(time.Since(start) / (cfg.Duration / 4))
				if q > 3 {
					q = 3
				}
				if q < 0 {
					q = 0
				}
				quarter[q].record(lat)

				if gerr != nil {
					readErrs.Add(1)
					continue
				}
				reads.Add(1)
				if !CheckValue(n, v, cfg.ValueBytes) {
					valueErrs.Add(1)
				}
			}
		}(r)
	}

	// 写者：反复写入与种子相同的标准值（覆盖路径全部经过 WAL/memtable/
	// flush/compaction），内容确定性可校验。
	for w := 0; w < cfg.Writers; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			rng := splitMix64(0xabcdef ^ uint64(id+1)*0xbf58476d)
			for time.Now().Before(deadline) {
				rng = splitMix64(rng)
				n := int(rng % uint64(cfg.Keys))
				if werr := db.Put(KeyOf(n), CanonicalValue(n, cfg.ValueBytes)); werr != nil {
					writeErrs.Add(1)
					continue
				}
				writeOps.Add(1)
			}
		}(w)
	}
	wg.Wait()
	actual := time.Since(start)
	// 测量窗口结束：冻结切换统计，之后的 Drain 整理不计入 SLO 切换率。
	rec.freeze()

	// 静止：推进整理到无候选并刷出活跃内存表，固定布局后再测内存/重开。
	drainCtx, cancel := context.WithTimeout(context.Background(), cfg.DrainTimeout)
	_ = db.Drain(drainCtx, cfg.DrainTimeout)
	cancel()
	if ferr := db.Flush(); ferr != nil {
		return nil, fmt.Errorf("收尾刷盘失败: %w", ferr)
	}
	m := db.Metrics()
	rssMB, hwmMB := procRSSMB()
	heapMB := procHeapInuseMB()
	compactBytes := m.CompactBytes
	cacheBytes := m.CacheBytes
	memBytes := m.MemtableBytes
	levels := m.Levels

	if cerr := db.Close(); cerr != nil {
		return nil, fmt.Errorf("关闭引擎失败: %w", cerr)
	}

	// 重开并对整个键空间逐键精确核对（这是「读到的值一致」的最终证据；
	// 只核对真正写入过的键——本负载所有 Keys 都由种子全覆盖）。
	res := &WorkloadResult{
		Duration:       actual,
		Keys:           cfg.Keys,
		ValueBytes:     cfg.ValueBytes,
		Readers:        cfg.Readers,
		Writers:        cfg.Writers,
		Seeded:         cfg.Seed,
		Reads:          reads.Load(),
		ReadErrors:     readErrs.Load(),
		ValueErrors:    valueErrs.Load(),
		WriteOps:       writeOps.Load(),
		WriteErrors:    writeErrs.Load(),
		P50:            hist.percentile(0.50),
		P99:            hist.percentile(0.99),
		P999:           hist.percentile(0.999),
		Max:            hist.max(),
		Depth:          m.Depth,
		MaxOccupied:    m.MaxOccupied,
		Levels:         levels,
		ResidentMB:     rssMB,
		ResidentPeakMB: hwmMB,
		HeapInuseMB:    heapMB,
		CompactBytes:   compactBytes,
		CacheBytes:     cacheBytes,
		MemtableBytes:  memBytes,
	}
	dec, sw, _ := rec.snapshot()
	res.Decisions = dec
	res.Switches = sw
	if actual.Seconds() > 0 {
		res.SwitchPerS = float64(sw) / actual.Seconds()
	}
	res.FirstWindowP99 = quarter[0].percentile(0.99)
	res.LastWindowP99 = quarter[3].percentile(0.99)
	res.FirstWindowSwPerS, res.LastWindowSwPerS = rec.windowRates(actual)

	ro, oerr := Open(cfg.Dir, func() Options {
		ro := DefaultOptions(cfg.Dir)
		ro.Background = false
		ro.SyncWrites = true
		ro.BlockCacheBytes = o.BlockCacheBytes
		return ro
	}())
	if oerr != nil {
		res.ReopenOK = false
		res.ReopenBad = cfg.Keys
		res.FirstBadKey = "Open: " + oerr.Error()
		return res, nil
	}
	bad := 0
	firstBad := ""
	for n := 0; n < cfg.Keys; n++ {
		v, gerr := ro.Get(KeyOf(n))
		if gerr != nil {
			bad++
			if firstBad == "" {
				firstBad = KeyOf(n) + ": " + gerr.Error()
			}
			if bad > 64 {
				break
			}
			continue
		}
		if !CheckValue(n, v, cfg.ValueBytes) {
			bad++
			if firstBad == "" {
				firstBad = KeyOf(n) + ": value mismatch"
			}
			if bad > 64 {
				break
			}
		}
	}
	_ = ro.Close()
	res.ReopenChecked = cfg.Keys
	res.ReopenBad = bad
	res.FirstBadKey = firstBad
	res.ReopenOK = bad == 0
	return res, nil
}
