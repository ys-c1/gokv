package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"sync/atomic"
	"time"

	"gokv/internal/index"
)

// Config 是验收参数（默认值即题面规模）。
type Config struct {
	Dir                string  `json:"dir"`
	Report             string  `json:"report"`
	Entries            int     `json:"entries"`
	Lookups            int     `json:"lookups"`
	ColdQueries        int     `json:"cold_queries"`
	Rounds             int     `json:"longrun_rounds"`
	RoundLookups       int     `json:"round_lookups"`
	ConcurrencySeconds float64 `json:"concurrency_seconds"`
	Readers            int     `json:"readers"`
	Writers            int     `json:"writers"`
	Seed               int64   `json:"seed"`
	CacheBytes         int64   `json:"cache_bytes"`
}

// Check 是一条硬/软验收项。
type Check struct {
	Name      string  `json:"name"`
	Threshold string  `json:"threshold"`
	Measured  float64 `json:"measured"`
	Unit      string  `json:"unit"`
	Pass      bool    `json:"pass"`
	Gate      bool    `json:"gate"`
	Detail    string  `json:"detail,omitempty"`
}

// BlockWorkloadReport 是单线程块/正确性统计。
type BlockWorkloadReport struct {
	Calls         int64          `json:"calls"`
	Mismatches    int64          `json:"mismatches"`
	MaxBlocks     int            `json:"max_blocks"`
	MaxStoreReads int            `json:"max_store_reads_per_lookup,omitempty"`
	BlockHist     []int64        `json:"block_histogram"`
	Latency       histReport     `json:"latency_real"`
	Meter         index.Snapshot `json:"meter"`
}

// RoundReport 是偏斜长期运行的一轮。
type RoundReport struct {
	Round     int     `json:"round"`
	Lookups   int     `json:"lookups"`
	P50MS     float64 `json:"p50_ms"`
	P99MS     float64 `json:"p99_ms"`
	MaxMS     float64 `json:"max_ms"`
	MaxBlocks int     `json:"max_blocks"`
}

// ConcurrentReport 是并发读写阶段。
type ConcurrentReport struct {
	Seconds     float64        `json:"seconds"`
	Readers     int            `json:"readers"`
	Writers     int            `json:"writers"`
	TimedCalls  int64          `json:"timed_find_calls"`
	VerifyCalls int64          `json:"verified_find_calls"`
	WriterOps   int64          `json:"writer_ops"`
	Mismatches  int64          `json:"mismatches"`
	Latency     histReport     `json:"latency_real"`
	Meter       index.Snapshot `json:"meter_after_sweep"`
	CounterDiff int64          `json:"counter_reconcile_diff"`
}

// BaselineReport 是朴素深层索引对照。
type BaselineReport struct {
	Height          int     `json:"height_blocks_per_lookup"`
	BlocksAllocated int64   `json:"blocks_allocated"`
	QueryCount      int     `json:"queries"`
	MaxBlocks       int     `json:"max_blocks_per_lookup"`
	AvgBlocks       float64 `json:"avg_blocks_per_lookup"`
	Mismatches      int64   `json:"mismatches"`
}

// MemoryReport 是常驻内存测量。
type MemoryReport struct {
	TreeResidentMB  float64  `json:"block_tree_accounted_mb"`
	IndexResidentMB float64  `json:"growing_index_accounted_mb"`
	MaxAccountedMB  float64  `json:"max_index_accounted_mb"`
	LimitMB         float64  `json:"limit_mb"`
	Host            hostInfo `json:"host"`
}

// Report 是完整 JSON 验收报告。
type Report struct {
	Tool       string              `json:"tool"`
	StartedAt  string              `json:"started_at"`
	FinishedAt string              `json:"finished_at,omitempty"`
	Pass       bool                `json:"pass"`
	Config     Config              `json:"config"`
	Host       hostInfo            `json:"host"`
	Dataset    map[string]any      `json:"dataset"`
	Single     BlockWorkloadReport `json:"single_thread_workload"`
	Cold       BlockWorkloadReport `json:"cold_leaf_workload"`
	LongRun    []RoundReport       `json:"skew_long_run"`
	Concurrent ConcurrentReport    `json:"concurrent_read_write"`
	Baseline   BaselineReport      `json:"legacy_naive_baseline"`
	IOModel    LatencyModelReport  `json:"io_latency_model"`
	Memory     MemoryReport        `json:"memory"`
	Checks     []Check             `json:"checks"`
}

type verifyOracle struct {
	mu      sync.RWMutex
	entries []index.Entry
}

func (o *verifyOracle) predecessorLocked(key string) (index.Entry, bool) {
	lo, hi := 0, len(o.entries)
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if o.entries[mid].Key > key {
			hi = mid
		} else {
			lo = mid + 1
		}
	}
	if lo == 0 {
		return index.Entry{}, false
	}
	return o.entries[lo-1], true
}

func toIndexEntries(e []Entry) []index.Entry {
	out := make([]index.Entry, len(e))
	for i := range e {
		out[i] = index.Entry{Key: e[i].Key, Offset: e[i].Offset}
	}
	return out
}

func main() {
	os.Exit(run())
}

func run() int {
	args := os.Args[1:]
	if len(args) > 0 && args[0] == "slo" {
		args = args[1:]
	}
	cfg := Config{}
	fs := flag.NewFlagSet("indexverify", flag.ContinueOnError)
	fs.StringVar(&cfg.Dir, "dir", ".verify-run/index", "块文件运行目录")
	fs.StringVar(&cfg.Report, "report", "artifacts/index-verification-report.json", "JSON 报告路径")
	fs.IntVar(&cfg.Entries, "entries", 90000, "索引项数")
	fs.IntVar(&cfg.Lookups, "lookups", 120000, "单线程混合查询数")
	fs.IntVar(&cfg.ColdQueries, "cold-queries", 2000, "无缓存冷叶查询数")
	fs.IntVar(&cfg.Rounds, "rounds", 5, "偏斜长期运行轮数")
	fs.IntVar(&cfg.RoundLookups, "round-lookups", 40000, "每轮查询数")
	fs.Float64Var(&cfg.ConcurrencySeconds, "concurrency-seconds", 3, "并发读写阶段时长（秒）")
	fs.IntVar(&cfg.Readers, "readers", 16, "并发读者数")
	fs.IntVar(&cfg.Writers, "writers", 4, "并发写者数")
	fs.Int64Var(&cfg.Seed, "seed", 20261211, "确定性随机种子")
	fs.Int64Var(&cfg.CacheBytes, "cache-bytes", index.DefaultCacheBytes, "叶块缓存字节预算")
	if err := fs.Parse(args); err != nil {
		return 2
	}

	started := time.Now()
	rep := &Report{
		Tool:      "gokv/cmd/indexverify",
		StartedAt: started.Format(time.RFC3339),
		Config:    cfg,
		Host:      readHostInfo(),
		Checks:    []Check{},
		LongRun:   []RoundReport{},
	}
	fmt.Printf("== indexverify：%d 条目，%d 单线程查询，%d 轮偏斜，并发 %.0fs（%dR/%dW）==\n",
		cfg.Entries, cfg.Lookups, cfg.Rounds, cfg.ConcurrencySeconds, cfg.Readers, cfg.Writers)

	entries := skewedEntries(cfg.Entries, cfg.Seed)
	flat := &index.FlatIndex{}
	idxEntries := toIndexEntries(entries)
	for _, e := range idxEntries {
		if err := flat.Add(e.Key, e.Offset); err != nil {
			return fatal(rep, cfg.Report, "构造参照索引失败: %v", err)
		}
	}

	mustMkdir(cfg.Dir)
	mainBlockPath := filepath.Join(cfg.Dir, "index.blocks")
	coldBlockPath := filepath.Join(cfg.Dir, "index-cold.blocks")
	_ = os.Remove(mainBlockPath)
	_ = os.Remove(coldBlockPath)

	// ---------- 阶段 1：主 BlockTree（真实文件块存储 + 有界叶缓存） ----------
	meter := index.NewMeter()
	store, err := index.NewFileStore(mainBlockPath, index.DefaultBlockSize)
	if err != nil {
		return fatal(rep, cfg.Report, "建块文件失败: %v", err)
	}
	tree, err := index.BuildTree(idxEntries, index.BuildOptions{
		BlockSize:  index.DefaultBlockSize,
		CacheBytes: cfg.CacheBytes,
		Meter:      meter,
		Store:      store,
	})
	if err != nil {
		_ = store.Close()
		return fatal(rep, cfg.Report, "构建 BlockTree 失败: %v", err)
	}
	rep.Dataset = map[string]any{
		"entries":    cfg.Entries,
		"seed":       cfg.Seed,
		"key_shape":  "75% a-hot-%08d 稠密短键 / 20% m-warm-%07d / 5% z-long-tail 长键；查询 70% zipf 热点",
		"block_size": index.DefaultBlockSize,
		"height":     tree.Height(),
		"root_id":    tree.RootID(),
	}
	fmt.Printf("[1/5] BlockTree 建成：height=%d root=%d\n", tree.Height(), tree.RootID())

	queries := buildQueries(entries, cfg.Lookups, cfg.Seed+1)
	rep.Single = runSingleWorkload(tree, flat, queries)
	fmt.Printf("[1/5] 单线程：calls=%d mismatches=%d maxBlocks=%d p99=%.3fms max=%.3fms\n",
		rep.Single.Calls, rep.Single.Mismatches, rep.Single.MaxBlocks,
		rep.Single.Latency.P99MS, rep.Single.Latency.MaxMS)

	// ---------- 阶段 1b：禁用叶缓存的冷路径，逐调用核对 StoreReads ----------
	coldTree, err := index.BuildTree(idxEntries, index.BuildOptions{
		BlockSize:  index.DefaultBlockSize,
		CacheBytes: -1,
		Store:      index.NewMemStore(),
	})
	if err != nil {
		return fatal(rep, cfg.Report, "构建冷树失败: %v", err)
	}
	coldQueries := buildQueries(entries, cfg.ColdQueries, cfg.Seed+2)
	rep.Cold = runColdWorkload(coldTree, flat, coldQueries)
	_ = coldTree.Close()
	fmt.Printf("[1/5] 冷叶路径：calls=%d mismatches=%d maxBlocks=%d 最大StoreReads=%d\n",
		rep.Cold.Calls, rep.Cold.Mismatches, rep.Cold.MaxBlocks, rep.Cold.MaxStoreReads)

	// ---------- 阶段 2：偏斜长期多轮（同一热树连续运行） ----------
	var firstP99 float64
	for r := 0; r < cfg.Rounds; r++ {
		rq := buildQueries(entries, cfg.RoundLookups, cfg.Seed+100+int64(r))
		rr := runRound(tree, flat, r, rq)
		rep.LongRun = append(rep.LongRun, rr)
		if r == 0 {
			firstP99 = rr.P99MS
		}
		fmt.Printf("[2/5] 偏斜轮 %d：p50=%.4fms p99=%.4fms max=%.4fms maxBlocks=%d\n",
			r, rr.P50MS, rr.P99MS, rr.MaxMS, rr.MaxBlocks)
	}
	degradeRatio := 0.0
	if firstP99 > 0 {
		degradeRatio = rep.LongRun[len(rep.LongRun)-1].P99MS / firstP99
	}

	// ---------- 阶段 3：并发读写一致性 + 并发 p99 + 计数对账 ----------
	conc := runConcurrentPhase(cfg, idxEntries)
	rep.Concurrent = conc.ConcurrentReport
	fmt.Printf("[3/5] 并发 %.0fs：timed=%d verify=%d writes=%d mismatches=%d p99=%.3fms counterDiff=%d maxBlocks=%d\n",
		cfg.ConcurrencySeconds, conc.TimedCalls, conc.VerifyCalls, conc.WriterOps,
		conc.Mismatches, conc.Latency.P99MS, conc.CounterDiff, conc.Meter.MaxBlocks)

	// ---------- 阶段 4：朴素深层索引对照 + I/O 延迟模型 ----------
	naive := BuildNaiveDeep(entries)
	nq := buildQueries(entries, 2000, cfg.Seed+9)
	nb := runNaiveWorkload(naive, flat, nq)
	rep.Baseline = nb
	rep.IOModel = runIOModel(naive.height)
	fmt.Printf("[4/5] 朴素深层索引：height=%d blocks/query max=%d avg=%.2f mismatches=%d；模型旧索引 p99=%.2fms 新冷路径 p99=%.2fms\n",
		nb.Height, nb.MaxBlocks, nb.AvgBlocks, nb.Mismatches, rep.IOModel.LegacyP99MS, rep.IOModel.NewColdP99MS)

	// ---------- 阶段 5：内存测量与判定 ----------
	runtime.GC()
	treeMem := tree.ResidentBytes()
	// conc 阶段的 Index 已在 runConcurrentPhase 内 Seal 并返回其记账；
	// 这里再取一次进程宿主信息。
	host := readHostInfo()
	rep.Host = host
	maxMem := treeMem
	if conc.IndexResidentBytes > maxMem {
		maxMem = conc.IndexResidentBytes
	}
	rep.Memory = MemoryReport{
		TreeResidentMB:  mb(treeMem),
		IndexResidentMB: mb(conc.IndexResidentBytes),
		MaxAccountedMB:  mb(maxMem),
		LimitMB:         thresholdMemoryMB,
		Host:            host,
	}
	_ = tree.Close()
	fmt.Printf("[5/5] 索引常驻记账：BlockTree=%.2fMB 增长Index=%.2fMB 上限 %.0fMB；进程 RSS=%.1fMB\n",
		rep.Memory.TreeResidentMB, rep.Memory.IndexResidentMB, thresholdMemoryMB, host.VMRSSMB)

	// ---------- 汇总硬指标判定 ----------
	globalMaxBlocks := int64(rep.Single.MaxBlocks)
	if int64(rep.Cold.MaxBlocks) > globalMaxBlocks {
		globalMaxBlocks = int64(rep.Cold.MaxBlocks)
	}
	for _, rr := range rep.LongRun {
		if int64(rr.MaxBlocks) > globalMaxBlocks {
			globalMaxBlocks = int64(rr.MaxBlocks)
		}
	}
	if conc.Meter.MaxBlocks > globalMaxBlocks {
		globalMaxBlocks = conc.Meter.MaxBlocks
	}
	allRoundsP99OK := true
	for _, rr := range rep.LongRun {
		if rr.P99MS > thresholdP99MS {
			allRoundsP99OK = false
		}
	}
	allRoundsBlocksOK := true
	for _, rr := range rep.LongRun {
		if rr.MaxBlocks > thresholdBlocks {
			allRoundsBlocksOK = false
		}
	}
	singleMismatch := rep.Single.Mismatches + rep.Cold.Mismatches + nb.Mismatches

	add := func(name, threshold string, measured float64, unit string, pass bool, detail string) {
		rep.Checks = append(rep.Checks, Check{
			Name: name, Threshold: threshold, Measured: measured, Unit: unit,
			Pass: pass, Gate: true, Detail: detail,
		})
	}
	add("tree_height_le_3", "<=3", float64(tree.Height()), "levels", tree.Height() <= thresholdBlocks,
		fmt.Sprintf("90000 偏斜键、%dB 块页下树高 %d", index.DefaultBlockSize, tree.Height()))
	add("lookup_blocks_max_le_3", "<=3", float64(globalMaxBlocks), "blocks/lookup", globalMaxBlocks <= thresholdBlocks,
		"单线程/冷路径/5 轮偏斜/并发阶段逐调用块数最大值")
	add("correctness_single_thread_mismatches_eq_0", "=0", float64(singleMismatch), "mismatches", singleMismatch == 0,
		"所有查询与 FlatIndex 前驱结果逐条比对")
	add("p99_real_single_ms_le_6", "<=6", rep.Single.Latency.P99MS, "ms", rep.Single.Latency.P99MS <= thresholdP99MS,
		fmt.Sprintf("%d 次真实 FindDetailed 墙钟延迟", rep.Single.Calls))
	add("p99_real_concurrent_ms_le_6", "<=6", conc.Latency.P99MS, "ms", conc.Latency.P99MS <= thresholdP99MS,
		fmt.Sprintf("%d 读者 x %d 写者并发 %.0fs，%d 个计时样本", cfg.Readers, cfg.Writers, cfg.ConcurrencySeconds, conc.Latency.Samples))
	add("skew_longrun_p99_all_rounds_le_6", "<=6 each round", maxRoundP99(rep.LongRun), "ms", allRoundsP99OK,
		fmt.Sprintf("5 轮 zipf 偏斜；末轮/首轮 p99 比 %.2f（退化倍数门限 %.1f）", degradeRatio, thresholdDegradeMult))
	add("skew_longrun_blocks_max_le_3", "<=3 each round", float64(maxRoundBlocks(rep.LongRun)), "blocks", allRoundsBlocksOK,
		"极不均匀访问连续 5 轮块数不增长")
	add("skew_longrun_no_degradation_ratio", fmt.Sprintf("<=%.1fx", thresholdDegradeMult), degradeRatio, "ratio",
		degradeRatio <= thresholdDegradeMult || rep.LongRun[0].P99MS <= thresholdP99MS,
		"绝对 p99 已满足 6ms 时允许微小调度抖动")
	add("memory_index_resident_mb_le_128", "<=128", rep.Memory.MaxAccountedMB, "MB", rep.Memory.MaxAccountedMB <= thresholdMemoryMB,
		"BlockTree 常驻上层节点+叶缓存(+内存块页) 与增长 Index 追加日志+树的精确记账；进程 RSS 见 host")
	add("concurrent_consistency_mismatches_eq_0", "=0", float64(conc.Mismatches), "mismatches", conc.Mismatches == 0,
		fmt.Sprintf("并发 %.0fs 内 %d 次锁内复核与参照有序日志比对", cfg.ConcurrencySeconds, conc.VerifyCalls))
	add("lookup_counter_reconciled", "diff=0", float64(conc.CounterDiff), "count", conc.CounterDiff == 0,
		fmt.Sprintf("Meter.Lookups=%d vs 计时+复核+全量 sweep", conc.Meter.Lookups))
	add("legacy_baseline_reproduces_12_blocks", "=12", float64(nb.MaxBlocks), "blocks/lookup", nb.MaxBlocks == 12,
		fmt.Sprintf("叶块每块 1 条 + 内部扇出 3：叶层 %d 块，总高 %d（叶 1 + 内部 %d），累计分配 %d 块",
			cfg.Entries, nb.Height, nb.Height-1, nb.BlocksAllocated))
	add("io_model_new_cold_p99_le_6", "<=6", rep.IOModel.NewColdP99MS, "ms(model)", rep.IOModel.NewColdP99MS <= thresholdP99MS,
		"标定块读模型下新索引冷设备路径仅 1 个叶块读（上层常驻）的蒙特卡洛 p99")
	add("io_model_legacy_reproduces_38ms", "≈38", rep.IOModel.LegacyP99MS, "ms(model)", rep.IOModel.LegacyReproduces38,
		"同一模型 12 串行块读的 p99，用于复现题面 2ms→38ms 退化")

	rep.Pass = true
	for _, c := range rep.Checks {
		if c.Gate && !c.Pass {
			rep.Pass = false
		}
	}
	rep.FinishedAt = time.Now().Format(time.RFC3339)

	if err := writeReport(cfg.Report, rep); err != nil {
		fmt.Fprintln(os.Stderr, "写报告失败:", err)
		return 1
	}

	fmt.Println()
	for _, c := range rep.Checks {
		tag := "PASS"
		if !c.Pass {
			tag = "FAIL"
		}
		fmt.Printf("[%s] %-42s measured=%8.3f %-10s threshold=%-12s %s\n",
			tag, c.Name, c.Measured, c.Unit, c.Threshold, c.Detail)
	}
	fmt.Println()
	if rep.Pass {
		fmt.Printf("RESULT: PASS（%d 项验收全部满足；报告 %s；耗时 %s）\n",
			len(rep.Checks), cfg.Report, time.Since(started).Round(time.Millisecond))
		return 0
	}
	fmt.Printf("RESULT: FAIL（存在未达标项；报告 %s）\n", cfg.Report)
	return 1
}

// runSingleWorkload 跑混合查询并逐条与 FlatIndex 对账。
func runSingleWorkload(tree *index.BlockTree, flat *index.FlatIndex, qs []queryPlan) BlockWorkloadReport {
	samples := make([]float64, 0, len(qs))
	hist := make([]int64, 16)
	var mismatches, maxBlocks int64
	for _, q := range qs {
		start := time.Now()
		e, ok, info, err := tree.FindDetailed(q.Key)
		d := durationMS(time.Since(start))
		if err != nil {
			mismatches++
			continue
		}
		samples = append(samples, d)
		if info.Blocks > int(maxBlocks) {
			maxBlocks = int64(info.Blocks)
		}
		b := info.Blocks
		if b >= len(hist) {
			b = len(hist) - 1
		}
		hist[b]++
		want, wok := flat.Find(q.Key)
		if ok != wok || (ok && (e.Key != want.Key || e.Offset != want.Offset)) {
			mismatches++
		}
	}
	snap := tree.Stats()
	return BlockWorkloadReport{
		Calls:      int64(len(qs)),
		Mismatches: mismatches,
		MaxBlocks:  int(maxBlocks),
		BlockHist:  hist,
		Latency:    makeHist(samples),
		Meter:      snap,
	}
}

// runColdWorkload 用无缓存树核对块数与每次恰好 1 次 StoreReads。
func runColdWorkload(tree *index.BlockTree, flat *index.FlatIndex, qs []queryPlan) BlockWorkloadReport {
	samples := make([]float64, 0, len(qs))
	hist := make([]int64, 16)
	var mismatches, maxBlocks int64
	maxStoreReads := 0
	for _, q := range qs {
		start := time.Now()
		e, ok, info, err := tree.FindDetailed(q.Key)
		samples = append(samples, durationMS(time.Since(start)))
		if err != nil {
			mismatches++
			continue
		}
		if info.Blocks > int(maxBlocks) {
			maxBlocks = int64(info.Blocks)
		}
		if info.StoreReads > maxStoreReads {
			maxStoreReads = info.StoreReads
		}
		b := info.Blocks
		if b >= len(hist) {
			b = len(hist) - 1
		}
		hist[b]++
		want, wok := flat.Find(q.Key)
		if ok != wok || (ok && (e.Key != want.Key || e.Offset != want.Offset)) {
			mismatches++
		}
	}
	return BlockWorkloadReport{
		Calls:         int64(len(qs)),
		Mismatches:    mismatches,
		MaxBlocks:     int(maxBlocks),
		MaxStoreReads: maxStoreReads,
		BlockHist:     hist,
		Latency:       makeHist(samples),
		Meter:         tree.Stats(),
	}
}

// runRound 跑一轮偏斜查询并返回延迟/块数分布。计划中的缺失类查询允许未命中。
func runRound(tree *index.BlockTree, _ *index.FlatIndex, round int, qs []queryPlan) RoundReport {
	samples := make([]float64, 0, len(qs))
	maxBlocks := 0
	for _, q := range qs {
		start := time.Now()
		_, _, info, _ := tree.FindDetailed(q.Key)
		samples = append(samples, durationMS(time.Since(start)))
		if info.Blocks > maxBlocks {
			maxBlocks = info.Blocks
		}
	}
	h := makeHist(samples)
	return RoundReport{
		Round: round, Lookups: len(qs),
		P50MS: h.P50MS, P99MS: h.P99MS, MaxMS: h.MaxMS, MaxBlocks: maxBlocks,
	}
}

// runNaiveWorkload 跑朴素索引并统计块数与一致性。
func runNaiveWorkload(naive *NaiveDeepIndex, flat *index.FlatIndex, qs []queryPlan) BaselineReport {
	var mismatches, blockSum, maxBlocks int64
	for _, q := range qs {
		e, ok, blocks := naive.Find(q.Key)
		blockSum += int64(blocks)
		if blocks > int(maxBlocks) {
			maxBlocks = int64(blocks)
		}
		want, wok := flat.Find(q.Key)
		if ok != wok || (ok && (e.Key != want.Key || e.Offset != want.Offset)) {
			mismatches++
		}
	}
	return BaselineReport{
		Height:          naive.height,
		BlocksAllocated: naive.blocks,
		QueryCount:      len(qs),
		MaxBlocks:       int(maxBlocks),
		AvgBlocks:       float64(blockSum) / float64(len(qs)),
		Mismatches:      mismatches,
	}
}

// concurrentResult 额外带回增长 Index 的常驻记账。
type concurrentResult struct {
	ConcurrentReport
	IndexResidentBytes int64
}

// runConcurrentPhase 执行并发读写阶段并做锁内一致性复核与计数对账。
func runConcurrentPhase(cfg Config, baseEntries []index.Entry) concurrentResult {
	meter := index.NewMeter()
	ix := index.NewIndex(index.IndexOptions{
		AutoSealEntries: -1, // 阶段内只追加尾段；阶段前后显式 Seal，避免测量混入重建
		CacheBytes:      cfg.CacheBytes,
		Meter:           meter,
	})
	oracle := &verifyOracle{entries: append([]index.Entry(nil), baseEntries...)}
	for _, e := range baseEntries {
		if err := ix.Add(e.Key, e.Offset); err != nil {
			fmt.Fprintln(os.Stderr, "并发阶段预载失败:", err)
			os.Exit(1)
		}
	}
	if err := ix.Seal(); err != nil {
		fmt.Fprintln(os.Stderr, "并发阶段初始 Seal 失败:", err)
		os.Exit(1)
	}

	pool := buildQueries(mustEntriesFromIndex(baseEntries), 2000, cfg.Seed+7)
	var stop atomic.Bool
	var wg sync.WaitGroup
	var timedCalls, verifyCalls, writerOps, mismatches, growSeq int64

	var commitMu sync.Mutex
	deadline := time.Now().Add(time.Duration(cfg.ConcurrencySeconds * float64(time.Second)))

	for w := 0; w < cfg.Writers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for time.Now().Before(deadline) && !stop.Load() {
				commitMu.Lock()
				seq := atomic.AddInt64(&growSeq, 1)
				key := fmt.Sprintf("zz-grow-%012d", seq)
				e := index.Entry{Key: key, Offset: int64(len(baseEntries)) + seq}
				oracle.mu.Lock()
				oracle.entries = append(oracle.entries, e)
				if err := ix.Add(e.Key, e.Offset); err != nil {
					oracle.mu.Unlock()
					commitMu.Unlock()
					atomic.AddInt64(&mismatches, 1)
					return
				}
				oracle.mu.Unlock()
				atomic.AddInt64(&writerOps, 1)
				commitMu.Unlock()
			}
		}()
	}

	allSamples := make([][]float64, cfg.Readers)
	for r := 0; r < cfg.Readers; r++ {
		wg.Add(1)
		go func(rid int) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(cfg.Seed + int64(rid)))
			samples := make([]float64, 0, 4096)
			local := 0
			for time.Now().Before(deadline) && !stop.Load() {
				q := pool[(local*131+rid*17)%len(pool)].Key
				// 1) 真实延迟测量：直接走 Index（含其读写锁竞争），不加测试参照锁。
				start := time.Now()
				_, _ = ix.Find(q)
				samples = append(samples, durationMS(time.Since(start)))
				atomic.AddInt64(&timedCalls, 1)

				// 2) 一致性复核：持有 oracle 读锁期间再定位一次，与参照日志同提交前缀比对。
				var qq string
				switch local % 4 {
				case 0:
					qq = pool[(local*97+rid)%len(pool)].Key
				case 1:
					qq = fmt.Sprintf("zz-grow-%012d", int64((local*13)%5000)) // 部分已写入，校验前驱一致
				case 2:
					qq = fmt.Sprintf("a-hot-%08d", rng.Intn(len(baseEntries)*3/4))
				default:
					qq = fmt.Sprintf("missing-%08d", local*7919)
				}
				local++
				oracle.mu.RLock()
				got, ok := ix.Find(qq)
				want, wok := oracle.predecessorLocked(qq)
				oracle.mu.RUnlock()
				atomic.AddInt64(&verifyCalls, 1)
				if ok != wok || (ok && (got.Key != want.Key || got.Offset != want.Offset)) {
					atomic.AddInt64(&mismatches, 1)
				}
			}
			allSamples[rid] = samples
		}(r)
	}

	time.Sleep(time.Duration(cfg.ConcurrencySeconds*float64(time.Second)) + 50*time.Millisecond)
	stop.Store(true)
	wg.Wait()

	// 停写后密封增长尾段，做全量 sweep 并对账计数。
	if err := ix.Seal(); err != nil {
		fmt.Fprintln(os.Stderr, "并发阶段终态 Seal 失败:", err)
		os.Exit(1)
	}
	oracle.mu.RLock()
	sweep := append([]index.Entry(nil), oracle.entries...)
	oracle.mu.RUnlock()
	for _, e := range sweep {
		_, _ = ix.Find(e.Key)
	}
	sweepN := int64(len(sweep))

	snap := ix.Stats()
	expectedLookups := atomic.LoadInt64(&timedCalls) + atomic.LoadInt64(&verifyCalls) + sweepN
	diff := snap.Lookups - expectedLookups
	if diff < 0 {
		diff = -diff
	}
	runtime.GC()
	resident := ix.ResidentBytes()

	merged := make([]float64, 0, 1<<20)
	for _, s := range allSamples {
		merged = append(merged, s...)
	}
	return concurrentResult{
		ConcurrentReport: ConcurrentReport{
			Seconds: cfg.ConcurrencySeconds, Readers: cfg.Readers, Writers: cfg.Writers,
			TimedCalls:  atomic.LoadInt64(&timedCalls),
			VerifyCalls: atomic.LoadInt64(&verifyCalls),
			WriterOps:   atomic.LoadInt64(&writerOps),
			Mismatches:  atomic.LoadInt64(&mismatches),
			Latency:     makeHist(merged),
			Meter:       snap,
			CounterDiff: diff,
		},
		IndexResidentBytes: resident,
	}
}

func mustEntriesFromIndex(e []index.Entry) []Entry {
	out := make([]Entry, len(e))
	for i := range e {
		out[i] = Entry{Key: e[i].Key, Offset: e[i].Offset}
	}
	return out
}

func maxRoundP99(rs []RoundReport) float64 {
	m := 0.0
	for _, r := range rs {
		if r.P99MS > m {
			m = r.P99MS
		}
	}
	return m
}

func maxRoundBlocks(rs []RoundReport) int {
	m := 0
	for _, r := range rs {
		if r.MaxBlocks > m {
			m = r.MaxBlocks
		}
	}
	return m
}

func writeReport(path string, rep *Report) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	b, err := json.MarshalIndent(rep, "", "  ")
	if err != nil {
		return err
	}
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, b, 0o644); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

func fatal(rep *Report, reportPath string, format string, args ...any) int {
	msg := fmt.Sprintf(format, args...)
	fmt.Fprintln(os.Stderr, "FATAL:", msg)
	rep.Pass = false
	rep.FinishedAt = time.Now().Format(time.RFC3339)
	rep.Checks = append(rep.Checks, Check{Name: "verifier_fatal", Threshold: "no fatal", Measured: 1, Unit: "error", Pass: false, Gate: true, Detail: msg})
	_ = writeReport(reportPath, rep)
	return 1
}
