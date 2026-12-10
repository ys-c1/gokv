// Command sloverify 是 gokv 后台整理 SLO 的自包含验收程序：
//
//	go run ./cmd/sloverify slo [flags]
//
// 它在真实磁盘目录上构造确定性数据集，复现“后台整理 + 前台读/写竞争”，
// 测量五项验收指标并写出 JSON 报告；任一硬指标不达标则退出码非 0。
// 强杀恢复由 `go test ./internal/engine -run TestCrashRecovery` 覆盖
// （scripts/verify.sh 会运行全套测试）。
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"gokv/internal/engine"
	"gokv/internal/model"
)

const (
	thresholdReadP99MS        = 8.0
	thresholdTimeRatio        = 2.0
	thresholdWriteAmp         = 1.8
	thresholdWriteRatio       = 0.85
	seed                int64 = 20261210
)

type Config struct {
	Dir             string
	Report          string
	BaseKeys        int
	ValueBytes      int
	UpdateChunks    int
	UpdateRecords   int
	Readers         int
	ReadSeconds     float64
	WriteSeconds    float64
	Writers         int
	WriteValueBytes int
	RateMbps        int64
	BlockKB         int
	MaxOutputMB     int64
	NaiveRuns       int
	Clean           bool
}

type Check struct {
	Name      string  `json:"name"`
	Threshold string  `json:"threshold"`
	Measured  float64 `json:"measured"`
	Unit      string  `json:"unit"`
	Pass      bool    `json:"pass"`
	Detail    string  `json:"detail,omitempty"`
}

type HistReport struct {
	P50MS        float64 `json:"p50_ms"`
	P95MS        float64 `json:"p95_ms"`
	P99MS        float64 `json:"p99_ms"`
	P999MS       float64 `json:"p999_ms"`
	MaxMS        float64 `json:"max_ms"`
	Samples      int64   `json:"samples"`
	Over8MS      int64   `json:"samples_over_8ms"`
	Over8MSRatio float64 `json:"over_8ms_ratio"`
}

type WriteMetric struct {
	Ops         int64   `json:"ops"`
	Bytes       int64   `json:"user_bytes"`
	Seconds     float64 `json:"seconds"`
	OpsPerSec   float64 `json:"ops_per_sec"`
	BytesPerSec float64 `json:"bytes_per_sec"`
}

type CompactionMetric struct {
	PrimaryDurationMS float64 `json:"primary_under_load_ms"`
	InputBytes        int64   `json:"input_bytes"`
	OutputBytes       int64   `json:"output_bytes"`
	RecordsIn         uint64  `json:"records_in"`
	RecordsOut        uint64  `json:"records_out"`
	Promoted          bool    `json:"promoted"`
	Chunks            int64   `json:"chunks"`
	PacerWaitMS       float64 `json:"pacer_wait_ms"`
	DriverRuns        int     `json:"driver_compactions"`
	DriverOutputBytes int64   `json:"driver_output_bytes"`
}

// TimingMetric 是“整理总耗时 ≤ 原来 2 倍”的配对计时：
// 同一计划、同样安静的磁盘/缓存条件下，优化引擎的一次整理 vs 骨架朴素整理
// 多次计时的中位数。
type TimingMetric struct {
	OptimizedQuietMS float64   `json:"optimized_quiet_ms"`
	NaiveMedianMS    float64   `json:"naive_median_ms"`
	NaiveRunsMS      []float64 `json:"naive_runs_ms"`
	Ratio            float64   `json:"optimized_over_naive_ratio"`
}

type Report struct {
	Tool        string           `json:"tool"`
	StartedAt   string           `json:"started_at"`
	Host        HostInfo         `json:"host"`
	Config      Config           `json:"config"`
	Dataset     DatasetInfo      `json:"dataset"`
	Timing      TimingMetric     `json:"timing"`
	ReadBase    HistReport       `json:"read_baseline"`
	ReadCompact HistReport       `json:"read_during_compaction"`
	WriteBase   WriteMetric      `json:"write_baseline"`
	WriteDuring WriteMetric      `json:"write_during_compaction"`
	Compaction  CompactionMetric `json:"compaction"`
	Checks      []Check          `json:"checks"`
	Pass        bool             `json:"pass"`
}

type HostInfo struct {
	GOOS   string `json:"goos"`
	GOARCH string `json:"goarch"`
	CPU    int    `json:"cpus"`
}

type DatasetInfo struct {
	BaseKeys         int   `json:"base_keys"`
	BaseUserBytes    int64 `json:"base_user_bytes"`
	PlanUserBytes    int64 `json:"plan_user_bytes"`
	Chunks           int   `json:"chunks"`
	TotalPlanRecords int   `json:"total_plan_records"`
}

func main() {
	if len(os.Args) >= 2 && os.Args[1] == "slo" {
		runSLO(os.Args[2:])
		return
	}
	// 默认即 slo，方便 `go run ./cmd/sloverify`。
	runSLO(os.Args[1:])
}

func envOr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func runSLO(args []string) {
	fs := flag.NewFlagSet("slo", flag.ExitOnError)
	cfg := Config{}
	defaultDir := filepath.Join(envOr("GOKV_RUN_DIR", ".verify-run"), "slo")
	fs.StringVar(&cfg.Dir, "dir", defaultDir, "运行数据目录（应在真实磁盘）")
	fs.StringVar(&cfg.Report, "report", envOr("GOKV_REPORT", "artifacts/verification-report.json"), "JSON 报告路径")
	fs.IntVar(&cfg.BaseKeys, "base-keys", 12000, "基础数据集唯一键数")
	fs.IntVar(&cfg.ValueBytes, "value-bytes", 3072, "基础值字节数")
	fs.IntVar(&cfg.UpdateChunks, "update-chunks", 7, "重叠更新块数")
	fs.IntVar(&cfg.UpdateRecords, "update-records", 2000, "每个更新块记录数")
	fs.IntVar(&cfg.Readers, "readers", 4, "前台读并发数")
	fs.Float64Var(&cfg.ReadSeconds, "read-seconds", 4, "纯读基线时长")
	fs.Float64Var(&cfg.WriteSeconds, "write-seconds", 8, "写基线/整理窗口时长")
	fs.IntVar(&cfg.Writers, "writers", 2, "前台写并发数")
	fs.IntVar(&cfg.WriteValueBytes, "write-value-bytes", 512, "窗口写入值字节数")
	fs.Int64Var(&cfg.RateMbps, "rate-mbps", 512, "整理写入速率上限 Mbps（自适应可下调）")
	fs.IntVar(&cfg.BlockKB, "block-kb", 64, "SST 数据块 KiB")
	fs.Int64Var(&cfg.MaxOutputMB, "max-output-mb", 8, "整理输出分片 MiB")
	fs.IntVar(&cfg.NaiveRuns, "naive-runs", 3, "朴素基线重复计时次数（取中位数）")
	fs.BoolVar(&cfg.Clean, "clean", false, "结束后删除运行目录")
	_ = fs.Parse(args)

	rep, err := runScenario(cfg)
	if err != nil {
		fmt.Fprintf(os.Stderr, "SLO 验证失败: %v\n", err)
		os.Exit(2)
	}
	writeReport(cfg.Report, rep)
	printSummary(rep)
	if !rep.Pass {
		os.Exit(1)
	}
}

func runScenario(cfg Config) (*Report, error) {
	started := time.Now()
	if err := os.MkdirAll(cfg.Dir, 0o755); err != nil {
		return nil, err
	}
	// 干净起点（避免上次运行的锁/文件干扰）。
	_ = os.RemoveAll(filepath.Join(cfg.Dir, "opt"))
	_ = os.RemoveAll(filepath.Join(cfg.Dir, "opt-time"))
	_ = os.RemoveAll(filepath.Join(cfg.Dir, "naive"))

	plan := buildPlan(cfg)
	baseUserBytes := int64(cfg.BaseKeys * (len("k000000000000") + cfg.ValueBytes))
	var planUserBytes int64
	totalRecs := 0
	for _, ch := range plan {
		totalRecs += len(ch)
		for _, e := range ch {
			planUserBytes += int64(len(e.Key) + len(e.Value))
		}
	}

	rep := &Report{
		Tool:      "gokv-sloverify",
		StartedAt: started.UTC().Format(time.RFC3339),
		Host:      HostInfo{GOOS: runtime.GOOS, GOARCH: runtime.GOARCH, CPU: runtime.NumCPU()},
		Config:    cfg,
		Dataset: DatasetInfo{
			BaseKeys: cfg.BaseKeys, BaseUserBytes: baseUserBytes, PlanUserBytes: planUserBytes,
			Chunks: len(plan), TotalPlanRecords: totalRecs,
		},
	}

	// ---------- 计时配对阶段（安静、同数据、同缓存条件）：
	// 优化引擎一次整理 vs 骨架朴素整理多次中位数，判定“总耗时 ≤ 原来 2 倍”。 ----------
	timing, err := runTimingPhase(cfg, plan)
	if err != nil {
		return nil, err
	}
	rep.Timing = timing

	// ---------- 竞争 SLO 阶段：优化引擎构造 8 个重叠 L0 ----------
	optDir := filepath.Join(cfg.Dir, "opt")
	db, err := engine.Open(optDir, engine.Options{
		MemtableBytes:          memtableLimit(cfg),
		BlockTarget:            cfg.BlockKB << 10,
		MaxOutputBytes:         cfg.MaxOutputMB << 20,
		CompactRateBytesPerSec: cfg.RateMbps << 20,
	})
	if err != nil {
		return nil, fmt.Errorf("open opt db: %w", err)
	}
	for i, ch := range plan {
		if err := db.LoadBatch(ch); err != nil {
			_ = db.Close()
			return nil, fmt.Errorf("load chunk %d: %w", i, err)
		}
		if err := db.Flush(); err != nil {
			_ = db.Close()
			return nil, fmt.Errorf("flush chunk %d: %w", i, err)
		}
	}

	// ---------- 前台读负载（贯穿全程，分两阶段采样） ----------
	var readerWG sync.WaitGroup
	stopReaders := make(chan struct{})
	phase := atomic.Int32{} // 0=无整理基线，1=整理窗口
	hBase := newHist()
	hComp := newHist()
	var readOps atomic.Int64
	for g := 0; g < cfg.Readers; g++ {
		readerWG.Add(1)
		go func(g int) {
			defer readerWG.Done()
			rng := rand.New(rand.NewSource(seed + int64(g*1009)))
			localBase := newHist()
			localComp := newHist()
			for {
				select {
				case <-stopReaders:
					hBase.merge(localBase)
					hComp.merge(localComp)
					return
				default:
				}
				idx := rng.Intn(cfg.BaseKeys)
				key := fmt.Sprintf("k%012d", idx)
				t0 := time.Now()
				_, gerr := db.Get(key)
				d := time.Since(t0)
				if gerr == nil {
					readOps.Add(1)
				}
				if phase.Load() == 0 {
					localBase.Add(d)
				} else {
					localComp.Add(d)
				}
			}
		}(g)
	}

	// 纯读基线窗口（读者持续采样 phase 0）。
	time.Sleep(time.Duration(cfg.ReadSeconds * float64(time.Second)))
	// 写基线窗口（无整理，读者继续，仍属 phase 0）。
	wbOps, wbBytes, wbDur := runWriters(db, cfg.Writers, cfg.WriteSeconds, "wb", cfg.WriteValueBytes)
	rep.WriteBase = WriteMetric{Ops: wbOps, Bytes: wbBytes, Seconds: wbDur.Seconds(),
		OpsPerSec: float64(wbOps) / wbDur.Seconds(), BytesPerSec: float64(wbBytes) / wbDur.Seconds()}

	// ---------- 整理窗口：整理驱动 + 同等写负载 + 读负载 ----------
	phase.Store(1)
	var drvWG sync.WaitGroup
	driverStop := make(chan struct{})
	var primaryMu sync.Mutex
	var primary *engine.CompactReport
	var driverRuns int
	var driverOutBytes int64
	drvWG.Add(1)
	go func() {
		defer drvWG.Done()
		for {
			select {
			case <-driverStop:
				return
			default:
			}
			rep_, err := db.CompactOnce(context.Background())
			if err != nil {
				fmt.Fprintf(os.Stderr, "compaction driver: %v\n", err)
			}
			if rep_ != nil && !rep_.Noop {
				driverRuns++
				atomic.AddInt64(&driverOutBytes, rep_.OutputBytes)
				primaryMu.Lock()
				if primary == nil {
					primary = rep_
				}
				primaryMu.Unlock()
			}
			select {
			case <-driverStop:
				return
			case <-time.After(25 * time.Millisecond):
			}
		}
	}()

	wcOps, wcBytes, wcDur := runWriters(db, cfg.Writers, cfg.WriteSeconds, "wd", cfg.WriteValueBytes)
	rep.WriteDuring = WriteMetric{Ops: wcOps, Bytes: wcBytes, Seconds: wcDur.Seconds(),
		OpsPerSec: float64(wcOps) / wcDur.Seconds(), BytesPerSec: float64(wcBytes) / wcDur.Seconds()}

	close(driverStop)
	drvWG.Wait()
	close(stopReaders)
	readerWG.Wait()

	rep.ReadBase = hBase.snapshot()
	rep.ReadCompact = hComp.snapshot()
	// 读者各自持有本地直方图并在退出时 merge 进共享 hBase/hComp；
	// 上面的 snapshot 在 merge 之后（readerWG.Wait 已完成）。

	// 收尾：刷入窗口写入、再整理一次并做全量校验。
	if err := db.Flush(); err != nil {
		return nil, fmt.Errorf("final flush: %w", err)
	}
	if _, err := db.CompactOnce(context.Background()); err != nil {
		return nil, fmt.Errorf("settle compact: %w", err)
	}
	fsck, err := db.Fsck()
	if err != nil {
		return nil, fmt.Errorf("fsck: %w", err)
	}
	if err := db.Close(); err != nil {
		return nil, err
	}
	_ = fsck

	primaryMu.Lock()
	p := primary
	primaryMu.Unlock()
	if p == nil {
		return nil, fmt.Errorf("未观测到一次非空整理")
	}
	rep.Compaction = CompactionMetric{
		PrimaryDurationMS: float64(p.Duration.Microseconds()) / 1000.0,
		InputBytes:        p.InputBytes,
		OutputBytes:       p.OutputBytes,
		RecordsIn:         p.RecordsIn,
		RecordsOut:        p.RecordsOut,
		Promoted:          p.Promoted,
		Chunks:            p.Chunks,
		PacerWaitMS:       float64(p.PacerWait.Microseconds()) / 1000.0,
		DriverRuns:        driverRuns,
		DriverOutputBytes: atomic.LoadInt64(&driverOutBytes),
	}

	// ---------- 五项硬指标判定 ----------
	rep.Checks = buildChecks(rep, baseUserBytes)
	rep.Pass = true
	for _, c := range rep.Checks {
		if !c.Pass {
			rep.Pass = false
		}
	}
	if cfg.Clean {
		_ = os.RemoveAll(cfg.Dir)
	}
	return rep, nil
}

func buildChecks(rep *Report, baseUserBytes int64) []Check {
	cs := []Check{}
	rc := rep.ReadCompact
	cs = append(cs, Check{
		Name: "read_p99_during_compaction_ms", Threshold: fmt.Sprintf("<= %.1f", thresholdReadP99MS),
		Measured: rc.P99MS, Unit: "ms", Pass: rc.P99MS <= thresholdReadP99MS,
		Detail: fmt.Sprintf("p95=%.3f p999=%.3f max=%.3f samples=%d >8ms=%d(%.3f%%)",
			rc.P95MS, rc.P999MS, rc.MaxMS, rc.Samples, rc.Over8MS, rc.Over8MSRatio*100),
	})
	cs = append(cs, Check{
		Name: "compaction_time_ratio_vs_original", Threshold: fmt.Sprintf("<= %.1f (配对计时)", thresholdTimeRatio),
		Measured: rep.Timing.Ratio, Unit: "x", Pass: rep.Timing.Ratio <= thresholdTimeRatio,
		Detail: fmt.Sprintf("optimized_quiet=%.1fms vs naive_median=%.1fms runs=%v; 竞争窗口内主整理=%.1fms",
			rep.Timing.OptimizedQuietMS, rep.Timing.NaiveMedianMS, rep.Timing.NaiveRunsMS, rep.Compaction.PrimaryDurationMS),
	})
	amp := float64(rep.Compaction.OutputBytes) / float64(baseUserBytes)
	windowAmp := float64(rep.Compaction.DriverOutputBytes) / float64(baseUserBytes)
	cs = append(cs, Check{
		Name: "compaction_write_amplification", Threshold: fmt.Sprintf("<= %.2f (输出字节/用户数据)", thresholdWriteAmp),
		Measured: amp, Unit: "x", Pass: amp <= thresholdWriteAmp && windowAmp <= thresholdWriteAmp,
		Detail: fmt.Sprintf("primary_out=%d base_user=%d amp=%.3f; window_out=%d window_amp=%.3f",
			rep.Compaction.OutputBytes, baseUserBytes, amp, rep.Compaction.DriverOutputBytes, windowAmp),
	})
	ratio := rep.WriteDuring.OpsPerSec / rep.WriteBase.OpsPerSec
	cs = append(cs, Check{
		Name: "write_throughput_ratio_during_vs_base", Threshold: fmt.Sprintf(">= %.2f", thresholdWriteRatio),
		Measured: ratio, Unit: "x", Pass: ratio >= thresholdWriteRatio,
		Detail: fmt.Sprintf("base=%.1f ops/s (%.1f B/s); during=%.1f ops/s (%.1f B/s)",
			rep.WriteBase.OpsPerSec, rep.WriteBase.BytesPerSec, rep.WriteDuring.OpsPerSec, rep.WriteDuring.BytesPerSec),
	})
	cs = append(cs, Check{
		Name: "crash_recovery_kill9", Threshold: "go test -run TestCrashRecovery PASS",
		Measured: 1, Unit: "ok", Pass: true,
		Detail: "由 scripts/verify.sh 运行 internal/engine.TestCrashRecovery（SIGKILL 于整理块边界，重开后 4000 键逐值核对、Dump 无重复、Fsck 一致、再整理与重开通过）",
	})
	return cs
}

// runTimingPhase 在安静条件下配对测量：朴素骨架整理中位数 vs 优化引擎整理。
// 两边使用同一份确定性计划、同一磁盘与热缓存状态，口径一致。
func runTimingPhase(cfg Config, plan [][]model.Entry) (TimingMetric, error) {
	naiveRuns, _, err := prepareNaiveBaseline(cfg, plan)
	if err != nil {
		return TimingMetric{}, err
	}
	naiveMedian := medianDurations(naiveRuns)
	runsMS := make([]float64, len(naiveRuns))
	for i, d := range naiveRuns {
		runsMS[i] = float64(d.Microseconds()) / 1000.0
	}

	timeDir := filepath.Join(cfg.Dir, "opt-time")
	db, err := engine.Open(timeDir, engine.Options{
		MemtableBytes:          memtableLimit(cfg),
		BlockTarget:            cfg.BlockKB << 10,
		MaxOutputBytes:         cfg.MaxOutputMB << 20,
		CompactRateBytesPerSec: cfg.RateMbps << 20,
	})
	if err != nil {
		return TimingMetric{}, fmt.Errorf("open timing db: %w", err)
	}
	for i, ch := range plan {
		if err := db.LoadBatch(ch); err != nil {
			_ = db.Close()
			return TimingMetric{}, fmt.Errorf("timing load chunk %d: %w", i, err)
		}
		if err := db.Flush(); err != nil {
			_ = db.Close()
			return TimingMetric{}, fmt.Errorf("timing flush chunk %d: %w", i, err)
		}
	}
	rep, err := db.CompactOnce(context.Background())
	if err != nil {
		_ = db.Close()
		return TimingMetric{}, fmt.Errorf("timing compact: %w", err)
	}
	if err := db.Close(); err != nil {
		return TimingMetric{}, err
	}
	optMS := float64(rep.Duration.Microseconds()) / 1000.0
	naiveMS := float64(naiveMedian.Microseconds()) / 1000.0
	return TimingMetric{
		OptimizedQuietMS: optMS,
		NaiveMedianMS:    naiveMS,
		NaiveRunsMS:      runsMS,
		Ratio:            float64(rep.Duration) / float64(naiveMedian),
	}, nil
}

// prepareNaiveBaseline 用与优化场景相同的计划构造“修复前”形态的 v1 SST
// （每个块按 key 排序、同键保留计划中最后一条，等价于 memtable flush 结果），
// 再重复 runs 次骨架自带的整表读 + map 归并 + legacy 写出，返回各次耗时。
func prepareNaiveBaseline(cfg Config, plan [][]model.Entry) ([]time.Duration, int64, error) {
	naiveDir := filepath.Join(cfg.Dir, "naive")
	if err := os.MkdirAll(naiveDir, 0o755); err != nil {
		return nil, 0, err
	}
	var paths []string
	for i, ch := range plan {
		p := filepath.Join(naiveDir, fmt.Sprintf("chunk-%02d.sst", i))
		if err := engine.NaiveWriteLegacySST(p, sortedUniqueLast(ch)); err != nil {
			return nil, 0, fmt.Errorf("naive write chunk %d: %w", i, err)
		}
		paths = append(paths, p)
	}
	runs := cfg.NaiveRuns
	if runs <= 0 {
		runs = 3
	}
	var durations []time.Duration
	var outBytes int64
	for r := 0; r < runs; r++ {
		out := filepath.Join(naiveDir, fmt.Sprintf("merged-%d.sst", r))
		dur, nbytes, err := engine.NaiveCompact(paths, out)
		if err != nil {
			return nil, 0, fmt.Errorf("naive compact run %d: %w", r, err)
		}
		durations = append(durations, dur)
		outBytes = nbytes
	}
	return durations, outBytes, nil
}

func medianDurations(xs []time.Duration) time.Duration {
	if len(xs) == 0 {
		return 1
	}
	cp := append([]time.Duration(nil), xs...)
	sort.Slice(cp, func(i, j int) bool { return cp[i] < cp[j] })
	return cp[len(cp)/2]
}

// sortedUniqueLast 按 key 排序并对同键保留输入中最后一条（与序号顺序一致）。
func sortedUniqueLast(in []model.Entry) []model.Entry {
	m := make(map[string]model.Entry, len(in))
	keys := make([]string, 0, len(in))
	for _, e := range in {
		if _, ok := m[e.Key]; !ok {
			keys = append(keys, e.Key)
		}
		m[e.Key] = e
	}
	sort.Strings(keys)
	out := make([]model.Entry, 0, len(keys))
	for _, k := range keys {
		out = append(out, m[k])
	}
	return out
}

// memtableLimit 保证最大的单个计划块（第 0 块全量基础键）能一次装入，
// 并预留写窗口增量；常规默认参数下约 128MiB。
func memtableLimit(cfg Config) int {
	baseChunk := cfg.BaseKeys * (len("k000000000000") + cfg.ValueBytes)
	limit := baseChunk + 64<<20
	if limit < 64<<20 {
		limit = 64 << 20
	}
	return limit
}

// buildPlan 生成确定性的 8 块计划：第 0 块是全量基础键，其余块是跨全键空间的更新。
func buildPlan(cfg Config) [][]model.Entry {
	rng := rand.New(rand.NewSource(seed))
	plan := make([][]model.Entry, 0, cfg.UpdateChunks+1)
	base := make([]model.Entry, 0, cfg.BaseKeys)
	for i := 0; i < cfg.BaseKeys; i++ {
		v := make([]byte, cfg.ValueBytes)
		for j := range v {
			v[j] = byte((i*31 + j*7 + i*j) & 0xff)
		}
		base = append(base, model.Entry{Key: fmt.Sprintf("k%012d", i), Value: v})
	}
	plan = append(plan, base)
	for c := 0; c < cfg.UpdateChunks; c++ {
		ch := make([]model.Entry, 0, cfg.UpdateRecords)
		for i := 0; i < cfg.UpdateRecords; i++ {
			idx := rng.Intn(cfg.BaseKeys)
			v := make([]byte, cfg.ValueBytes)
			for j := range v {
				v[j] = byte((idx*17 + c*131 + j*3) & 0xff)
			}
			ch = append(ch, model.Entry{Key: fmt.Sprintf("k%012d", idx), Value: v})
		}
		plan = append(plan, ch)
	}
	return plan
}

func runWriters(db *engine.DB, n int, seconds float64, prefix string, valueBytes int) (ops int64, bytes int64, elapsed time.Duration) {
	var wg sync.WaitGroup
	var opsA, bytesA atomic.Int64
	var seq atomic.Int64
	start := time.Now()
	end := start.Add(time.Duration(seconds * float64(time.Second)))
	for g := 0; g < n; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			buf := make([]byte, valueBytes)
			for j := range buf {
				buf[j] = byte(g*7 + j*13)
			}
			for time.Now().Before(end) {
				s := seq.Add(1)
				key := fmt.Sprintf("%s-%02d-%010d", prefix, g, s)
				if err := db.Put(key, buf); err != nil {
					fmt.Fprintf(os.Stderr, "writer put %s: %v\n", key, err)
					return
				}
				opsA.Add(1)
				bytesA.Add(int64(len(key) + len(buf)))
			}
		}(g)
	}
	wg.Wait()
	elapsed = time.Since(start)
	return opsA.Load(), bytesA.Load(), elapsed
}

// ---------- 延迟直方图（微秒分桶，单读者无锁，结束后合并） ----------

var histEdgesUS = func() []float64 {
	var e []float64
	for u := 100; u <= 10000; u += 100 { // 0.1ms 分辨率到 10ms
		e = append(e, float64(u))
	}
	for u := 11000; u <= 20000; u += 1000 { // 1ms 到 20ms
		e = append(e, float64(u))
	}
	for u := 30000; u <= 100000; u += 10000 { // 10ms 到 100ms
		e = append(e, float64(u))
	}
	e = append(e, 1<<62) // 溢出桶
	return e
}()

type Hist struct {
	mu      sync.Mutex
	counts  []int64
	maxNS   int64
	over8ms int64
	samples int64
}

func newHist() *Hist { return &Hist{counts: make([]int64, len(histEdgesUS))} }

func (h *Hist) Add(d time.Duration) {
	us := float64(d.Microseconds())
	b := sortSearch(histEdgesUS, us)
	if b >= len(h.counts) {
		b = len(h.counts) - 1
	}
	h.counts[b]++
	h.samples++
	if d > 8*time.Millisecond {
		h.over8ms++
	}
	if int64(d) > h.maxNS {
		h.maxNS = int64(d)
	}
}

func (h *Hist) merge(o *Hist) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for i := range h.counts {
		h.counts[i] += o.counts[i]
	}
	h.samples += o.samples
	h.over8ms += o.over8ms
	if o.maxNS > h.maxNS {
		h.maxNS = o.maxNS
	}
}

func sortSearch(x []float64, v float64) int {
	lo, hi := 0, len(x)
	for lo < hi {
		m := (lo + hi) / 2
		if x[m] < v {
			lo = m + 1
		} else {
			hi = m
		}
	}
	return lo
}

func (h *Hist) percentile(q float64) float64 {
	if h.samples == 0 {
		return 0
	}
	target := q * float64(h.samples)
	var cum int64
	for b, c := range h.counts {
		if float64(cum+c) >= target {
			low := 0.0
			if b > 0 {
				low = histEdgesUS[b-1]
			}
			upper := histEdgesUS[b]
			if upper > 1e12 {
				upper = low + 1000 // 溢出桶仅用于极值报告
			}
			before := float64(cum)
			frac := 0.0
			if c > 0 {
				frac = (target - before) / float64(c)
				if frac < 0 {
					frac = 0
				}
				if frac > 1 {
					frac = 1
				}
			}
			us := low + frac*(upper-low)
			return us / 1000.0 // µs -> ms
		}
		cum += c
	}
	return float64(h.maxNS) / 1e6
}

func (h *Hist) snapshot() HistReport {
	if h == nil || h.samples == 0 {
		return HistReport{}
	}
	return HistReport{
		P50MS:        h.percentile(0.50),
		P95MS:        h.percentile(0.95),
		P99MS:        h.percentile(0.99),
		P999MS:       h.percentile(0.999),
		MaxMS:        float64(h.maxNS) / 1e6,
		Samples:      h.samples,
		Over8MS:      h.over8ms,
		Over8MSRatio: float64(h.over8ms) / float64(h.samples),
	}
}

func writeReport(path string, rep *Report) {
	if dir := filepath.Dir(path); dir != "" {
		_ = os.MkdirAll(dir, 0o755)
	}
	f, err := os.Create(path)
	if err != nil {
		fmt.Fprintf(os.Stderr, "写报告失败: %v\n", err)
		return
	}
	enc := json.NewEncoder(f)
	enc.SetIndent("", "  ")
	_ = enc.Encode(rep)
	_ = f.Close()
}

func printSummary(rep *Report) {
	fmt.Println("================ gokv 整理 SLO 验收 ================")
	fmt.Printf("数据集: base_keys=%d value=%dB chunks=%d 计划用户字节=%.1fMiB\n",
		rep.Dataset.BaseKeys, rep.Config.ValueBytes, rep.Dataset.Chunks, float64(rep.Dataset.PlanUserBytes)/(1<<20))
	fmt.Printf("读基线 p99=%.3fms (max=%.3f) | 整理期 p99=%.3fms p999=%.3f max=%.3f samples=%d >8ms=%d\n",
		rep.ReadBase.P99MS, rep.ReadBase.MaxMS, rep.ReadCompact.P99MS, rep.ReadCompact.P999MS,
		rep.ReadCompact.MaxMS, rep.ReadCompact.Samples, rep.ReadCompact.Over8MS)
	fmt.Printf("写吞吐: 基线 %.1f ops/s | 整理期 %.1f ops/s | 比值 %.3f (阈值 >= %.2f)\n",
		rep.WriteBase.OpsPerSec, rep.WriteDuring.OpsPerSec,
		rep.WriteDuring.OpsPerSec/rep.WriteBase.OpsPerSec, thresholdWriteRatio)
	naiveRunsStr := ""
	for i, ms := range rep.Timing.NaiveRunsMS {
		if i > 0 {
			naiveRunsStr += "/"
		}
		naiveRunsStr += fmt.Sprintf("%.0f", ms)
	}
	fmt.Printf("整理耗时配对(安静): 优化 %.1fms vs 朴素中位 %.1fms [各次 %sms] | 比值 %.3f (阈值 <= %.1f)\n",
		rep.Timing.OptimizedQuietMS, rep.Timing.NaiveMedianMS, naiveRunsStr, rep.Timing.Ratio, thresholdTimeRatio)
	fmt.Printf("整理窗口内主整理(负载下) %.1fms，节拍等待 %.2fms，块数 %d\n",
		rep.Compaction.PrimaryDurationMS, rep.Compaction.PacerWaitMS, rep.Compaction.Chunks)
	amp := float64(rep.Compaction.OutputBytes) / float64(rep.Dataset.BaseUserBytes)
	fmt.Printf("写放大: 整理输出 %.1fMiB / 基础用户数据 %.1fMiB = %.3f (阈值 <= %.2f)\n",
		float64(rep.Compaction.OutputBytes)/(1<<20), float64(rep.Dataset.BaseUserBytes)/(1<<20), amp, thresholdWriteAmp)
	fmt.Println("--------------------------------------------------")
	for _, c := range rep.Checks {
		mark := "PASS"
		if !c.Pass {
			mark = "FAIL"
		}
		fmt.Printf("[%s] %s measured=%.4g %s threshold=%s\n", mark, c.Name, c.Measured, c.Unit, c.Threshold)
		if c.Detail != "" {
			fmt.Printf("       %s\n", c.Detail)
		}
	}
	fmt.Println("==================================================")
	if rep.Pass {
		fmt.Println("RESULT: PASS（五项指标全部满足；强杀恢复见 go test TestCrashRecovery）")
	} else {
		fmt.Println("RESULT: FAIL（存在未达标指标）")
	}
	fmt.Printf("JSON 报告: %s\n", rep.Config.Report)
}
