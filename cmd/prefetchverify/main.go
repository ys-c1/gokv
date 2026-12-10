// Command prefetchverify 是自适应预取修复的 SLO 验证器。
//
// 它在进程内用确定性块设备复现题面负载（访问顺序度 ≈0.05 的突发随机读、
// 深度天花板 64、4KiB 块），并对修复后的 prefetch.Engine 逐项门禁：
//
//   - 预取块利用率 ≥ 0.40
//   - 缓存常驻账面内存 ≤ 200MiB（全程采样）
//   - 按需读 p99/平均延迟 ≤ 6ms（带模拟设备延迟）
//   - 引擎读出的块与设备直读逐字节一致；并发计数恒等式成立
//   - 12 万级低顺序度长跑无异常、内存不增长
//
// 另外用 NaivePolicy(64) 在同一负载上复现事故形态（低利用率 +
// 无界常驻），给出改前/改后同口径对照。结果写入
// artifacts/prefetch-verify/summary.json，任一硬门禁失败则退出码 1。
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"sync"
	"time"

	"gokv/internal/prefetch"
)

const (
	blockSize     = 4096
	utilGate      = 0.40
	memGateBytes  = int64(200 << 20)
	latencyGate   = 6 * time.Millisecond
	driverTraceN  = 150_000
	soakN         = 200_000
	latencyN      = 4000
	latencyWarmup = 500
	baselineN     = 2600
)

// ---------- 确定性块设备（按需生成，写覆盖） ----------

type blockDevice struct {
	blockSize int
	latency   time.Duration
	jitter    time.Duration

	mu        sync.RWMutex
	overrides map[int64][]byte
}

func newBlockDevice(latency, jitter time.Duration) *blockDevice {
	return &blockDevice{
		blockSize: blockSize,
		latency:   latency,
		jitter:    jitter,
		overrides: map[int64][]byte{},
	}
}

func (d *blockDevice) pattern(id int64) []byte {
	b := make([]byte, d.blockSize)
	for i := 0; i < 8; i++ {
		b[i] = byte(id >> (uint(8 * i)))
	}
	for i := 8; i < d.blockSize; i++ {
		b[i] = byte(0x5A) ^ byte(i&0xFF) ^ byte(id&0xFF)
	}
	return b
}

func (d *blockDevice) ReadBlock(id int64) ([]byte, error) {
	if d.latency > 0 {
		wait := d.latency
		if d.jitter > 0 {
			wait += time.Duration(rand.Int63n(int64(d.jitter)))
		}
		time.Sleep(wait)
	}
	d.mu.RLock()
	if w, ok := d.overrides[id]; ok {
		out := append([]byte(nil), w...)
		d.mu.RUnlock()
		return out, nil
	}
	d.mu.RUnlock()
	return d.pattern(id), nil
}

func (d *blockDevice) WriteBlock(id int64, data []byte) error {
	d.mu.Lock()
	d.overrides[id] = append([]byte(nil), data...)
	d.mu.Unlock()
	return nil
}

func (d *blockDevice) direct(id int64) []byte {
	d.mu.RLock()
	defer d.mu.RUnlock()
	if w, ok := d.overrides[id]; ok {
		return append([]byte(nil), w...)
	}
	return d.pattern(id)
}

// ---------- 负载生成（与包内测试同一模型） ----------

func burstTrace(n int, sEp float64, meanRun int, seed int64, universe int64) ([]int64, float64) {
	rng := rand.New(rand.NewSource(seed))
	trace := make([]int64, 0, n)
	for len(trace) < n {
		if rng.Float64() < sEp {
			L := 1 + int(rng.ExpFloat64()*float64(meanRun-1))
			if L < 1 {
				L = 1
			}
			if L > 12 {
				L = 12
			}
			cur := int64(rng.Int63n(universe-64)) + 32
			dir := int64(1)
			if rng.Float64() >= 0.9 {
				dir = -1
			}
			for k := 0; k < L && len(trace) < n; k++ {
				trace = append(trace, cur)
				cur += dir
			}
		} else {
			trace = append(trace, rng.Int63n(universe))
		}
	}
	adj := 0
	for i := 1; i < len(trace); i++ {
		if a, b := trace[i-1], trace[i]; a-b == 1 || b-a == 1 {
			adj++
		}
	}
	return trace, float64(adj) / float64(len(trace)-1)
}

// ---------- 结果结构 ----------

type Gate struct {
	Name      string  `json:"name"`
	Threshold string  `json:"threshold"`
	Actual    float64 `json:"actual"`
	Pass      bool    `json:"pass"`
	Detail    string  `json:"detail,omitempty"`
}

type StatsJSON struct {
	Reads                 int64   `json:"reads"`
	Hits                  int64   `json:"hits"`
	Misses                int64   `json:"misses"`
	PrefetchIssued        int64   `json:"prefetch_issued"`
	PrefetchUsed          int64   `json:"prefetch_used"`
	PrefetchWasted        int64   `json:"prefetch_wasted"`
	PrefetchErrors        int64   `json:"prefetch_errors"`
	Evictions             int64   `json:"evictions"`
	ResidentBlocks        int     `json:"resident_blocks"`
	ResidentBytes         int64   `json:"resident_bytes"`
	ResidentMB            float64 `json:"resident_mb"`
	PrefetchResidentBytes int64   `json:"prefetch_resident_bytes"`
	UnusedResidentBlocks  int     `json:"unused_resident_blocks"`
	Utilization           float64 `json:"utilization"`
	Depth                 int     `json:"depth"`
	SequentialityEWMA     float64 `json:"sequentiality_ewma"`
	InvariantOK           bool    `json:"invariant_ok"`
}

func statsToJSON(s prefetch.Stats) StatsJSON {
	return StatsJSON{
		Reads: s.Reads, Hits: s.Hits, Misses: s.Misses,
		PrefetchIssued: s.PrefetchIssued, PrefetchUsed: s.PrefetchUsed,
		PrefetchWasted: s.PrefetchWasted, PrefetchErrors: s.PrefetchErrors,
		Evictions: s.Evictions, ResidentBlocks: s.ResidentBlocks,
		ResidentBytes: s.ResidentBytes, ResidentMB: float64(s.ResidentBytes) / 1048576,
		PrefetchResidentBytes: s.PrefetchResidentBytes,
		UnusedResidentBlocks:  s.UnusedResidentBlocks, Utilization: s.Utilization,
		Depth: s.Depth, SequentialityEWMA: s.Sequentiality, InvariantOK: s.InvariantOK(),
	}
}

type LatencyJSON struct {
	N         int     `json:"n"`
	MeanUS    float64 `json:"mean_us"`
	P50US     float64 `json:"p50_us"`
	P90US     float64 `json:"p90_us"`
	P99US     float64 `json:"p99_us"`
	P999US    float64 `json:"p999_us"`
	MaxUS     float64 `json:"max_us"`
	GateP99MS float64 `json:"gate_p99_ms"`
	Pass      bool    `json:"pass"`
}

type PhaseResult struct {
	Name                  string       `json:"name"`
	TraceN                int          `json:"trace_n"`
	MeasuredSeq           float64      `json:"measured_sequentiality"`
	Stats                 *StatsJSON   `json:"stats,omitempty"`
	Latency               *LatencyJSON `json:"latency,omitempty"`
	MemoryMaxBytes        int64        `json:"memory_max_bytes,omitempty"`
	MemoryMaxMB           float64      `json:"memory_max_mb,omitempty"`
	MemorySamples         []int64      `json:"memory_samples_mb,omitempty"`
	ConsistencyChecks     int          `json:"consistency_checks,omitempty"`
	ConsistencyMismatches int          `json:"consistency_mismatches,omitempty"`
	Gates                 []Gate       `json:"gates"`
	RSSAfterMB            float64      `json:"rss_after_mb,omitempty"`
	ElapsedMS             float64      `json:"elapsed_ms"`
}

type Report struct {
	GeneratedAt string         `json:"generated_at"`
	GoVersion   string         `json:"go_version"`
	Host        string         `json:"host"`
	Config      map[string]any `json:"config"`
	Adaptive    PhaseResult    `json:"adaptive"`
	Latency     PhaseResult    `json:"latency"`
	Soak        PhaseResult    `json:"soak"`
	Baseline    PhaseResult    `json:"baseline_naive_depth64"`
	OverallPass bool           `json:"overall_pass"`
}

func pct(sorted []time.Duration, q float64) time.Duration {
	idx := int(float64(len(sorted)-1) * q)
	return sorted[idx]
}

func rssMB() float64 {
	b, err := os.ReadFile("/proc/self/status")
	if err != nil {
		var ms runtime.MemStats
		runtime.ReadMemStats(&ms)
		return float64(ms.Sys) / 1048576
	}
	for _, line := range strings.Split(string(b), "\n") {
		if strings.HasPrefix(line, "VmRSS:") {
			fields := strings.Fields(line)
			if len(fields) >= 2 {
				var kb int64
				fmt.Sscanf(fields[1], "%d", &kb)
				return float64(kb) / 1024
			}
		}
	}
	return 0
}

func main() {
	outDir := flag.String("out", "artifacts/prefetch-verify", "证据输出目录（相对工作目录或绝对路径）")
	quick := flag.Bool("quick", false, "缩小规模快速自检（不用于正式门禁证据）")
	flag.Parse()

	traceN := driverTraceN
	soakN := soakN
	latN := latencyN
	baseN := baselineN
	if *quick {
		traceN, soakN, latN, baseN = 20_000, 40_000, 800, 600
	}

	report := Report{
		GeneratedAt: time.Now().Format(time.RFC3339),
		GoVersion:   runtime.Version(),
		Host:        fmt.Sprintf("%s/%s", runtime.GOOS, runtime.GOARCH),
		Config: map[string]any{
			"block_size":           blockSize,
			"sequentiality_target": 0.05,
			"depth_ceiling":        64,
			"memory_budget_bytes":  memGateBytes,
			"memory_budget_mb":     200,
			"utilization_gate":     utilGate,
			"latency_gate_ms":      latencyGate.Milliseconds(),
			"trace_n":              traceN,
			"soak_n":               soakN,
			"latency_n":            latN,
			"baseline_n":           baseN,
		},
	}

	var hardFail []string

	// ---------- 阶段 1：自适应引擎主门禁 ----------
	{
		start := time.Now()
		trace, seq := burstTrace(traceN, 0.03, 3, 20261211, 2_000_000)
		dev := newBlockDevice(0, 0)
		e, err := prefetch.New(prefetch.Config{
			Source:      dev,
			BudgetBytes: memGateBytes,
		})
		if err != nil {
			fmt.Fprintln(os.Stderr, "engine init:", err)
			os.Exit(2)
		}

		var maxBytes int64
		var samples []int64
		for i, id := range trace {
			if _, err := e.Read(id); err != nil {
				fmt.Fprintf(os.Stderr, "adaptive Read(%d): %v\n", id, err)
				os.Exit(2)
			}
			if i%10_000 == 0 {
				b := e.ResidentBytes()
				if b > maxBytes {
					maxBytes = b
				}
				samples = append(samples, b/1048576)
			}
		}
		st := e.Stats()
		if st.ResidentBytes > maxBytes {
			maxBytes = st.ResidentBytes
		}

		// 一致性抽样：2000 个轨迹块，引擎读 vs 设备直读。
		mismatch := 0
		const checks = 2000
		for i := 0; i < checks; i++ {
			id := trace[(i*97+13)%len(trace)]
			got, err := e.Read(id)
			if err != nil {
				mismatch++
				continue
			}
			want := dev.direct(id)
			if string(got) != string(want) {
				mismatch++
			}
		}
		rss := rssMB()
		_ = e.Close()

		gates := []Gate{
			{Name: "prefetch_utilization_ge_0.4", Threshold: ">=0.40", Actual: round4(st.Utilization),
				Pass: st.Utilization >= utilGate, Detail: fmt.Sprintf("used=%d issued=%d", st.PrefetchUsed, st.PrefetchIssued)},
			{Name: "resident_memory_le_200MB", Threshold: "<=200MiB", Actual: round2(float64(st.ResidentBytes) / 1048576),
				Pass:   st.ResidentBytes <= memGateBytes && maxBytes <= memGateBytes,
				Detail: fmt.Sprintf("final=%.1fMiB maxSampled=%.1fMiB", float64(st.ResidentBytes)/1048576, float64(maxBytes)/1048576)},
			{Name: "counter_invariant", Threshold: "issued=used+wasted+unusedResident", Actual: 0,
				Pass: st.InvariantOK(), Detail: fmt.Sprintf("issued=%d used=%d wasted=%d unused=%d", st.PrefetchIssued, st.PrefetchUsed, st.PrefetchWasted, st.UnusedResidentBlocks)},
			{Name: "read_consistency", Threshold: "0 mismatches", Actual: float64(mismatch),
				Pass: mismatch == 0, Detail: fmt.Sprintf("checked=%d", checks)},
			{Name: "prefetch_volume_real", Threshold: "issued>=1000", Actual: float64(st.PrefetchIssued),
				Pass: st.PrefetchIssued >= 1000, Detail: "防止以零预取逃避利用率门禁"},
		}
		for _, g := range gates {
			if !g.Pass {
				hardFail = append(hardFail, "adaptive:"+g.Name)
			}
		}
		report.Adaptive = PhaseResult{
			Name: "adaptive_low_sequentiality_gate", TraceN: len(trace), MeasuredSeq: seq,
			Stats: ptr(statsToJSON(st)), MemoryMaxBytes: maxBytes,
			MemoryMaxMB: float64(maxBytes) / 1048576, MemorySamples: samples,
			ConsistencyChecks: checks, ConsistencyMismatches: mismatch,
			Gates: gates, RSSAfterMB: rss, ElapsedMS: float64(time.Since(start).Milliseconds()),
		}
		printPhase("自适应修复（ρ≈0.05，深度天花板 64，预算 200MB）", report.Adaptive)
	}

	// ---------- 阶段 2：延迟 SLO（异步预取 + 模拟块设备延迟） ----------
	{
		start := time.Now()
		trace, _ := burstTrace(latN+latencyWarmup, 0.05, 3, 555, 200_000)
		dev := newBlockDevice(500*time.Microsecond, 500*time.Microsecond)
		e, err := prefetch.New(prefetch.Config{
			Source:      dev,
			BudgetBytes: memGateBytes,
			Async:       true,
			Workers:     4,
		})
		if err != nil {
			fmt.Fprintln(os.Stderr, "latency engine init:", err)
			os.Exit(2)
		}
		for i := 0; i < latencyWarmup; i++ {
			if _, err := e.Read(trace[i]); err != nil {
				fmt.Fprintln(os.Stderr, "warmup:", err)
				os.Exit(2)
			}
		}
		e.Drain()
		runtime.GC()

		lat := make([]time.Duration, 0, latN)
		for _, id := range trace[latencyWarmup:] {
			t0 := time.Now()
			if _, err := e.Read(id); err != nil {
				fmt.Fprintln(os.Stderr, "latency read:", err)
				os.Exit(2)
			}
			lat = append(lat, time.Since(t0))
		}
		e.Drain()
		st := e.Stats()
		_ = e.Close()

		sorted := append([]time.Duration(nil), lat...)
		sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
		var sum time.Duration
		for _, d := range lat {
			sum += d
		}
		mean := sum / time.Duration(len(lat))
		p99 := pct(sorted, 0.99)
		p999 := pct(sorted, 0.999)
		lp := &LatencyJSON{
			N: len(lat), MeanUS: float64(mean) / float64(time.Microsecond),
			P50US:     float64(pct(sorted, 0.5)) / float64(time.Microsecond),
			P90US:     float64(pct(sorted, 0.9)) / float64(time.Microsecond),
			P99US:     float64(p99) / float64(time.Microsecond),
			P999US:    float64(p999) / float64(time.Microsecond),
			MaxUS:     float64(sorted[len(sorted)-1]) / float64(time.Microsecond),
			GateP99MS: latencyGate.Seconds() * 1000,
			Pass:      p99 <= latencyGate && mean <= latencyGate,
		}
		if !lp.Pass {
			hardFail = append(hardFail, "latency:p99<=6ms")
		}
		gates := []Gate{
			{Name: "read_p99_le_6ms", Threshold: "<=6000us", Actual: round2(lp.P99US), Pass: p99 <= latencyGate,
				Detail: fmt.Sprintf("p99=%.0fus max=%.0fus", lp.P99US, lp.MaxUS)},
			{Name: "read_mean_le_6ms", Threshold: "<=6000us", Actual: round2(lp.MeanUS), Pass: mean <= latencyGate,
				Detail: fmt.Sprintf("mean=%.0fus", lp.MeanUS)},
		}
		report.Latency = PhaseResult{
			Name: "read_latency_slo", TraceN: len(lat), Latency: lp, Gates: gates,
			Stats: ptr(statsToJSON(st)), ElapsedMS: float64(time.Since(start).Milliseconds()),
		}
		printPhase("读延迟（模拟设备 0.5–1.0ms/块，异步预取）", report.Latency)
	}

	// ---------- 阶段 3：低顺序度边界长跑 ----------
	{
		start := time.Now()
		trace, seq := burstTrace(soakN, 0.03, 3, 314159, 2_000_000)
		dev := newBlockDevice(0, 0)
		e, err := prefetch.New(prefetch.Config{Source: dev, BudgetBytes: memGateBytes})
		if err != nil {
			fmt.Fprintln(os.Stderr, "soak init:", err)
			os.Exit(2)
		}
		var maxBytes int64
		for i, id := range trace {
			if _, err := e.Read(id); err != nil {
				fmt.Fprintf(os.Stderr, "soak Read(%d): %v\n", id, err)
				os.Exit(2)
			}
			if i%25_000 == 0 {
				if b := e.ResidentBytes(); b > maxBytes {
					maxBytes = b
				}
			}
		}
		st := e.Stats()
		if st.ResidentBytes > maxBytes {
			maxBytes = st.ResidentBytes
		}
		_ = e.Close()

		gates := []Gate{
			{Name: "soak_utilization_ge_0.4", Threshold: ">=0.40", Actual: round4(st.Utilization),
				Pass: st.Utilization >= utilGate, Detail: fmt.Sprintf("n=%d", soakN)},
			{Name: "soak_memory_bounded", Threshold: "<=200MiB", Actual: round2(float64(maxBytes) / 1048576),
				Pass: maxBytes <= memGateBytes && st.ResidentBytes <= memGateBytes},
			{Name: "soak_invariant", Threshold: "balanced", Actual: 0, Pass: st.InvariantOK()},
			{Name: "soak_no_error", Threshold: "errors=0", Actual: float64(st.Errors), Pass: st.Errors == 0,
				Detail: fmt.Sprintf("prefetch_errors=%d", st.PrefetchErrors)},
		}
		for _, g := range gates {
			if !g.Pass {
				hardFail = append(hardFail, "soak:"+g.Name)
			}
		}
		report.Soak = PhaseResult{
			Name: "soak_low_sequentiality_boundary", TraceN: len(trace), MeasuredSeq: seq,
			Stats: ptr(statsToJSON(st)), MemoryMaxBytes: maxBytes, MemoryMaxMB: float64(maxBytes) / 1048576,
			Gates: gates, ElapsedMS: float64(time.Since(start).Milliseconds()),
		}
		printPhase(fmt.Sprintf("长跑（%d 次读，顺序度 %.4f）", len(trace), seq), report.Soak)
	}

	// ---------- 阶段 4：改前基线复现（NaivePolicy 深度 64，无界预算） ----------
	{
		start := time.Now()
		trace, seq := burstTrace(baseN, 0.05, 3, 777, 2_000_000)
		dev := newBlockDevice(0, 0)
		// 事故中的盲预取没有有效内存上界：给 2GiB 预算，让 ~2600×64
		// 个预取块真实驻留，复现题面 ~700MB 量级。
		e, err := prefetch.New(prefetch.Config{
			Source:      dev,
			Policy:      prefetch.NewNaivePolicy(64),
			BudgetBytes: 2 << 30,
		})
		if err != nil {
			fmt.Fprintln(os.Stderr, "baseline init:", err)
			os.Exit(2)
		}
		for _, id := range trace {
			if _, err := e.Read(id); err != nil {
				fmt.Fprintf(os.Stderr, "baseline Read(%d): %v\n", id, err)
				os.Exit(2)
			}
		}
		st := e.Stats()
		rss := rssMB()
		_ = e.Close()

		// 对照结论：盲预取在该负载下利用率远低于 0.4，且常驻远超 200MB。
		baselineBad := st.Utilization < utilGate || st.ResidentBytes > memGateBytes
		gates := []Gate{
			{Name: "baseline_naive_utilization_low", Threshold: "<0.40（复现 89% 浪费）",
				Actual: round4(st.Utilization), Pass: st.Utilization < utilGate,
				Detail: fmt.Sprintf("used=%d issued=%d", st.PrefetchUsed, st.PrefetchIssued)},
			{Name: "baseline_naive_memory_over_200MB", Threshold: ">200MiB（复现 700MB 占用）",
				Actual: round2(float64(st.ResidentBytes) / 1048576), Pass: st.ResidentBytes > memGateBytes,
				Detail: fmt.Sprintf("rss=%.0fMiB", rss)},
			{Name: "baseline_failure_shape_reproduced", Threshold: "util<0.4 或 mem>200MB",
				Actual: boolFloat(baselineBad), Pass: baselineBad},
		}
		// 基线是“改前对照”，其失败形态本身就是期望证据，不计入硬门禁。
		report.Baseline = PhaseResult{
			Name: "baseline_naive_depth64_before_fix", TraceN: len(trace), MeasuredSeq: seq,
			Stats: ptr(statsToJSON(st)), MemoryMaxBytes: st.ResidentBytes,
			MemoryMaxMB: float64(st.ResidentBytes) / 1048576, Gates: gates,
			RSSAfterMB: rss, ElapsedMS: float64(time.Since(start).Milliseconds()),
		}
		printPhase("改前基线（固定深度 64 盲预取，无界）", report.Baseline)
	}

	report.OverallPass = len(hardFail) == 0

	if err := os.MkdirAll(*outDir, 0o755); err != nil {
		fmt.Fprintln(os.Stderr, "mkdir out:", err)
		os.Exit(2)
	}
	path := filepath.Join(*outDir, "summary.json")
	data, err := json.MarshalIndent(report, "", "  ")
	if err != nil {
		fmt.Fprintln(os.Stderr, "json:", err)
		os.Exit(2)
	}
	if err := os.WriteFile(path, data, 0o644); err != nil {
		fmt.Fprintln(os.Stderr, "write summary:", err)
		os.Exit(2)
	}

	fmt.Println()
	if report.OverallPass {
		fmt.Println("PREFETCH_SLO_VERIFY PASS: 利用率>=0.4 / 内存<=200MB / p99<=6ms / 一致 / 计数正确 / 长跑稳定")
		fmt.Println("证据：", path)
		os.Exit(0)
	}
	fmt.Println("PREFETCH_SLO_VERIFY FAIL:", strings.Join(hardFail, ", "))
	fmt.Println("证据：", path)
	os.Exit(1)
}

func printPhase(title string, p PhaseResult) {
	fmt.Printf("\n== %s（%.0fms）==\n", title, p.ElapsedMS)
	if p.MeasuredSeq > 0 {
		fmt.Printf("  负载 n=%d 实测顺序度=%.4f\n", p.TraceN, p.MeasuredSeq)
	}
	if p.Stats != nil {
		s := p.Stats
		fmt.Printf("  issued=%d used=%d wasted=%d unusedRes=%d U=%.3f | 缓存 %d 块 %.1fMiB（预取常驻 %.1fMiB）| depth=%d seqEWMA=%.4f invariant=%v\n",
			s.PrefetchIssued, s.PrefetchUsed, s.PrefetchWasted, s.UnusedResidentBlocks, s.Utilization,
			s.ResidentBlocks, s.ResidentMB, float64(s.PrefetchResidentBytes)/1048576,
			s.Depth, s.SequentialityEWMA, s.InvariantOK)
	}
	if p.Latency != nil {
		l := p.Latency
		fmt.Printf("  延迟 n=%d mean=%.0fus p50=%.0fus p90=%.0fus p99=%.0fus p999=%.0fus max=%.0fus | 门禁 p99<=6000us: %v\n",
			l.N, l.MeanUS, l.P50US, l.P90US, l.P99US, l.P999US, l.MaxUS, l.Pass)
	}
	if p.ConsistencyChecks > 0 {
		fmt.Printf("  一致性抽样 %d 次，不一致 %d\n", p.ConsistencyChecks, p.ConsistencyMismatches)
	}
	if p.MemoryMaxMB > 0 {
		fmt.Printf("  内存峰值 %.1fMiB%s\n", p.MemoryMaxMB, func() string {
			if p.RSSAfterMB > 0 {
				return fmt.Sprintf("；进程 VmRSS≈%.0fMiB（含 Go 运行时）", p.RSSAfterMB)
			}
			return ""
		}())
	}
	for _, g := range p.Gates {
		mark := "PASS"
		if !g.Pass {
			mark = "FAIL"
		}
		actual := g.Actual
		if g.Name == "counter_invariant" || g.Name == "soak_invariant" {
			actual = boolFloat(g.Pass)
		}
		fmt.Printf("  [%s] %-38s actual=%-8v threshold=%s %s\n", mark, g.Name, formatActual(actual), g.Threshold, g.Detail)
	}
}

func formatActual(v float64) string {
	if v == float64(int64(v)) && v < 1e12 {
		return fmt.Sprintf("%d", int64(v))
	}
	return fmt.Sprintf("%.4f", v)
}

func ptr[T any](v T) *T { return &v }

func round2(v float64) float64 { return float64(int64(v*100+sign(v)*0.5)) / 100 }
func round4(v float64) float64 { return float64(int64(v*10000+sign(v)*0.5)) / 10000 }
func sign(v float64) float64 {
	if v < 0 {
		return -1
	}
	return 1
}
func boolFloat(b bool) float64 {
	if b {
		return 1
	}
	return 0
}
