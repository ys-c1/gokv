// Package bloomcheck 是 Bloom 过滤器工单的“黑盒诊断 + 原地热修验收”。
//
// 它不替代 internal/bloom 的生产实现，而是提供：
//   - LegacyFilter/LegacyPath：按工单数字反推的退化配置与粗粒度读路径复现；
//   - BlockDevice/Table：可计数的 4KiB 块设备与块/extent 索引模型；
//   - FilteredKV：并发读写一致性验证组件；
//   - Run：一键跑完诊断、参数门槛、64MiB 预算、读放大对照、并发、长跑，
//     产出带硬门槛判定的 Report（JSON + Markdown）。
//
// 所有门槛都用实测数字判定，任一不过 Run 结果 AllPass=false，
// 命令行入口据此返回非零退出码。
package bloomcheck

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/rand"
	"os"
	"runtime"
	"time"

	"gokv/internal/bloom"
)

// ValueBytes 是验收数据每条值的字节数（与常见 KV 压测一致）。
const ValueBytes = 64

// IncidentKeys 是工单中的键规模：退化过滤器“只覆盖 120000 个键”。
const IncidentKeys = 120000

// Config 是验收规模与时长配置；quick 供一键脚本在平台 3 分钟超时内跑完，
// full 是生产规模证据（5000 万键、贴近 64MiB 上限的过滤器与更长并发/长跑）。
type Config struct {
	Mode               string  `json:"mode"`
	IncidentKeys       int     `json:"incident_keys"`
	FPRNegatives       int     `json:"fpr_negatives"`
	QueryCount         int     `json:"query_count"`
	AbsentRatio        float64 `json:"absent_ratio"`
	ConcurrencySeconds float64 `json:"concurrency_seconds"`
	Writers            int     `json:"writers"`
	Readers            int     `json:"readers"`
	ConcurKeys         int     `json:"concur_keys"`
	SoakKeys           int     `json:"soak_keys"`
	SoakFPR            float64 `json:"soak_fpr"`
	SoakWindows        int     `json:"soak_windows"`
	SoakNegPerWindow   int     `json:"soak_neg_per_window"`
	SoakQueryPerWindow int     `json:"soak_query_per_window"`
	SoakWindowPauseMS  int     `json:"soak_window_pause_ms"`
}

// QuickConfig 返回快速验收配置（约 30–60 秒）。
func QuickConfig() Config {
	return Config{
		Mode:               "quick",
		IncidentKeys:       IncidentKeys,
		FPRNegatives:       200000,
		QueryCount:         120000,
		AbsentRatio:        0.4,
		ConcurrencySeconds: 4,
		Writers:            8,
		Readers:            16,
		ConcurKeys:         200,
		SoakKeys:           1_000_000,
		SoakFPR:            0.005,
		SoakWindows:        12,
		SoakNegPerWindow:   40000,
		SoakQueryPerWindow: 60000,
		SoakWindowPauseMS:  200,
	}
}

// FullConfig 返回完整验收配置（数分钟，手动复跑取证用）。
func FullConfig() Config {
	return Config{
		Mode:               "full",
		IncidentKeys:       IncidentKeys,
		FPRNegatives:       500000,
		QueryCount:         240000,
		AbsentRatio:        0.4,
		ConcurrencySeconds: 20,
		Writers:            8,
		Readers:            16,
		ConcurKeys:         200,
		SoakKeys:           50_000_000,
		SoakFPR:            0.008, // 50M@0.8% 约 61MiB，贴近 64MiB 上限
		SoakWindows:        30,
		SoakNegPerWindow:   50000,
		SoakQueryPerWindow: 100000,
		SoakWindowPauseMS:  1000,
	}
}

// ConfigFor 按模式名取配置，未知模式按 quick。
func ConfigFor(mode string) Config {
	if mode == "full" {
		c := FullConfig()
		c.Mode = "full"
		return c
	}
	c := QuickConfig()
	c.Mode = "quick"
	return c
}

// Gate 是一条硬门槛及其判定证据。
type Gate struct {
	Name        string  `json:"name"`
	Requirement string  `json:"requirement"`
	Op          string  `json:"op"` // "<="、">="、"range"、"bool"
	Value       float64 `json:"value"`
	Limit       float64 `json:"limit,omitempty"`
	Min         float64 `json:"min,omitempty"`
	Unit        string  `json:"unit,omitempty"`
	Pass        bool    `json:"pass"`
	Detail      string  `json:"detail,omitempty"`
}

// HostInfo 记录运行环境。
type HostInfo struct {
	GOOS      string `json:"goos"`
	GOARCH    string `json:"goarch"`
	CPUs      int    `json:"cpus"`
	GoVersion string `json:"go_version"`
}

// FilterInfo 是一个过滤器配置的参数与实测结果快照。
type FilterInfo struct {
	Capacity       int     `json:"capacity"`
	TargetFPR      float64 `json:"target_fpr"`
	Bits           uint64  `json:"bits"`
	Bytes          int     `json:"bytes"`
	MiB            float64 `json:"mib"`
	K              int     `json:"k"`
	TheoreticalFPR float64 `json:"theoretical_fpr"`
	MeasuredFPR    float64 `json:"measured_fpr"`
	MeasuredHits   int     `json:"measured_hits"`
	Samples        int     `json:"samples"`
}

// LegacyInfo 是退化基线复现结果。
type LegacyInfo struct {
	AllocBytes    int     `json:"alloc_bytes"`
	AllocMiB      float64 `json:"alloc_mib"`
	EffectiveBits uint64  `json:"effective_bits"`
	EffectiveKiB  float64 `json:"effective_kib"`
	K             int     `json:"k"`
	FormulaFPR    float64 `json:"formula_fpr"`
	MeasuredFPR   float64 `json:"measured_fpr"`
	MeasuredHits  int     `json:"measured_hits"`
	Samples       int     `json:"samples"`
}

// Diagnosis 汇总 before/after 参数诊断。
type Diagnosis struct {
	IncidentKeys int        `json:"incident_keys"`
	Legacy       LegacyInfo `json:"legacy"`
	Fixed        FilterInfo `json:"fixed"`
}

// CapacityProof 验证 64MiB 预算是硬约束。
type CapacityProof struct {
	ProofKeys          int     `json:"proof_keys"`
	ProofTargetFPR     float64 `json:"proof_target_fpr"`
	K                  int     `json:"k"`
	FilterBytes        int     `json:"filter_bytes"`
	FilterMiB          float64 `json:"filter_mib"`
	TheoreticalFPR     float64 `json:"theoretical_fpr"`
	BudgetLimitBytes   int64   `json:"budget_limit_bytes"`
	OverBudgetKeys     int     `json:"over_budget_keys"`
	OverBudgetRejected bool    `json:"over_budget_rejected"`
	OverBudgetError    string  `json:"over_budget_error,omitempty"`
	MaxFilterBytes     int     `json:"max_filter_bytes"`
}

// ReadComparison 是两条读路径在同一查询序列上的对照。
type ReadComparison struct {
	QueryCount          int          `json:"query_count"`
	ExistingQueries     int          `json:"existing_queries"`
	AbsentQueries       int          `json:"absent_queries"`
	Legacy              PathMetrics  `json:"legacy"`
	Fixed               PathMetrics  `json:"fixed"`
	BlockReductionRatio float64      `json:"block_reduction_ratio_x"`
	FixedFilterLatency  LatencyStats `json:"fixed_filter_latency"`
}

// Report 是一次完整验收的结果。
type Report struct {
	Tool           string            `json:"tool"`
	Mode           string            `json:"mode"`
	GeneratedAt    time.Time         `json:"generated_at"`
	ElapsedSeconds float64           `json:"elapsed_seconds"`
	Host           HostInfo          `json:"host"`
	Config         Config            `json:"config"`
	Diagnosis      Diagnosis         `json:"diagnosis"`
	ReadComparison ReadComparison    `json:"read_comparison"`
	Capacity       CapacityProof     `json:"capacity_proof"`
	Concurrency    ConcurrencyResult `json:"concurrency"`
	Soak           SoakResult        `json:"soak"`
	Gates          []Gate            `json:"gates"`
	AllPass        bool              `json:"all_pass"`
	Failures       []string          `json:"failures"`
}

// BloomFPRFormula 返回经典理论误判率 (1-exp(-kn/m))^k。
func BloomFPRFormula(n int, m uint64, k int) float64 {
	if n <= 0 || m == 0 || k <= 0 {
		return 0
	}
	return math.Pow(1-math.Exp(-float64(k)*float64(n)/float64(m)), float64(k))
}

// BuildQueries 生成固定种子的混合查询序列：约 absentRatio 为不存在键，
// 其余为表内 user:%08d 键（序号范围 [0,keyCount)）。existing 与返回键一一对应。
func BuildQueries(keyCount, n int, absentRatio float64, seed int64) ([]string, []bool) {
	rnd := rand.New(rand.NewSource(seed))
	qs := make([]string, n)
	existing := make([]bool, n)
	for i := 0; i < n; i++ {
		if rnd.Float64() < absentRatio {
			qs[i] = fmt.Sprintf("ghost:%08d", rnd.Intn(keyCount*2))
		} else {
			idx := rnd.Intn(keyCount)
			qs[i] = fmt.Sprintf("user:%08d", idx)
			existing[i] = true
		}
	}
	return qs, existing
}

// MeasureFilterLatency 对一批键逐个计时 MayContain，返回分位统计。
func MeasureFilterLatency(f *bloom.Filter, keys []string) LatencyStats {
	d := make([]time.Duration, len(keys))
	for i, k := range keys {
		t0 := time.Now()
		_ = f.MayContain(k)
		d[i] = time.Since(t0)
	}
	return StatsFromDurations(d)
}

// Run 执行完整验收并返回报告。任何场景本身的构造错误都会返回 error；
// 门槛不达标不返回 error，而是体现在 Report.AllPass 与 Gates 中。
func Run(mode string) (*Report, error) {
	cfg := ConfigFor(mode)
	rep := &Report{
		Tool:        "gokv-bloomcheck",
		Mode:        cfg.Mode,
		GeneratedAt: time.Now().UTC(),
		Host: HostInfo{
			GOOS:      runtime.GOOS,
			GOARCH:    runtime.GOARCH,
			CPUs:      runtime.NumCPU(),
			GoVersion: runtime.Version(),
		},
		Config: cfg,
	}
	t0 := time.Now()

	// ---- 1. 同一数据集：120000 个键、64 字节值，打包成 4KiB 块 ----
	keys := make([]string, cfg.IncidentKeys)
	vals := make([][]byte, cfg.IncidentKeys)
	value := make([]byte, ValueBytes)
	for i := range value {
		value[i] = 'v'
	}
	for i := 0; i < cfg.IncidentKeys; i++ {
		keys[i] = fmt.Sprintf("user:%08d", i)
		vals[i] = value // 只读共享；scanBlock 命中时返回副本
	}
	table := BuildTable(keys, vals, BlockSize, ExtentBlocks)

	// ---- 2. 工单退化基线复现：64MiB 分配 + 621k 有效位 + k=4 + 旧哈希 ----
	rep.Diagnosis.IncidentKeys = cfg.IncidentKeys
	legacy := NewLegacyFilter(LegacyAllocBytes, LegacyEffectiveBits, LegacyK)
	for _, k := range keys {
		legacy.Add(k)
	}
	lHits, lRate := legacy.MeasureFPR("ghost:", cfg.FPRNegatives)
	rep.Diagnosis.Legacy = LegacyInfo{
		AllocBytes:    legacy.AllocBytes(),
		AllocMiB:      float64(legacy.AllocBytes()) / 1048576,
		EffectiveBits: legacy.EffectiveBits(),
		EffectiveKiB:  float64(legacy.EffectiveBits()) / 8 / 1024,
		K:             legacy.K(),
		FormulaFPR:    BloomFPRFormula(cfg.IncidentKeys, legacy.EffectiveBits(), legacy.K()),
		MeasuredFPR:   lRate,
		MeasuredHits:  lHits,
		Samples:       cfg.FPRNegatives,
	}

	// ---- 3. 热修过滤器：按 0.5% 目标求 m/k（对 1% 硬门槛留余量）----
	fixed, err := bloom.NewForFPR(cfg.IncidentKeys, 0.005)
	if err != nil {
		return nil, fmt.Errorf("构造热修过滤器失败: %w", err)
	}
	for _, k := range keys {
		fixed.Add(k)
	}
	fHits := 0
	for i := 0; i < cfg.FPRNegatives; i++ {
		if fixed.MayContain(fmt.Sprintf("ghost:%09d", i)) {
			fHits++
		}
	}
	fRate := float64(fHits) / float64(cfg.FPRNegatives)
	rep.Diagnosis.Fixed = FilterInfo{
		Capacity:       cfg.IncidentKeys,
		TargetFPR:      0.005,
		Bits:           fixed.Bits(),
		Bytes:          fixed.Bytes(),
		MiB:            float64(fixed.Bytes()) / 1048576,
		K:              fixed.K(),
		TheoreticalFPR: fixed.TheoreticalFPR(),
		MeasuredFPR:    fRate,
		MeasuredHits:   fHits,
		Samples:        cfg.FPRNegatives,
	}

	// ---- 4. 同一查询序列上的读放大对照 ----
	queries, existing := BuildQueries(cfg.IncidentKeys, cfg.QueryCount, cfg.AbsentRatio, 20261211)
	lm, fm, _, _ := RunReadComparison(table, fixed, legacy, queries, existing)
	existingN, absentN := 0, 0
	for _, e := range existing {
		if e {
			existingN++
		} else {
			absentN++
		}
	}
	ratio := 0.0
	if fm.TotalBlockReads > 0 {
		ratio = float64(lm.TotalBlockReads) / float64(fm.TotalBlockReads)
	}
	rep.ReadComparison = ReadComparison{
		QueryCount:          len(queries),
		ExistingQueries:     existingN,
		AbsentQueries:       absentN,
		Legacy:              lm,
		Fixed:               fm,
		BlockReductionRatio: ratio,
		FixedFilterLatency:  MeasureFilterLatency(fixed, queries),
	}

	// ---- 5. 64MiB 预算硬约束证明 ----
	capF, err := bloom.NewForFPR(50_000_000, 0.01)
	if err != nil {
		return nil, fmt.Errorf("构造 50M 容量证明过滤器失败: %w", err)
	}
	_, capErr := bloom.NewForFPR(100_000_000, 0.01)
	budgetRejected := errors.Is(capErr, bloom.ErrBudgetExceeded)
	capErrText := ""
	if capErr != nil {
		capErrText = capErr.Error()
	}
	maxBytes := fixed.Bytes()
	if capF.Bytes() > maxBytes {
		maxBytes = capF.Bytes()
	}

	// ---- 6. 并发读写一致性 ----
	rep.Concurrency = RunConcurrency(
		time.Duration(cfg.ConcurrencySeconds*float64(time.Second)),
		cfg.Writers, cfg.Readers, cfg.ConcurKeys)

	// ---- 7. 容量上限附近分窗口长跑 ----
	rep.Soak = RunSoak(cfg, cfg.Mode)
	if rep.Soak.FilterBytes > maxBytes {
		maxBytes = rep.Soak.FilterBytes
	}
	rep.Capacity = CapacityProof{
		ProofKeys:          50_000_000,
		ProofTargetFPR:     0.01,
		K:                  capF.K(),
		FilterBytes:        capF.Bytes(),
		FilterMiB:          float64(capF.Bytes()) / 1048576,
		TheoreticalFPR:     capF.FPRAt(50_000_000),
		BudgetLimitBytes:   bloom.DefaultMaxBytes,
		OverBudgetKeys:     100_000_000,
		OverBudgetRejected: budgetRejected,
		OverBudgetError:    capErrText,
		MaxFilterBytes:     maxBytes,
	}

	// ---- 8. 硬门槛 ----
	rep.Gates = buildGates(rep)
	for _, g := range rep.Gates {
		if !g.Pass {
			rep.Failures = append(rep.Failures, fmt.Sprintf("%s: 实测 %.6g %s 未满足 %s",
				g.Name, g.Value, g.Unit, g.Requirement))
		}
	}
	rep.AllPass = len(rep.Failures) == 0
	rep.ElapsedSeconds = time.Since(t0).Seconds()
	return rep, nil
}

func buildGates(r *Report) []Gate {
	d := r.Diagnosis
	rc := r.ReadComparison
	cp := r.Capacity
	cc := r.Concurrency
	sk := r.Soak

	gates := []Gate{
		{
			Name: "fpr_after_fix_le_1pct", Requirement: "热修后实测误判率 ≤ 1%",
			Op: "<=", Value: d.Fixed.MeasuredFPR, Limit: 0.01, Unit: "ratio",
			Pass: d.Fixed.MeasuredFPR <= 0.01,
			Detail: fmt.Sprintf("n=%d，%d 个不存在键实测 hits=%d（设计目标 0.5%%，参数 m=%d bit k=%d，理论 %.5f）",
				d.Fixed.Capacity, d.Fixed.Samples, d.Fixed.MeasuredHits, d.Fixed.Bits, d.Fixed.K, d.Fixed.TheoreticalFPR),
		},
		{
			Name: "memory_le_64mib", Requirement: "所有生产过滤器位图内存 ≤ 64MiB",
			Op: "<=", Value: float64(cp.MaxFilterBytes) / 1048576, Limit: 64, Unit: "MiB",
			Pass: int64(cp.MaxFilterBytes) <= cp.BudgetLimitBytes,
			Detail: fmt.Sprintf("最大配置为 soak(%d 键, p=%.3f) 与 50M/1%% 证明配置；max=%d 字节（%.2f MiB），预算 %d 字节",
				sk.CapacityKeys, sk.TargetFPR, cp.MaxFilterBytes, float64(cp.MaxFilterBytes)/1048576, cp.BudgetLimitBytes),
		},
		{
			Name: "filter_query_p99_le_4ms", Requirement: "过滤器查询 p99 延迟 ≤ 4ms",
			Op: "<=", Value: rc.FixedFilterLatency.P99MS, Limit: 4, Unit: "ms",
			Pass: rc.FixedFilterLatency.P99MS <= 4,
			Detail: fmt.Sprintf("MayContain n=%d：p50=%.4f p95=%.4f p99=%.4f p999=%.4f max=%.4f ms；端到端 Get p99=%.4f ms",
				rc.FixedFilterLatency.N, rc.FixedFilterLatency.P50MS, rc.FixedFilterLatency.P95MS,
				rc.FixedFilterLatency.P99MS, rc.FixedFilterLatency.P999MS, rc.FixedFilterLatency.MaxMS,
				rc.Fixed.Latency.P99MS),
		},
		{
			Name: "concurrent_read_consistent", Requirement: "并发写入期间读到的值一致、无错值/漏键/意外错误",
			Op: "bool", Value: float64(cc.BadValues + cc.MissingExisting + cc.UnexpectedErrs), Limit: 0, Unit: "bad",
			Pass: cc.Consistent && cc.Reads >= 10000,
			Detail: fmt.Sprintf("%ds：%d 写goroutine/%d 读goroutine/%d 键；puts=%d reads=%d 合法404=%d 错值=%d 已存键漏读=%d 意外错误=%d；读 p99=%.4f ms",
				int(cc.DurationSeconds), cc.Writers, cc.Readers, cc.Keys, cc.Puts, cc.Reads,
				cc.ExpectedMisses, cc.BadValues, cc.MissingExisting, cc.UnexpectedErrs, cc.ReadP99MS),
		},
		{
			Name: "soak_near_capacity_no_degrade", Requirement: "容量上限附近分窗口长跑：累计 FPR≤1%、零漏判、p99≤4ms、内存稳定",
			Op: "range", Value: sk.CumulativeFPR, Limit: 0.01, Unit: "ratio",
			Pass: sk.CumulativeFPR <= 0.01 && sk.TotalFalseNeg == 0 && sk.MaxWindowP99MS <= 4 && sk.MemoryStable,
			Detail: fmt.Sprintf("mode=%s 容量=%d 键（过滤器 %.2f MiB, k=%d, 理论FPR=%.5f），%d 窗口累计负探测 %d、FP=%d、漏判=%d；单窗口最大FPR=%.5f、最大p99=%.4f ms；内存稳定=%v；RSS HWM=%d KiB；耗时 %.1fs",
				sk.Mode, sk.CapacityKeys, sk.FilterMiB, sk.K, sk.TheoreticalFPR, len(sk.Windows),
				sk.CumulativeNeg, sk.CumulativeFP, sk.TotalFalseNeg, sk.MaxWindowFPR, sk.MaxWindowP99MS,
				sk.MemoryStable, sk.RSSHWMKB, sk.ElapsedSeconds),
		},
		{
			Name: "fixed_path_blocks_per_hit_le_1_05", Requirement: "热修读路径每次真实命中只读 1 个数据块（≤1.05）",
			Op: "<=", Value: rc.Fixed.BlocksPerTrueHit, Limit: 1.05, Unit: "blocks/hit",
			Pass: rc.Fixed.BlocksPerTrueHit <= 1.05,
			Detail: fmt.Sprintf("真实命中查询 %d 次，块读 %d，平均 %.4f 块/命中；阴性查询块读 0；假阳性放行 %d 次",
				rc.Fixed.TrueHitQueries, rc.Fixed.HitBlockReads, rc.Fixed.BlocksPerTrueHit, rc.Fixed.FalsePositivePasses),
		},
		{
			Name: "read_amplification_removed_ge_2_5x", Requirement: "对照退化路径，总块读下降至少 2.5 倍（工单为 3 倍）",
			Op: ">=", Value: rc.BlockReductionRatio, Limit: 2.5, Unit: "x",
			Pass: rc.BlockReductionRatio >= 2.5,
			Detail: fmt.Sprintf("同一 %d 查询：退化路径总块读=%d（%.4f/查询，命中 %.4f 块/次），热修路径=%d（%.4f/查询，命中 %.4f 块/次），下降 %.2f 倍",
				rc.QueryCount, rc.Legacy.TotalBlockReads, rc.Legacy.ReadsPerQuery, rc.Legacy.BlocksPerTrueHit,
				rc.Fixed.TotalBlockReads, rc.Fixed.ReadsPerQuery, rc.Fixed.BlocksPerTrueHit, rc.BlockReductionRatio),
		},
		{
			Name: "diagnosis_legacy_fpr_reproduced", Requirement: "诊断模型复现工单 8.4% 误判（实测落在 5%–12% 带内）",
			Op: "range", Value: d.Legacy.MeasuredFPR, Min: 0.05, Limit: 0.12, Unit: "ratio",
			Pass: d.Legacy.MeasuredFPR >= 0.05 && d.Legacy.MeasuredFPR <= 0.12,
			Detail: fmt.Sprintf("退化配置：分配 %.0f MiB 但有效位仅 %d bit（%.1f KiB）、k=%d、n=%d；公式 FPR=%.4f，%d 负键实测 FPR=%.4f（hits=%d）",
				d.Legacy.AllocMiB, d.Legacy.EffectiveBits, d.Legacy.EffectiveKiB, d.Legacy.K, d.IncidentKeys,
				d.Legacy.FormulaFPR, d.Legacy.Samples, d.Legacy.MeasuredFPR, d.Legacy.MeasuredHits),
		},
		{
			Name: "diagnosis_legacy_three_blocks_reproduced", Requirement: "诊断模型复现命中平均 3 块读（≥2.5）",
			Op: ">=", Value: rc.Legacy.BlocksPerTrueHit, Limit: 2.5, Unit: "blocks/hit",
			Pass: rc.Legacy.BlocksPerTrueHit >= 2.5,
			Detail: fmt.Sprintf("粗粒度 extent（每 %d 块一组）下 %d 次真实命中平均读 %.4f 块",
				ExtentBlocks, rc.Legacy.TrueHitQueries, rc.Legacy.BlocksPerTrueHit),
		},
		{
			Name: "budget_rejection_is_hard", Requirement: "超出 64MiB 预算的配置必须被明确拒绝",
			Op: "bool", Value: boolFloat(cp.OverBudgetRejected), Limit: 1, Unit: "bool",
			Pass: cp.OverBudgetRejected,
			Detail: fmt.Sprintf("NewForFPR(%d 键, p=%.2f) 返回 ErrBudgetExceeded=%v（%s）；%d 键/p=%.2f 配置实际 %.2f MiB、k=%d、理论FPR=%.5f，在预算内",
				cp.OverBudgetKeys, cp.ProofTargetFPR, cp.OverBudgetRejected, cp.OverBudgetError,
				cp.ProofKeys, cp.ProofTargetFPR, cp.FilterMiB, cp.K, cp.TheoreticalFPR),
		},
	}
	return gates
}

func boolFloat(b bool) float64 {
	if b {
		return 1
	}
	return 0
}

// WriteJSON 把报告写成缩进 JSON。
func WriteJSON(r *Report, path string) error {
	b, err := json.MarshalIndent(r, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(path, b, 0o644)
}
