package manifestcheck

import (
	"errors"
	"fmt"
	"os"
	"runtime"
	"sort"
	"strings"
	"time"

	"gokv/internal/manifest"
	"gokv/internal/model"
)

// StartupBudget 是题面规定的启动耗时上限 4 秒。
const StartupBudget = 4 * time.Second

// Config 控制验收场景的规模与落点。零值会套用题面默认值。
type Config struct {
	// Rounds 是修复后的重复重启轮数。
	Rounds int
	// LegacyRounds 是旧路径重复解析轮数。
	LegacyRounds int
	// ReadTotal 是修复后循环读负载的请求数（默认 10000）。
	ReadTotal int
	// Root 非空时在该目录构造现场（不自动清理）；为空则用临时目录。
	Root string
	// KeepRoot 为 true 时保留临时现场目录并在报告里记录路径。
	KeepRoot bool
}

// Gate 是一条题面硬指标的判定结果。
type Gate struct {
	Name      string `json:"name"`
	Pass      bool   `json:"pass"`
	Actual    string `json:"actual"`
	Threshold string `json:"threshold"`
	Detail    string `json:"detail,omitempty"`
}

// RoundMetric 记录一轮重启的实测。
type RoundMetric struct {
	Round        int     `json:"round"`
	StartupMS    float64 `json:"startup_ms"`
	Hash         string  `json:"hash"`
	TornTail     bool    `json:"torn_tail"`
	Adopted      int     `json:"adopted"`
	Evicted      int     `json:"evicted"`
	HealingEdits int     `json:"healing_edits"`
}

// UsageReport 是占用对照的可序列化版本。
type UsageReport struct {
	ManifestFiles  int     `json:"manifest_files"`
	DiskFiles      int     `json:"disk_files"`
	ManifestBytes  int64   `json:"manifest_bytes"`
	DiskBytes      int64   `json:"disk_bytes"`
	DriftBytes     int64   `json:"drift_bytes"`
	MaxFileBytes   int64   `json:"max_file_bytes"`
	DriftFileEquiv float64 `json:"drift_file_equiv"`
}

// FixedReport 是热修后恢复路径的实测。
type FixedReport struct {
	TornRecovered       bool        `json:"torn_recovered"`
	TornReason          string      `json:"torn_reason"`
	TornBytes           int64       `json:"torn_bytes"`
	TruncatedTo         int64       `json:"truncated_to"`
	Replayed            int         `json:"replayed"`
	PrefixStateFiles    int         `json:"prefix_state_files"`
	FirstRecoveryMS     float64     `json:"first_recovery_no_reconcile_ms"`
	Adopted             []string    `json:"adopted"`
	Evicted             []string    `json:"evicted"`
	HealingEdits        int         `json:"healing_edits"`
	JournalRecordsAfter int         `json:"journal_records_after"`
	HealedStartupMS     float64     `json:"healed_startup_ms"`
	ListExact           bool        `json:"list_exact_with_disk"`
	ReadTotal           int         `json:"read_total"`
	ReadFailed          int         `json:"read_failed"`
	ReadMismatch        int         `json:"read_mismatch"`
	FullChecked         int         `json:"full_checked"`
	FullMismatch        int         `json:"full_mismatch"`
	GhostProbeNotFound  int         `json:"ghost_probe_not_found"`
	Usage               UsageReport `json:"usage"`
	CanonicalHash       string      `json:"canonical_hash"`
	MaxStartupMS        float64     `json:"max_startup_ms"`
}

// SeedSummary 记录现场构造参数。
type SeedSummary struct {
	KeepFiles            int `json:"keep_files"`
	GhostFiles           int `json:"ghost_files"`
	LiveFiles            int `json:"live_files"`
	DiskFiles            int `json:"disk_files"`
	JournalPrefixRecords int `json:"journal_prefix_records"`
	HalfTailBytes        int `json:"half_tail_bytes"`
}

// Report 是一次完整验收的结果，可直接序列化为 JSON / Markdown。
type Report struct {
	UID         string        `json:"uid"`
	Title       string        `json:"title"`
	GeneratedAt time.Time     `json:"generated_at"`
	ElapsedMS   float64       `json:"elapsed_ms"`
	GoVersion   string        `json:"go_version"`
	OS          string        `json:"os"`
	Arch        string        `json:"arch"`
	CPUs        int           `json:"cpus"`
	Config      Config        `json:"config"`
	Root        string        `json:"root,omitempty"`
	Seed        SeedSummary   `json:"seed"`
	Legacy      *LegacyReport `json:"legacy"`
	Fixed       *FixedReport  `json:"fixed"`
	Rounds      []RoundMetric `json:"rounds"`
	Gates       []Gate        `json:"gates"`
	Pass        bool          `json:"pass"`
}

// DefaultConfig 返回题面规模的默认配置。
func DefaultConfig() Config {
	return Config{Rounds: DefaultRounds, LegacyRounds: LegacyRounds, ReadTotal: ReadTotal}
}

// Run 构造事故现场并执行全部对照与门槛判定。任何基础设施错误都作为
// error 返回；指标不达标不返回 error，而是体现在 Report.Pass / Gates。
func Run(cfg Config) (*Report, error) {
	if cfg.Rounds <= 0 {
		cfg.Rounds = DefaultRounds
	}
	if cfg.LegacyRounds <= 0 {
		cfg.LegacyRounds = LegacyRounds
	}
	if cfg.ReadTotal <= 0 {
		cfg.ReadTotal = ReadTotal
	}
	started := time.Now()
	rep := &Report{
		UID:         "reczz28jocfoJUsl",
		Title:       "manifest 重启一致性工单验收（6 幽灵 / 2 缺失 / 半记录尾 / 1.2% 读失败）",
		GeneratedAt: time.Now().UTC(),
		GoVersion:   runtime.Version(),
		OS:          runtime.GOOS,
		Arch:        runtime.GOARCH,
		CPUs:        runtime.NumCPU(),
		Config:      cfg,
	}

	root := cfg.Root
	cleanup := false
	if root == "" {
		dir, err := os.MkdirTemp("", "manifestcheck-*")
		if err != nil {
			return nil, err
		}
		root = dir
		if !cfg.KeepRoot {
			cleanup = true
		}
	}
	rep.Root = root
	if cleanup {
		defer os.RemoveAll(root)
	}

	inc, err := BuildIncident(root)
	if err != nil {
		return nil, fmt.Errorf("构造事故现场: %w", err)
	}
	rep.Seed = SeedSummary{
		KeepFiles:            KeepCount,
		GhostFiles:           GhostCount,
		LiveFiles:            LiveCount,
		DiskFiles:            len(inc.DiskTruth),
		JournalPrefixRecords: inc.PrefixRecords,
		HalfTailBytes:        inc.HalfTailBytes,
	}

	// ---- 旧路径对照（只读，不破坏半记录现场）----
	legacy, err := LegacyEvaluate(inc, cfg.LegacyRounds)
	if err != nil {
		return nil, fmt.Errorf("旧路径评估: %w", err)
	}
	rep.Legacy = legacy

	// ---- 修复阶段 A：只做半记录恢复 + 前缀重放，不对账 ----
	tA := time.Now()
	sPrefix, repA, err := manifest.OpenStore(root, manifest.WithReconcile(false))
	if err != nil {
		return nil, fmt.Errorf("阶段A 日志恢复: %w", err)
	}
	prefixFiles := len(sPrefix.List())
	prefixHash := sPrefix.StateHash()
	if err := sPrefix.Close(); err != nil {
		return nil, err
	}
	firstRecoveryMS := float64(time.Since(tA).Microseconds()) / 1000.0

	// ---- 修复阶段 B：默认打开，截断半记录并与磁盘对账收敛 ----
	tB := time.Now()
	s, repB, err := manifest.OpenStore(root)
	if err != nil {
		return nil, fmt.Errorf("阶段B 恢复对账: %w", err)
	}
	healedStartupMS := float64(time.Since(tB).Microseconds()) / 1000.0

	fx := &FixedReport{
		TornRecovered:       repA.TornTail,
		TornReason:          repA.TornReason,
		TornBytes:           repA.TornBytes,
		TruncatedTo:         repA.TruncatedTo,
		Replayed:            repA.Replayed,
		PrefixStateFiles:    prefixFiles,
		FirstRecoveryMS:     firstRecoveryMS,
		Adopted:             append([]string(nil), repB.Adopted...),
		Evicted:             append([]string(nil), repB.Evicted...),
		HealingEdits:        repB.HealingEdits,
		JournalRecordsAfter: repB.JournalRecordsAfter,
		HealedStartupMS:     healedStartupMS,
	}

	// 清单与磁盘真值逐元数据比对。
	fx.ListExact = compareListToTruth(s.List(), inc)
	fx.CanonicalHash = s.StateHash()

	// ---- 修复后读负载：10000 次循环读，全部校验内容 ----
	canonical := inc.CanonicalNames()
	plan := make([]ReadOp, 0, cfg.ReadTotal)
	for i := 0; i < cfg.ReadTotal; i++ {
		plan = append(plan, ReadOp{Name: canonical[i%len(canonical)], Verify: true})
	}
	ro := executeStoreReads(s, plan, inc.DiskTruth)
	fx.ReadTotal = ro.Total
	fx.ReadFailed = ro.Failed
	fx.ReadMismatch = ro.Mismatch

	// 每个磁盘文件完整读一遍并比对。
	for _, name := range canonical {
		data, err := s.ReadFile(name)
		if err != nil {
			fx.FullMismatch++
			continue
		}
		fx.FullChecked++
		if !bytesEqual(data, inc.DiskTruth[name]) {
			fx.FullMismatch++
		}
	}
	// 6 个幽灵名字现在必须明确返回 ErrNotFound，而不是读到错误内容。
	for _, g := range inc.Ghosts {
		_, err := s.ReadFile(g)
		if errors.Is(err, model.ErrNotFound) {
			fx.GhostProbeNotFound++
		}
	}

	usage, err := s.Usage()
	if err != nil {
		return nil, err
	}
	fx.Usage = UsageReport{
		ManifestFiles:  usage.ManifestFiles,
		DiskFiles:      usage.DiskFiles,
		ManifestBytes:  usage.ManifestBytes,
		DiskBytes:      usage.DiskBytes,
		DriftBytes:     usage.DriftBytes,
		MaxFileBytes:   usage.MaxFileBytes,
		DriftFileEquiv: usage.DriftFileEquiv,
	}

	// ---- 多轮重启：每轮重新打开，比对哈希与补偿行为 ----
	maxStartup := maxFloat(firstRecoveryMS, healedStartupMS)
	if err := s.Close(); err != nil {
		return nil, err
	}
	for r := 0; r < cfg.Rounds; r++ {
		t0 := time.Now()
		sr, rr, err := manifest.OpenStore(root)
		if err != nil {
			return nil, fmt.Errorf("重启轮 %d: %w", r+1, err)
		}
		ms := float64(time.Since(t0).Microseconds()) / 1000.0
		if ms > maxStartup {
			maxStartup = ms
		}
		rep.Rounds = append(rep.Rounds, RoundMetric{
			Round:        r + 1,
			StartupMS:    ms,
			Hash:         sr.StateHash(),
			TornTail:     rr.TornTail,
			Adopted:      len(rr.Adopted),
			Evicted:      len(rr.Evicted),
			HealingEdits: rr.HealingEdits,
		})
		if err := sr.Close(); err != nil {
			return nil, err
		}
	}
	fx.MaxStartupMS = maxStartup
	rep.Fixed = fx

	rep.Gates = buildGates(rep, prefixHash)
	rep.Pass = true
	for _, g := range rep.Gates {
		if !g.Pass {
			rep.Pass = false
			break
		}
	}
	rep.ElapsedMS = float64(time.Since(started).Microseconds()) / 1000.0
	return rep, nil
}

// executeStoreReads 通过 Store 的清单读路径执行计划，统计失败与内容不一致。
func executeStoreReads(s *manifest.Store, plan []ReadOp, truth map[string][]byte) ReadOutcome {
	out := ReadOutcome{Total: len(plan)}
	for _, op := range plan {
		data, err := s.ReadFile(op.Name)
		if err != nil {
			out.Failed++
			if len(out.FailedNames) < 12 {
				out.FailedNames = append(out.FailedNames, op.Name)
			}
			continue
		}
		if op.Verify {
			want, ok := truth[op.Name]
			if !ok || !bytesEqual(data, want) {
				out.Mismatch++
			}
		}
	}
	return out
}

func compareListToTruth(list []manifest.FileMeta, inc *Incident) bool {
	if len(list) != len(inc.DiskTruth) {
		return false
	}
	want := map[string]int64{}
	for name, data := range inc.DiskTruth {
		want[name] = int64(len(data))
	}
	for _, m := range list {
		size, ok := want[m.Name]
		if !ok || m.Bytes != size {
			return false
		}
	}
	return true
}

func buildGates(rep *Report, prefixHash string) []Gate {
	leg := rep.Legacy
	fx := rep.Fixed
	var gates []Gate
	add := func(name, actual, threshold string, pass bool, detail ...string) {
		g := Gate{Name: name, Pass: pass, Actual: actual, Threshold: threshold}
		if len(detail) > 0 {
			g.Detail = detail[0]
		}
		gates = append(gates, g)
	}

	// 1. 旧路径精确复现 6 多出 / 2 缺失。
	sigPass := len(leg.ExtraGhosts) == GhostCount && len(leg.MissingLive) == LiveCount
	add("G1 旧路径复现工单偏差（+6 已删除 / -2 在用）",
		fmt.Sprintf("多出=%d %v；缺失=%d %v", len(leg.ExtraGhosts), leg.ExtraGhosts, len(leg.MissingLive), leg.MissingLive),
		"多出=6 [del-00..05]；缺失=2 [live-00..01]", sigPass)

	// 2. 旧路径读失败率精确为 1.2%。
	ratePct := leg.FailureRate * 100
	ratePass := leg.ReadFailed == 120 && leg.ReadTotal == ReadTotal &&
		absFloat(leg.FailureRate-0.012) < 1e-12 && leg.ReadMismatch == 0
	add("G2 旧路径读失败率=1.2%",
		fmt.Sprintf("%d/%d = %.4f%%（内容错误 %d）", leg.ReadFailed, leg.ReadTotal, ratePct, leg.ReadMismatch),
		"120/10000 = 1.2000%", ratePass)

	// 3. 旧路径多轮偏差可复现、不漂移。
	legacyHashStable := len(leg.RoundHashes) == leg.Rounds
	for _, h := range leg.RoundHashes[1:] {
		if h != leg.RoundHashes[0] {
			legacyHashStable = false
		}
	}
	add("G3 旧路径重启偏差可复现（多轮哈希一致）",
		fmt.Sprintf("%d/%d 轮哈希一致：%s…", countEqual(leg.RoundHashes), leg.Rounds, truncateHash(leg.RoundHashes[0])),
		fmt.Sprintf("%d 轮全部相同", leg.Rounds), legacyHashStable)

	// 4. 半条记录恢复到上一个一致状态。
	tornPass := fx.TornRecovered && fx.TornReason == "short-payload" &&
		fx.Replayed == incPrefixRecords() && fx.PrefixStateFiles == KeepCount+GhostCount &&
		fx.TornBytes > 0
	add("G4 尾部半记录截断并恢复到上一一致状态",
		fmt.Sprintf("原因=%s；丢弃尾部 %d B；重放 %d 条；前缀状态 %d 文件；截断点=%d",
			fx.TornReason, fx.TornBytes, fx.Replayed, fx.PrefixStateFiles, fx.TruncatedTo),
		"short-payload；重放 32 条；前缀 32 文件；半帧被截断", tornPass)

	// 5. 对账补登 2、剔除 6。
	reconcilePass := equalStrings(fx.Adopted, []string{"live-00", "live-01"}) &&
		equalStrings(fx.Evicted, ghostNames()) && fx.HealingEdits == 8 &&
		fx.JournalRecordsAfter == 40
	add("G5 磁盘对账：补登 2 个在用、剔除 6 个幽灵",
		fmt.Sprintf("补登=%v；剔除=%v；补偿编辑=%d；日志总记录=%d",
			fx.Adopted, fx.Evicted, fx.HealingEdits, fx.JournalRecordsAfter),
		"Adopted=[live-00 live-01]；Evicted=[del-00..05]；8 条补偿；40 条记录", reconcilePass)

	// 6. 修复后清单与磁盘内容集合完全一致（名字 + 字节数）。
	add("G6 重启后文件列表与磁盘内容一致",
		fmt.Sprintf("ListExact=%v；清单=%d 文件；磁盘=%d 文件", fx.ListExact, fx.Usage.ManifestFiles, fx.Usage.DiskFiles),
		"名字与大小逐文件一致（28/28）", fx.ListExact && fx.Usage.ManifestFiles == 28 && fx.Usage.DiskFiles == 28)

	// 7. 修复后读失败率为 0，且无内容错误。
	add("G7 修复后读失败率为 0",
		fmt.Sprintf("负载 %d 次：失败=%d，内容不一致=%d；全量校验 %d/%d；幽灵探针正确 NotFound=%d/6",
			fx.ReadTotal, fx.ReadFailed, fx.ReadMismatch, fx.FullChecked, len(canonicalNames(rep)), fx.GhostProbeNotFound),
		"失败=0；内容错误=0；28 文件全量一致；6 幽灵明确 NotFound",
		fx.ReadFailed == 0 && fx.ReadMismatch == 0 && fx.FullMismatch == 0 &&
			fx.FullChecked == 28 && fx.GhostProbeNotFound == GhostCount)

	// 8. 磁盘占用偏差不超过 1 个文件。
	usagePass := fx.Usage.DriftBytes == 0 && fx.Usage.DriftFileEquiv <= 1.0
	add("G8 磁盘占用偏差 ≤ 1 个文件",
		fmt.Sprintf("清单字节=%d；磁盘字节=%d；偏差=%d B（%.4f 个最大文件当量）",
			fx.Usage.ManifestBytes, fx.Usage.DiskBytes, fx.Usage.DriftBytes, fx.Usage.DriftFileEquiv),
		"|Δ| ≤ 1 × maxFileBytes（本次精确为 0）", usagePass)

	// 9. 启动耗时 ≤ 4 秒（所有打开轮次的最大值）。
	budgetMS := float64(StartupBudget.Milliseconds())
	startupPass := fx.MaxStartupMS <= budgetMS
	add("G9 启动耗时 ≤ 4 秒",
		fmt.Sprintf("各次打开最大 %.3f ms（阶段A %.3f ms / 修复打开 %.3f ms / %d 轮重启）",
			fx.MaxStartupMS, fx.FirstRecoveryMS, fx.HealedStartupMS, len(rep.Rounds)),
		fmt.Sprintf("max ≤ %.0f ms", budgetMS), startupPass)

	// 10. 多轮重启哈希恒定且不再产生分歧。
	driftPass := len(rep.Rounds) == rep.Config.Rounds
	tornRounds, healingRounds := 0, 0
	for _, rm := range rep.Rounds {
		if rm.TornTail {
			tornRounds++
		}
		if rm.HealingEdits != 0 || rm.Adopted != 0 || rm.Evicted != 0 {
			healingRounds++
		}
		if rm.Hash != fx.CanonicalHash || rm.HealingEdits != 0 || rm.Adopted != 0 || rm.Evicted != 0 || rm.TornTail {
			driftPass = false
		}
	}
	add("G10 多次重启列表不漂移（哈希恒定、无新补偿）",
		fmt.Sprintf("%d 轮哈希均为 %s…；仍见半记录的轮数=%d；产生补偿编辑的轮数=%d",
			len(rep.Rounds), truncateHash(fx.CanonicalHash), tornRounds, healingRounds),
		fmt.Sprintf("%d 轮与首轮哈希完全相同，半记录/补偿均为 0", rep.Config.Rounds), driftPass,
		"前缀恢复哈希 "+truncateHash(prefixHash))

	return gates
}

// Summary 返回给终端 / 验收日志看的纯文本结论。
func Summary(rep *Report) string {
	var b strings.Builder
	b.WriteString("\n================ manifest 重启一致性验收 ================\n")
	fmt.Fprintf(&b, "场景 UID: %s\n", rep.UID)
	fmt.Fprintf(&b, "环境: %s/%s %s, %d CPU, 总耗时 %.1f ms\n", rep.OS, rep.Arch, rep.GoVersion, rep.CPUs, rep.ElapsedMS)
	if rep.Root != "" {
		fmt.Fprintf(&b, "现场目录: %s\n", rep.Root)
	}
	l := rep.Legacy
	fmt.Fprintf(&b, "\n[旧路径对照] 清单 %d vs 磁盘 %d；多出幽灵 %d %v；缺失在用 %d %v\n",
		l.ListFiles, l.DiskFiles, len(l.ExtraGhosts), l.ExtraGhosts, len(l.MissingLive), l.MissingLive)
	fmt.Fprintf(&b, "[旧路径对照] 读负载 %d 次：失败 %d（%.2f%%），内容错误 %d；%d 轮哈希一致=%v\n",
		l.ReadTotal, l.ReadFailed, l.FailureRate*100, l.ReadMismatch, l.Rounds, legacyHashesStable(l))
	f := rep.Fixed
	fmt.Fprintf(&b, "\n[热修后] 半记录=%s(%s, 丢 %dB)；重放 %d 条到 %d 文件的一致状态\n",
		yesNo(f.TornRecovered), f.TornReason, f.TornBytes, f.Replayed, f.PrefixStateFiles)
	fmt.Fprintf(&b, "[热修后] 补登 %v；剔除 %v；补偿 %d 条；日志总记录 %d\n",
		f.Adopted, f.Evicted, f.HealingEdits, f.JournalRecordsAfter)
	fmt.Fprintf(&b, "[热修后] 清单==磁盘=%v；读 %d 次失败=%d 内容错=%d；全量校验 %d/%d；幽灵探针 NotFound=%d/6\n",
		f.ListExact, f.ReadTotal, f.ReadFailed, f.ReadMismatch, f.FullChecked, 28, f.GhostProbeNotFound)
	fmt.Fprintf(&b, "[热修后] 占用偏差 %d B（%.4f 文件当量）；最大启动 %.3f ms（预算 4000 ms）；%d 轮重启哈希恒定\n",
		f.Usage.DriftBytes, f.Usage.DriftFileEquiv, f.MaxStartupMS, len(rep.Rounds))
	b.WriteString("\n[门槛判定]\n")
	for _, g := range rep.Gates {
		mark := "PASS"
		if !g.Pass {
			mark = "FAIL"
		}
		fmt.Fprintf(&b, "  [%s] %s\n         实测: %s\n         要求: %s\n", mark, g.Name, g.Actual, g.Threshold)
	}
	if rep.Pass {
		b.WriteString("\n总结论：全部硬门槛通过 ✅\n")
	} else {
		b.WriteString("\n总结论：存在未通过门槛 ❌\n")
	}
	b.WriteString("=======================================================\n")
	return b.String()
}

// ---- 小工具 ----

func bytesEqual(a, b []byte) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func maxFloat(a, b float64) float64 {
	if a > b {
		return a
	}
	return b
}

func absFloat(x float64) float64 {
	if x < 0 {
		return -x
	}
	return x
}

func equalStrings(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	aa := append([]string(nil), a...)
	bb := append([]string(nil), b...)
	sort.Strings(aa)
	sort.Strings(bb)
	for i := range aa {
		if aa[i] != bb[i] {
			return false
		}
	}
	return true
}

func countEqual(hashes []string) int {
	if len(hashes) == 0 {
		return 0
	}
	n := 1
	for _, h := range hashes[1:] {
		if h == hashes[0] {
			n++
		}
	}
	return n
}

func truncateHash(h string) string {
	if len(h) <= 12 {
		return h
	}
	return h[:12]
}

func legacyHashesStable(l *LegacyReport) bool {
	if len(l.RoundHashes) == 0 {
		return false
	}
	for _, h := range l.RoundHashes[1:] {
		if h != l.RoundHashes[0] {
			return false
		}
	}
	return true
}

func yesNo(b bool) string {
	if b {
		return "是"
	}
	return "否"
}

func ghostNames() []string {
	out := make([]string, GhostCount)
	for i := 0; i < GhostCount; i++ {
		out[i] = fmt.Sprintf("del-%02d", i)
	}
	return out
}

func canonicalNames(rep *Report) []string {
	out := make([]string, 0, rep.Seed.DiskFiles)
	// 真值名字由种子常量确定，顺序排序后返回。
	for i := 0; i < KeepCount; i++ {
		out = append(out, fmt.Sprintf("keep-%02d", i))
	}
	for i := 0; i < LiveCount; i++ {
		out = append(out, fmt.Sprintf("live-%02d", i))
	}
	sort.Strings(out)
	return out
}

func incPrefixRecords() int { return KeepCount + GhostCount }
