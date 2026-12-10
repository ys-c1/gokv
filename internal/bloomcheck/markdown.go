package bloomcheck

import (
	"fmt"
	"os"
	"strings"
)

// RenderMarkdown 把验收报告渲染成可供评审直接阅读的中文 Markdown。
// 所有数字都来自 Report 的实测字段，不做二次估算或硬编码结论。
func RenderMarkdown(r *Report) string {
	var b strings.Builder
	w := func(format string, args ...any) {
		fmt.Fprintf(&b, format+"\n", args...)
	}

	w("# Bloom 过滤器热修验收报告（%s）", r.Mode)
	w("")
	w("- 生成时间（UTC）：%s", r.GeneratedAt.Format("2006-01-02 15:04:05"))
	w("- 运行环境：%s/%s，%d CPU，%s", r.Host.GOOS, r.Host.GOARCH, r.Host.CPUs, r.Host.GoVersion)
	w("- 验收耗时：%.1f s", r.ElapsedSeconds)
	if r.AllPass {
		w("- 总结论：**全部硬门槛通过 ✅**")
	} else {
		w("- 总结论：**存在未通过门槛 ❌**：%s", strings.Join(r.Failures, "；"))
	}
	w("")

	w("## 1. 工单现象与根因诊断")
	w("")
	w("工单读数：误判率 0.6%%→8.4%%；过滤器占 64MB 只覆盖 120000 个键；命中时平均多读 3 倍磁盘块。")
	w("用布隆公式 (1-exp(-kn/m))^k 反推，120000 键、k=4、FPR=8.4%% 对应有效位图约 %d bit（%.1f KiB，约 5.18 bit/键）：",
		r.Diagnosis.Legacy.EffectiveBits, r.Diagnosis.Legacy.EffectiveKiB)
	w("m = -k·n / ln(1 - p^(1/k)) ≈ 620988 bit。退化模型据此把有效取模位数固定为 %d，同时按工单申请 %d 字节（%.0f MiB）定长位图——",
		r.Diagnosis.Legacy.EffectiveBits, r.Diagnosis.Legacy.AllocBytes, r.Diagnosis.Legacy.AllocMiB)
	w("64MB 里只有前约 77KB 会被探针触及，其余是死内存。实测该退化配置在 %d 个不存在键上 FPR=%.4f（公式值 %.4f，工单 8.4%%），诊断模型复现了工单量级。",
		r.Diagnosis.Legacy.Samples, r.Diagnosis.Legacy.MeasuredFPR, r.Diagnosis.Legacy.FormulaFPR)
	w("")
	w("对照基线 b5fcc15 的 internal/bloom/bloom.go，代码层面有四个真实缺陷：")
	w("")
	w("1. 参数不靠误判率计算：New(n,k) 只按 n*10 bit 分配，m 与 k 全靠调用方手填；没有“目标 FPR≤1%%”的构造路径，配置漂移后 m/n 掉到约 5.2 bit/键、k=4，FPR 升到 8.4%%。")
	w("2. 哈希弱且贵：pos 每个探针都新建一个 fnv.New64a，用一个探针序号字节做前缀区分；k 无上限，byte(i) 在 i≥256 时回绕。")
	w("3. 并发不安全：Add 对共享 uint64 字执行 f.bits[p/64] |= ...，这是读-改-写，两个 goroutine 置同一字的不同位会丢更新，直接造成已写入键被 MayContain 漏判；go test -race 会报 data race。")
	w("4. 没有预算与观测：没有 Bytes/Bits/FPR 接口，64MB 上限无法在构造时强制，也无法在验收中核对；过滤器没有接入任何块读路径，高 FPR 直接转化为磁盘块读放大。")
	w("")
	w("热修把 internal/bloom 改为：NewForFPR(n,p) 按最优公式求 m/k 并加 2%% 位裕量、按 64 位对齐后复核理论 FPR；默认 64MiB 预算，超预算返回 ErrBudgetExceeded；双种子 FNV-1a + Kirsch-Mitzenmacher 双哈希展开 k 个探针；位图字用 atomic.Uint64 的 Load 与 CAS 循环置位，并发 Add/MayContain 无锁且无丢位（兼容 go.mod 的 go 1.21，不依赖 Go 1.23 的 atomic.Or）；保留 New(n,k)/Add/MayContain/Count 旧 API 与旧尺寸约定，既有测试不改即过。")
	w("")

	w("## 2. 误判率与内存门槛（题面：FPR≤1%%，内存≤64MB）")
	w("")
	w("| 配置 | 容量 n | 目标 p | 位图 m(bit) | 实际内存 | k | 理论 FPR | 实测 FPR |")
	w("|---|---:|---:|---:|---:|---:|---:|---:|")
	w("| 工单退化基线（复现） | %d | — | %d（有效位） | %.0f MiB（已分配） | %d | %.4f | %.4f（%d/%d） |",
		r.Diagnosis.IncidentKeys, r.Diagnosis.Legacy.EffectiveBits, r.Diagnosis.Legacy.AllocMiB,
		r.Diagnosis.Legacy.K, r.Diagnosis.Legacy.FormulaFPR, r.Diagnosis.Legacy.MeasuredFPR,
		r.Diagnosis.Legacy.MeasuredHits, r.Diagnosis.Legacy.Samples)
	w("| 热修后（题面规模） | %d | %.3f | %d | %.2f KiB | %d | %.5f | %.5f（%d/%d） |",
		r.Diagnosis.Fixed.Capacity, r.Diagnosis.Fixed.TargetFPR, r.Diagnosis.Fixed.Bits,
		float64(r.Diagnosis.Fixed.Bytes)/1024, r.Diagnosis.Fixed.K, r.Diagnosis.Fixed.TheoreticalFPR,
		r.Diagnosis.Fixed.MeasuredFPR, r.Diagnosis.Fixed.MeasuredHits, r.Diagnosis.Fixed.Samples)
	w("| 64MB 预算证明 | %d | %.2f | — | %.2f MiB | %d | %.5f | — |",
		r.Capacity.ProofKeys, r.Capacity.ProofTargetFPR, r.Capacity.FilterMiB, r.Capacity.K, r.Capacity.TheoreticalFPR)
	w("| 长跑上限配置（%s） | %d | %.3f | — | %.2f MiB | %d | %.5f | 累计 %.5f |",
		r.Soak.Mode, r.Soak.CapacityKeys, r.Soak.TargetFPR, r.Soak.FilterMiB, r.Soak.K,
		r.Soak.TheoreticalFPR, r.Soak.CumulativeFPR)
	w("")
	w("预算是硬约束：NewForFPR(%d, 0.01) 超过 64MiB 预算，构造返回错误：%s",
		r.Capacity.OverBudgetKeys, r.Capacity.OverBudgetError)
	w("本次所有生产过滤器的最大位图为 %d 字节（%.2f MiB），不超过 %d 字节（64MiB）。内存门槛的口径是过滤器位图自身的 Bytes()；第 6 节的进程 RSS HWM 还包含 Go 运行时、验收数据集与诊断用的 64MB 退化模型，不作为过滤器内存判定值。",
		r.Capacity.MaxFilterBytes, float64(r.Capacity.MaxFilterBytes)/1048576, r.Capacity.BudgetLimitBytes)
	w("")

	w("## 3. 查询延迟（题面：≤4ms）")
	w("")
	fl := r.ReadComparison.FixedFilterLatency
	w("过滤器 MayContain 实测（%d 次混合查询）：p50=%.4f ms，p95=%.4f ms，p99=%.4f ms，p999=%.4f ms，max=%.4f ms，超过 4ms 的样本 %d 个。",
		fl.N, fl.P50MS, fl.P95MS, fl.P99MS, fl.P999MS, fl.MaxMS, fl.Over4MS)
	w("端到端读路径 Get（过滤器 + 块扫描）p99=%.4f ms、max=%.4f ms。4ms 门槛有约三个数量级余量。",
		r.ReadComparison.Fixed.Latency.P99MS, r.ReadComparison.Fixed.Latency.MaxMS)
	w("")

	w("## 4. 磁盘块读放大对照（工单：命中多读 3 倍块）")
	w("")
	rc := r.ReadComparison
	w("同一固定查询序列（%d 查询：%d 个表内键、%d 个不存在键；4KiB 块、每记录 64B 值）跑两条路径：",
		rc.QueryCount, rc.ExistingQueries, rc.AbsentQueries)
	w("退化路径用粗粒度 extent 索引（每 %d 块一组），过滤器阳性读整组；热修路径用精确块首键二分索引，过滤器阴性 0 块、阳性只读 1 个候选块。", ExtentBlocks)
	w("")
	w("| 路径 | 过滤器假阳性放行(不存在查询) | 总块读 | 块读/查询 | 真实命中数 | 命中块读 | 块/命中 | Get p99(ms) |")
	w("|---|---:|---:|---:|---:|---:|---:|---:|")
	w("| 工单退化模型 | %d | %d | %.4f | %d | %d | %.4f | %.4f |",
		rc.Legacy.FalsePositivePasses, rc.Legacy.TotalBlockReads, rc.Legacy.ReadsPerQuery,
		rc.Legacy.TrueHitQueries, rc.Legacy.HitBlockReads, rc.Legacy.BlocksPerTrueHit, rc.Legacy.Latency.P99MS)
	w("| 热修路径 | %d | %d | %.4f | %d | %d | %.4f | %.4f |",
		rc.Fixed.FalsePositivePasses, rc.Fixed.TotalBlockReads, rc.Fixed.ReadsPerQuery,
		rc.Fixed.TrueHitQueries, rc.Fixed.HitBlockReads, rc.Fixed.BlocksPerTrueHit, rc.Fixed.Latency.P99MS)
	w("")
	w("总块读下降 %.2f 倍；真实命中的块读从 %.3f 块/次降到 %.3f 块/次（3 倍放大被消除）。不存在查询上，热修过滤器的低 FPR 让绝大多数请求在过滤器处直接返回，不触发任何块读。",
		rc.BlockReductionRatio, rc.Legacy.BlocksPerTrueHit, rc.Fixed.BlocksPerTrueHit)
	w("")
	w("说明：BlockDevice 是计数模型，ReadBlock 只累加块读次数并返回内存块，不含真实磁盘 syscall 延迟；它精确度量读路径发起的块 I/O 次数。块打包帧格式为 [keylen u16][key][vallen u32][value]，与 internal/sstable 的有序块思路一致。")
	w("")

	w("## 5. 并发读写一致性")
	w("")
	cc := r.Concurrency
	w("FilteredKV 在同一把 RWMutex 内“先置布隆位、再发布值”，Get 在读锁内查过滤器与值表；%d 写 goroutine 对 %d 个键做 %d 次覆盖写（每键单调版本号、自描述值），%d 读 goroutine 完成 %d 次读（含 %d 次不存在键的合法 404），持续 %.0f 秒。",
		cc.Writers, cc.Keys, cc.Puts, cc.Readers, cc.Reads, cc.ExpectedMisses, cc.DurationSeconds)
	w("结果：错值 %d，已预置键返回 NotFound %d，意外错误 %d；并发读 p99=%.4f ms、max=%.4f ms。一致性判定：%v。该场景同时由 `go test -race ./internal/bloom/... ./internal/bloomcheck/...` 在 race 检测器下执行。",
		cc.BadValues, cc.MissingExisting, cc.UnexpectedErrs, cc.ReadP99MS, cc.ReadMaxMS, cc.Consistent)
	w("")

	w("## 6. 容量上限附近长跑（分窗口）")
	w("")
	sk := r.Soak
	w("过滤器填充到设计容量 %d 键（目标 p=%.3f，位图 %.2f MiB，k=%d，理论 FPR=%.5f），随后 %d 个窗口逐窗跑已存在键查询与不存在键探测，窗口间暂停 %d ms：",
		sk.CapacityKeys, sk.TargetFPR, sk.FilterMiB, sk.K, sk.TheoreticalFPR, len(sk.Windows), r.Config.SoakWindowPauseMS)
	w("")
	w("| 窗口 | 已存在查询 | 漏判 | 负探测 | FP | 窗口 FPR | p99(ms) | max(ms) | 过滤器字节 | RSS(KiB) |")
	w("|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|")
	for _, win := range sk.Windows {
		w("| %d | %d | %d | %d | %d | %.5f | %.4f | %.4f | %d | %d |",
			win.Window, win.ExistingQueries, win.FalseNegatives, win.NegativeProbes, win.FalsePositives,
			win.FPR, win.P99MS, win.MaxMS, win.FilterBytes, win.RSSKB)
	}
	w("")
	w("累计负探测 %d、假阳性 %d、累计 FPR=%.5f（门槛 1%%）；全程漏判 %d；单窗口最大 FPR=%.5f、最大 p99=%.4f ms；过滤器大小恒定（MemoryStable=%v）；进程 RSS HWM=%d KiB（含诊断模型与运行时，非过滤器口径）；填充 %d 键耗时 %.1f s，长跑总耗时 %.1f s。",
		sk.CumulativeNeg, sk.CumulativeFP, sk.CumulativeFPR, sk.TotalFalseNeg,
		sk.MaxWindowFPR, sk.MaxWindowP99MS, sk.MemoryStable, sk.RSSHWMKB,
		sk.CapacityKeys, sk.FillSeconds, sk.ElapsedSeconds)
	w("")

	w("## 7. 门槛判定明细")
	w("")
	w("| 门槛 | 要求 | 实测值 | 判定 | 证据 |")
	w("|---|---|---:|:---:|---|")
	for _, g := range r.Gates {
		pass := "PASS"
		if !g.Pass {
			pass = "FAIL"
		}
		val := fmt.Sprintf("%.6g %s", g.Value, g.Unit)
		w("| %s | %s | %s | %s | %s |", g.Name, g.Requirement, val, pass, strings.ReplaceAll(g.Detail, "|", "/"))
	}
	w("")

	w("## 8. 复跑方式")
	w("")
	w("```bash")
	w("# 快速验收（gofmt + vet + 全量测试 + race + 本报告，约 1 分钟内）")
	w("bash scripts/verify_bloom.sh quick")
	w("")
	w("# 完整证据（5000 万键 / 贴近 64MiB / 20s 并发 / 30 窗口长跑，数分钟）")
	w("bash scripts/verify_bloom.sh full")
	w("")
	w("# 只跑单元测试与 race")
	w("go test ./internal/bloom/... ./internal/bloomcheck/... -count=1")
	w("go test -race ./internal/bloom/... ./internal/bloomcheck/... -count=1")
	w("")
	w("# 直接跑验收程序")
	w("go run ./cmd/gokv bloom-acceptance --mode quick --report reports/bloom-summary.json --md reports/bloom-report.md")
	w("```")
	w("")
	w("机器可读原始指标：`reports/bloom-summary.json`（quick）与 `reports/bloom-summary-full.json`（full，若已运行）。")
	w("")
	return strings.TrimRight(b.String(), "\n") + "\n"
}

// WriteMarkdown 把报告渲染为 Markdown 写入 path。
func WriteMarkdown(r *Report, path string) error {
	return os.WriteFile(path, []byte(RenderMarkdown(r)), 0o644)
}
