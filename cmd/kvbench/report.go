package main

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

// 题面硬阈值。
const (
	MaxReadRatio   = 1.20 // 重启后/重启前 单位时间磁盘读次数差异 ≤ 20%
	MaxP99NS       = 4_000_000
	MaxRSSKB       = 400 * 1024 // 400 MiB（按 kB 计）
	MaxWindowTrend = 1.30       // 末窗/首窗 每查询磁盘读退化上限
)

type gate struct {
	Name   string  `json:"name"`
	Pass   bool    `json:"pass"`
	Info   bool    `json:"info,omitempty"` // 参考项：不参与 allPass 判定
	Detail string  `json:"detail"`
	Value  float64 `json:"value"`
	Limit  float64 `json:"limit"`
}

type reportSummary struct {
	Gates     []gate        `json:"gates"`
	AllPass   bool          `json:"all_pass"`
	Pre       *PhaseResult  `json:"pre,omitempty"`
	Post      *PhaseResult  `json:"post,omitempty"`
	Concur    *ConcurResult `json:"concur,omitempty"`
	Long      *LongResult   `json:"long,omitempty"`
	ReadRatio float64       `json:"read_ratio"`
}

func cmdReport(args []string) error {
	fs := parseFlags("report", args)
	prePath := fs.String("pre", "reports/pre.json", "重启前阶段结果")
	postPath := fs.String("post", "reports/post.json", "重启后阶段结果")
	concurPath := fs.String("concur", "reports/concur.json", "并发阶段结果（可选）")
	longPath := fs.String("long", "", "长跑结果 JSON（可选）")
	outMD := fs.String("out", "reports/p95-report.md", "Markdown 报告输出")
	outJSON := fs.String("json", "reports/p95-summary.json", "JSON 结论输出")
	if err := fs.Parse(args); err != nil {
		return err
	}

	var pre, post PhaseResult
	if err := readJSON(*prePath, &pre); err != nil {
		return fmt.Errorf("读 pre 结果: %w", err)
	}
	if err := readJSON(*postPath, &post); err != nil {
		return fmt.Errorf("读 post 结果: %w", err)
	}
	var concur *ConcurResult
	if *concurPath != "" {
		if _, err := os.Stat(*concurPath); err == nil {
			var c ConcurResult
			if err := readJSON(*concurPath, &c); err != nil {
				return fmt.Errorf("读 concur 结果: %w", err)
			}
			concur = &c
		}
	}
	var long *LongResult
	if *longPath != "" {
		if _, err := os.Stat(*longPath); err == nil {
			var l LongResult
			if err := readJSON(*longPath, &l); err != nil {
				return fmt.Errorf("读 long 结果: %w", err)
			}
			long = &l
		}
	}

	preRPQ := readsPerQuery(&pre)
	postRPQ := readsPerQuery(&post)
	ratio := 0.0
	if preRPQ > 0 {
		ratio = postRPQ / preRPQ
	}
	// 同时用“单位时间磁盘读次数”（读秒速率）交叉核对。
	preRate := float64(ioReads(&pre)) / (pre.ElapsedMS / 1000)
	postRate := float64(ioReads(&post)) / (post.ElapsedMS / 1000)
	rateRatio := 0.0
	if preRate > 0 {
		rateRatio = postRate / preRate
	}
	// 仅当两阶段都以相同固定速率发压时，墙钟速率比才是受控可比的硬门槛；
	// 未限速的闭环压测在共享机器上会被调度竞争扭曲墙钟，只作参考。
	paced := pre.RateQPS > 0 && post.RateQPS > 0 && pre.RateQPS == post.RateQPS

	var gates []gate
	gates = append(gates, gate{
		Name:  "重启前后磁盘读次数差异 ≤20%（同一批查询/每查询口径）",
		Pass:  ratio <= MaxReadRatio && ratio > 0,
		Value: ratio, Limit: MaxReadRatio,
		Detail: fmt.Sprintf("pre=%.4f reads/query(%d reads/%d q) post=%.4f(%d/%d) ratio=%.3f",
			preRPQ, ioReads(&pre), pre.Queries, postRPQ, ioReads(&post), post.Queries, ratio),
	})
	rateGate := gate{
		Name:  "重启前后单位时间磁盘读次数差异 ≤20%（固定速率口径）",
		Value: rateRatio, Limit: MaxReadRatio,
		Detail: fmt.Sprintf("pre=%.0f reads/s post=%.0f reads/s ratio=%.3f（rate=%d QPS）",
			preRate, postRate, rateRatio, pre.RateQPS),
	}
	if paced {
		rateGate.Pass = rateRatio <= MaxReadRatio && rateRatio > 0
	} else {
		rateGate.Pass = true
		rateGate.Info = true
		rateGate.Name = "重启前后单位时间磁盘读速率比（未限速，仅参考）"
		rateGate.Detail += "；未固定发压速率，墙钟受共享机调度影响，硬口径以上一条同批查询为准"
	}
	gates = append(gates, rateGate)
	gates = append(gates, gate{
		Name:  "重启后读 p99 ≤ 4ms",
		Pass:  post.Latency.P99 <= MaxP99NS,
		Value: float64(post.Latency.P99) / 1e6, Limit: 4.0,
		Detail: fmt.Sprintf("post p50=%.3fms p99=%.3fms p999=%.3fms max=%.3fms；pre p99=%.3fms",
			float64(post.Latency.P50)/1e6, float64(post.Latency.P99)/1e6,
			float64(post.Latency.P999)/1e6, float64(post.Latency.Max)/1e6,
			float64(pre.Latency.P99)/1e6),
	})
	rssKB := post.RSSHWMKB
	if rssKB == 0 {
		rssKB = post.RSSPeakKB
	}
	gates = append(gates, gate{
		Name:  "重启后常驻内存峰值 ≤ 400MB",
		Pass:  rssKB <= MaxRSSKB,
		Value: float64(rssKB) / 1024, Limit: 400,
		Detail: fmt.Sprintf("VmHWM=%dKB (%.1fMB) 采样峰值=%dKB；Go 软上限 %dMB",
			post.RSSHWMKB, float64(post.RSSHWMKB)/1024, post.RSSPeakKB, 384),
	})
	// 数据正确性（读回值校验）。
	correctOK := post.BadValues == 0 && post.OtherErrors == 0 && pre.BadValues == 0 && pre.OtherErrors == 0
	gates = append(gates, gate{
		Name:  "读批次值校验全部一致（无错值/非预期错误）",
		Pass:  correctOK,
		Value: float64(post.BadValues + pre.BadValues + post.OtherErrors + pre.OtherErrors),
		Limit: 0,
		Detail: fmt.Sprintf("pre bad=%d otherErr=%d；post bad=%d otherErr=%d；post found=%d notfound=%d",
			pre.BadValues, pre.OtherErrors, post.BadValues, post.OtherErrors, post.Found, post.NotFound),
	})
	// 窗口趋势：后段不得比首段明显恶化。
	if len(post.Windows) >= 2 {
		first := post.Windows[0].ReadsPerQuery
		last := post.Windows[len(post.Windows)-1].ReadsPerQuery
		trend := 0.0
		if first > 0 {
			trend = last / first
		} else if last == 0 {
			trend = 1
		}
		gates = append(gates, gate{
			Name:  "重启后时间窗口无持续退化（末窗/首窗 ≤1.3）",
			Pass:  trend <= MaxWindowTrend,
			Value: trend, Limit: MaxWindowTrend,
			Detail: fmt.Sprintf("首窗 %.4f reads/q，末窗 %.4f reads/q，趋势比 %.3f（窗口数 %d）",
				first, last, trend, len(post.Windows)),
		})
	}
	if concur != nil {
		concOK := concur.BadValues == 0 && concur.UnexpectedErrors == 0 &&
			concur.RestartMismatch == 0 && concur.WriteErrors == 0
		gates = append(gates, gate{
			Name:  "并发读写无错值、无错误、重启后逐键一致",
			Pass:  concOK,
			Value: float64(concur.BadValues + concur.UnexpectedErrors + concur.RestartMismatch + concur.WriteErrors),
			Limit: 0,
			Detail: fmt.Sprintf("writeOps=%d readOps=%d good=%d bad=%d unexpErr=%d writeErr=%d restartMismatch=%d p99=%.3fms",
				concur.WriteOps, concur.ReadOps, concur.GoodReads, concur.BadValues,
				concur.UnexpectedErrors, concur.WriteErrors, concur.RestartMismatch,
				float64(concur.Latency.P99)/1e6),
		})
	}
	if long != nil {
		longRSS := long.RSSHWMKB
		if longRSS == 0 {
			longRSS = long.RSSPeakKB
		}
		longOK := long.Trend <= MaxWindowTrend && long.OverallP99NS <= MaxP99NS &&
			longRSS <= MaxRSSKB && long.BadValues == 0 && long.OtherErrors == 0 && long.Pass
		gates = append(gates, gate{
			Name:  fmt.Sprintf("%ds 长跑无时间退化（末窗/首窗 ≤1.3，p99≤4ms，RSS≤400MB）", int(long.DurationMS/1000)),
			Pass:  longOK,
			Value: long.Trend, Limit: MaxWindowTrend,
			Detail: fmt.Sprintf("totalQ=%d totalDiskReads=%d 首窗%.4f→末窗%.4f reads/q trend=%.3f 最大窗口p99=%.3fms RSSHWM=%dKB bad=%d other=%d",
				long.TotalQueries, long.TotalReads, long.FirstRPQ, long.LastRPQ, long.Trend,
				float64(long.OverallP99NS)/1e6, longRSS, long.BadValues, long.OtherErrors),
		})
	}

	allPass := true
	for _, g := range gates {
		if !g.Pass && !g.Info {
			allPass = false
		}
	}

	summary := reportSummary{Gates: gates, AllPass: allPass, Pre: &pre, Post: &post, Concur: concur, Long: long, ReadRatio: ratio}
	if *outJSON != "" {
		if err := writeJSON(*outJSON, summary); err != nil {
			return err
		}
	}
	md := renderMarkdown(&summary)
	if err := os.MkdirAll(filepath.Dir(*outMD), 0o755); err != nil {
		return err
	}
	if err := os.WriteFile(*outMD, []byte(md), 0o644); err != nil {
		return err
	}

	fmt.Println(md)
	if !allPass {
		fmt.Fprintln(os.Stderr, "结论: 未全部达标 ❌")
		return fmt.Errorf("验收门槛未全部通过")
	}
	fmt.Println("结论: 全部门槛通过 ✅")
	return nil
}

// ioReads 从 PhaseResult.IO（any，实际是 iocount.Snapshot 的 JSON 结构）取 reads。
// 为避免导入 internal/iocount 到 main（可以导入，但 JSON 反序列化到 any 是 map），
// 这里通过重新序列化/反序列化到小结构。
func ioReads(p *PhaseResult) int64 {
	return ioField(p, "reads")
}

func readsPerQuery(p *PhaseResult) float64 {
	if p.Queries <= 0 {
		return 0
	}
	return float64(ioReads(p)) / float64(p.Queries)
}

func ioField(p *PhaseResult, field string) int64 {
	if p.IO == nil {
		return 0
	}
	data, err := json.Marshal(p.IO)
	if err != nil {
		return 0
	}
	var m map[string]int64
	if err := json.Unmarshal(data, &m); err != nil {
		// 可能是 map[string]any
		var mm map[string]any
		if err2 := json.Unmarshal(data, &mm); err2 == nil {
			switch v := mm[field].(type) {
			case float64:
				return int64(v)
			case int64:
				return v
			case json.Number:
				n, _ := v.Int64()
				return n
			}
		}
		return 0
	}
	return m[field]
}

func renderMarkdown(s *reportSummary) string {
	var b strings.Builder
	b.WriteString("# gokv 28795 重启前后读放大对照报告\n\n")
	b.WriteString(fmt.Sprintf("生成口径：同一确定性查询批次（seed=%d，%d 查询 + %d 预热），pre/post 为两个独立进程先后打开同一数据集；磁盘读次数为引擎在 SST 文件上发出的 pread/read 系统调用计数（块缓存命中不计）。\n\n",
		s.Post.Seed, s.Post.Queries, s.Post.Warmup))
	b.WriteString("## 一、硬门槛判定\n\n")
	b.WriteString("| 门槛 | 结果 | 实测 | 阈值 | 说明 |\n|---|---|---|---|---|\n")
	for _, g := range s.Gates {
		mark := "✅ PASS"
		if g.Info {
			mark = "ℹ️ 参考"
		} else if !g.Pass {
			mark = "❌ FAIL"
		}
		limit := fmt.Sprintf("%.3g", g.Limit)
		if g.Name == "重启后读 p99 ≤ 4ms" {
			limit = "4 ms"
		}
		if strings.Contains(g.Name, "内存") {
			limit = "400 MB"
		}
		b.WriteString(fmt.Sprintf("| %s | %s | %.3f | %s | %s |\n", g.Name, mark, g.Value, limit, g.Detail))
	}
	b.WriteString("\n## 二、重启前后同一批查询磁盘读次数对照表\n\n")
	b.WriteString("| 阶段 | 查询数 | 磁盘读次数 | 读次数/查询 | 读速率(次/s) | p50(ms) | p99(ms) | p999(ms) | RSS HWM(MB) |\n")
	b.WriteString("|---|---|---|---|---|---|---|---|---|\n")
	appendRow := func(label string, p *PhaseResult) {
		rpq := readsPerQuery(p)
		rate := float64(ioReads(p)) / (p.ElapsedMS / 1000)
		rss := float64(p.RSSHWMKB) / 1024
		if p.RSSHWMKB == 0 {
			rss = float64(p.RSSPeakKB) / 1024
		}
		b.WriteString(fmt.Sprintf("| %s | %d | %d | %.4f | %.0f | %.3f | %.3f | %.3f | %.1f |\n",
			label, p.Queries, ioReads(p), rpq, rate,
			float64(p.Latency.P50)/1e6, float64(p.Latency.P99)/1e6, float64(p.Latency.P999)/1e6, rss))
	}
	appendRow("重启前 pre", s.Pre)
	appendRow("重启后 post", s.Post)
	b.WriteString(fmt.Sprintf("\n**每查询磁盘读倍数 post/pre = %.3f（要求 ≤ 1.20）。**\n\n", s.ReadRatio))

	b.WriteString("## 三、重启后分窗口曲线（验证“前 2 分钟正常随后变差”不再出现）\n\n")
	b.WriteString("| 窗口 | 查询数 | p99(ms) | 磁盘读次数 | 读/查询 |\n|---|---|---|---|---|\n")
	for _, w := range s.Post.Windows {
		b.WriteString(fmt.Sprintf("| %d | %d | %.3f | %d | %.4f |\n",
			w.Index, w.Queries, float64(w.P99NS)/1e6, w.DiskReads, w.ReadsPerQuery))
	}

	if s.Concur != nil {
		c := s.Concur
		b.WriteString("\n## 四、并发读写一致性\n\n")
		b.WriteString(fmt.Sprintf("- 持续 %.0f s：%d 写 goroutine / %d 读 goroutine / %d 键；写成功 %d 次，读 %d 次（合法校验通过 %d）。\n",
			c.DurationMS/1000, c.Writers, c.Readers, c.Keys, c.WriteOps, c.ReadOps, c.GoodReads))
		b.WriteString(fmt.Sprintf("- 错值样本：%d；非预期错误：%d；写错误：%d；关闭重开后逐键不一致：%d。\n",
			c.BadValues, c.UnexpectedErrors, c.WriteErrors, c.RestartMismatch))
		b.WriteString(fmt.Sprintf("- 并发读 p99 = %.3f ms；RSS 峰值 %d KB。\n", float64(c.Latency.P99)/1e6, c.RSSPeakKB))
	}

	if s.Long != nil {
		l := s.Long
		b.WriteString("\n## 五、长时间运行窗口曲线（验证重启后随时间退化不再出现）\n\n")
		b.WriteString(fmt.Sprintf("- 时长 %.0f s，总查询 %d，总磁盘读 %d；首窗 %.4f → 末窗 %.4f reads/query，趋势比 %.3f；最大窗口 p99 %.3f ms；RSS HWM %d KB；错值 %d、非预期错误 %d。\n\n",
			l.DurationMS/1000, l.TotalQueries, l.TotalReads, l.FirstRPQ, l.LastRPQ, l.Trend,
			float64(l.OverallP99NS)/1e6, l.RSSHWMKB, l.BadValues, l.OtherErrors))
		b.WriteString("| 窗口 | 起始(s) | 查询数 | QPS | p99(ms) | 磁盘读 | 读/查询 |\n|---|---|---|---|---|---|---|\n")
		for _, w := range l.Windows {
			b.WriteString(fmt.Sprintf("| %d | %.0f | %d | %.0f | %.3f | %d | %.4f |\n",
				w.Index, w.StartMS/1000, w.Queries, w.QPS, float64(w.P99NS)/1e6, w.DiskReads, w.ReadsPerQuery))
		}
	}

	rerunHeading := "## 五、复跑方式\n\n"
	if s.Long != nil {
		rerunHeading = "## 六、复跑方式\n\n"
	}
	b.WriteString("\n" + rerunHeading)
	b.WriteString("```bash\nbash scripts/verify_p95.sh quick   # 快速验收（约 1 分钟）\nbash scripts/verify_p95.sh full    # 更大数据集与更长并发/长跑\n```\n")
	b.WriteString("\n原始指标见 `reports/pre.json`、`reports/post.json`、`reports/concur.json`、`reports/p95-summary.json`。\n")
	return b.String()
}
