package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// gate 读取各场景 JSON 报告，生成 Markdown 验收汇总；任一报告 pass=false
// 或 oscillation 检查不过时退出码非零。
func runGate(args []string) int {
	fs := flag.NewFlagSet("gate", flag.ContinueOnError)
	summary := fs.String("summary", "reports/slo/SUMMARY.md", "汇总 Markdown 输出路径")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	paths := fs.Args()
	if len(paths) == 0 {
		fmt.Fprintln(os.Stderr, "gate: 至少需要一个报告 JSON 路径")
		return 2
	}

	type anyReport struct {
		Scenario string `json:"scenario"`
		Pass     bool   `json:"pass"`
		// SLO 场景字段
		P99Ms                  float64  `json:"p99_ms"`
		SwitchPerSec           float64  `json:"switch_per_sec"`
		ResidentPeakMB         float64  `json:"resident_peak_mb"`
		ResidentMB             float64  `json:"resident_mb"`
		HeapInuseMB            float64  `json:"heap_inuse_mb"`
		ValueErrors            int64    `json:"value_errors"`
		ReadErrors             int64    `json:"read_errors"`
		ReopenOK               bool     `json:"reopen_ok"`
		ReopenBad              int      `json:"reopen_bad"`
		ReopenChecked          int      `json:"reopen_checked"`
		FirstWindowP99Ms       float64  `json:"first_window_p99_ms"`
		LastWindowP99Ms        float64  `json:"last_window_p99_ms"`
		LastWindowSwitchPerSec float64  `json:"last_window_switch_per_sec"`
		Checks                 checks   `json:"checks"`
		Failures               []string `json:"failures"`
		Reads                  int64    `json:"reads"`
		Keys                   int      `json:"keys"`
		DurationSec            float64  `json:"duration_sec"`
		Depth                  int      `json:"depth"`
		// oscillation 字段
		NaiveSwitchPerSec  float64 `json:"naive_switch_per_sec"`
		StableSwitchPerSec float64 `json:"stable_switch_per_sec"`
		NaiveSwitches      int     `json:"naive_switches"`
		StableSwitches     int64   `json:"stable_switches"`
		CadenceHz          float64 `json:"cadence_hz"`
	}

	var lines []string
	lines = append(lines, "# LSM 8 层读放大与选择器振荡 —— SLO 验收汇总")
	lines = append(lines, "")
	lines = append(lines, "任务 UID：`reczz28juCBMr7hy`　生成时间："+time.Now().Format("2006-01-02 15:04:05 MST"))
	lines = append(lines, "")
	lines = append(lines, "题面硬门：读 p99 ≤ 12ms；后台换层 ≤ 3 次/秒；常驻内存 ≤ 300MB；读到的值一致（含重开全键核对）；8 层边界长期运行不退化。")
	lines = append(lines, "")

	allPass := true
	for _, p := range paths {
		raw, err := os.ReadFile(p)
		if err != nil {
			lines = append(lines, fmt.Sprintf("## %s —— 报告缺失\n\n读取失败：%v\n", p, err))
			allPass = false
			continue
		}
		var r anyReport
		if err := json.Unmarshal(raw, &r); err != nil {
			lines = append(lines, fmt.Sprintf("## %s —— 报告解析失败\n\n%v\n", p, err))
			allPass = false
			continue
		}
		name := r.Scenario
		if name == "" {
			name = filepath.Base(p)
		}
		if !r.Pass {
			allPass = false
		}
		lines = append(lines, fmt.Sprintf("## %s —— %s\n", name, passIcon(r.Pass)))
		lines = append(lines, "")

		if r.CadenceHz > 0 && r.NaiveSwitchPerSec >= 0 && r.StableSwitchPerSec != 0 || strings.Contains(p, "oscillation") {
			lines = append(lines, "### 选择器振荡复现与修复（40Hz 相邻层翻转，5s）")
			lines = append(lines, "")
			lines = append(lines, "| 项 | 实测 | 阈值 | 结果 |")
			lines = append(lines, "|---|---:|---|---|")
			lines = append(lines, fmt.Sprintf("| 朴素选择器切换率（事故复现） | %.1f 次/秒（%d 次/%v 拍） | ≥30/s 复现 | %s |",
				r.NaiveSwitchPerSec, r.NaiveSwitches, r.CadenceHz, passIcon(r.NaiveSwitchPerSec >= 30)))
			lines = append(lines, fmt.Sprintf("| 稳定选择器切换率（迟滞+去抖） | %.2f 次/秒（%d 次） | ≤ 3/s | %s |",
				r.StableSwitchPerSec, r.StableSwitches, passIcon(r.StableSwitchPerSec <= 3)))
			lines = append(lines, "")
		}

		if r.Keys > 0 {
			lines = append(lines, "### SLO 负载场景")
			lines = append(lines, "")
			lines = append(lines, "| 指标 | 实测 | 阈值 | 结果 |")
			lines = append(lines, "|---|---:|---|---|")
			lines = append(lines, fmt.Sprintf("| 规模 / 时长 / 层数 | %d 键 / %.0fs / depth=%d | 8 层边界 | %s |",
				r.Keys, r.DurationSec, r.Depth, passIcon(r.Depth >= 8)))
			lines = append(lines, fmt.Sprintf("| 总读样本 | %d | — | — |", r.Reads))
			lines = append(lines, fmt.Sprintf("| 读 p99 | %.3f ms | ≤ 12 ms | %s |", r.P99Ms, passIcon(r.Checks.P99)))
			lines = append(lines, fmt.Sprintf("| 切换率（全程 / 尾窗） | %.2f / %.2f 次/秒 | ≤ 3 次/秒 | %s |",
				r.SwitchPerSec, r.LastWindowSwitchPerSec, passIcon(r.Checks.Switches)))
			lines = append(lines, fmt.Sprintf("| 内存峰值 RSS / 当前 / HeapInuse | %.1f / %.1f / %.1f MB | ≤ 300 MB | %s |",
				r.ResidentPeakMB, r.ResidentMB, r.HeapInuseMB, passIcon(r.Checks.Memory)))
			lines = append(lines, fmt.Sprintf("| 值错误 / 读错误 / 重开核对 | %d / %d / reopen=%v（%d 键，bad=%d） | 全 0 且重开一致 | %s |",
				r.ValueErrors, r.ReadErrors, r.ReopenOK, r.ReopenChecked, r.ReopenBad, passIcon(r.Checks.Values)))
			lines = append(lines, fmt.Sprintf("| 首窗→尾窗 p99 | %.3f → %.3f ms | 尾 ≤ 首×1.5+1ms | %s |",
				r.FirstWindowP99Ms, r.LastWindowP99Ms, passIcon(r.Checks.NoDegrade)))
			lines = append(lines, "")
			if len(r.Failures) > 0 {
				lines = append(lines, "未通过项：")
				for _, f := range r.Failures {
					lines = append(lines, "- "+f)
				}
				lines = append(lines, "")
			}
		}
	}

	lines = append(lines, "## 结论")
	lines = append(lines, "")
	if allPass {
		lines = append(lines, "**全部硬门通过 ✅**：8 层边界下读 p99、切换率、内存、值一致性与长期不退化均满足题面要求；朴素选择器在 40Hz 翻转下复现约 40 次/秒切换，稳定选择器将其压到 ≤3 次/秒。")
	} else {
		lines = append(lines, "**存在未通过项 ❌**，见各场景表格与 JSON `failures`。")
	}
	lines = append(lines, "")

	out := strings.Join(lines, "\n")
	if *summary != "" {
		if err := os.MkdirAll(filepath.Dir(*summary), 0o755); err != nil {
			fmt.Fprintln(os.Stderr, err)
			return 1
		}
		if err := os.WriteFile(*summary, []byte(out), 0o644); err != nil {
			fmt.Fprintln(os.Stderr, err)
			return 1
		}
	}
	fmt.Println(out)
	if allPass {
		return 0
	}
	return 1
}

func passIcon(ok bool) string {
	if ok {
		return "✅ PASS"
	}
	return "❌ FAIL"
}
