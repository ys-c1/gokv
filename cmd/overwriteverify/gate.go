package main

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

// runGate 读取 naive/accept/long 三份 JSON 报告，打印总表并生成 SUMMARY.md。
// 任一份报告的硬门未过（或报告缺失/损坏）都返回非零。
//
// 参数手工解析：Go 的 flag 包遇到第一个位置参数就停止，而本命令需要
// “多个报告路径 + -summary”混排，因此自行扫描。
func runGate(args []string) int {
	summaryOut := "reports/overwrite/SUMMARY.md"
	var paths []string
	for i := 0; i < len(args); i++ {
		a := args[i]
		switch {
		case a == "-summary" || a == "--summary":
			if i+1 >= len(args) {
				fmt.Fprintln(os.Stderr, "gate: -summary 缺少路径")
				return 2
			}
			summaryOut = args[i+1]
			i++
		case strings.HasPrefix(a, "-summary="):
			summaryOut = strings.TrimPrefix(a, "-summary=")
		case strings.HasPrefix(a, "--summary="):
			summaryOut = strings.TrimPrefix(a, "--summary=")
		case strings.HasPrefix(a, "-") && a != "-":
			fmt.Fprintf(os.Stderr, "gate: 未知参数 %s\n", a)
			return 2
		default:
			paths = append(paths, a)
		}
	}
	if len(paths) == 0 {
		paths = []string{"reports/overwrite/naive.json", "reports/overwrite/accept.json", "reports/overwrite/long.json"}
	}

	type loaded struct {
		path string
		rep  *Report
		err  error
	}
	var reports []loaded
	allPass := true
	for _, p := range paths {
		b, err := os.ReadFile(p)
		if err != nil {
			reports = append(reports, loaded{path: p, err: err})
			allPass = false
			continue
		}
		var rep Report
		if err := json.Unmarshal(b, &rep); err != nil {
			reports = append(reports, loaded{path: p, err: err})
			allPass = false
			continue
		}
		reports = append(reports, loaded{path: p, rep: &rep})
		if !rep.Pass {
			allPass = false
		}
	}

	var sb strings.Builder
	sb.WriteString("# 200 万键反复覆盖 —— 内存/回收/读延迟/并发一致性验收汇总\n\n")
	sb.WriteString(fmt.Sprintf("任务 UID：`%s`　生成时间：%s\n\n", taskUID, nowStamp()))
	sb.WriteString("判定规则：每份报告的全部硬门（Hard=true）通过才算该场景通过；")
	sb.WriteString("所有阈值直接取自题面（键数 2,000,000、RSS ≤ 800MB、读 p99 ≤ 3ms、并发一致）。\n\n")

	fmt.Println("\n================ 验收总表 ================")
	for _, lr := range reports {
		name := filepath.Base(lr.path)
		if lr.err != nil {
			fmt.Printf("[MISSING] %s: %v\n", name, lr.err)
			sb.WriteString(fmt.Sprintf("## %s\n\n报告缺失或无法解析：`%v`\n\n", name, lr.err))
			continue
		}
		rep := lr.rep
		verdict := "PASS"
		if !rep.Pass {
			verdict = "FAIL"
		}
		fmt.Printf("[%s] %s (%s)\n", verdict, rep.Scenario, name)
		sb.WriteString(fmt.Sprintf("## %s —— %s\n\n", rep.Scenario, verdict))
		sb.WriteString("| 门 | 要求 | 实测 | 阈值 | 结果 | 说明 |\n|---|---|---:|---|---|---|\n")
		for _, c := range rep.Checks {
			mark := "✅"
			if !c.Pass {
				mark = "❌"
			}
			hard := ""
			if !c.Hard {
				hard = "（诊断项）"
			}
			fmt.Printf("  %s %-34s measured=%.4f %s threshold=%s\n", mark, c.Name, c.Measured, c.Unit, c.Threshold)
			sb.WriteString(fmt.Sprintf("| %s%s | %s | %.4f %s | %s | %s | %s |\n",
				c.Name, hard, c.Requirement, c.Measured, c.Unit, c.Threshold, mark, escapeMD(c.Detail)))
		}
		sb.WriteString("\n")
	}

	// 机器与配置信息（取 accept 报告）。
	for _, lr := range reports {
		if lr.rep != nil && lr.rep.Scenario == "accept-sla" {
			h := lr.rep.Host
			sb.WriteString("## 运行环境\n\n")
			sb.WriteString(fmt.Sprintf("- Go：%s；CPU：%d 核\n", h.GoVersion, h.CPUs))
			sb.WriteString(fmt.Sprintf("- 整机内存：%dMB；启动时可用：%dMB\n", h.MemTotalMB, h.MemAvailMB))
			sb.WriteString(fmt.Sprintf("- 配置：`%s`\n\n", mustJSON(lr.rep.Config)))
			break
		}
	}

	if allPass {
		sb.WriteString("## 结论：全部硬门通过 ✅\n\n")
		sb.WriteString("- 故障实现（naive）在同规模负载下复现了版本膨胀、删除不回收与读退化；\n")
		sb.WriteString("- 修复实现（versionkv.Store）在 200 万键、多轮覆盖、并发锤、全量回读、删除回收与 90s 长稳下满足题面全部指标。\n")
		fmt.Println("\n================ 全部硬门通过 ================")
	} else {
		sb.WriteString("## 结论：存在未通过项 ❌\n\n请查看上方 ❌ 门的实测值与 `reports/overwrite/*.log`。\n")
		fmt.Println("\n================ 存在未通过项 ================")
	}

	if err := os.MkdirAll(filepath.Dir(summaryOut), 0o755); err == nil {
		if err := os.WriteFile(summaryOut, []byte(sb.String()), 0o644); err != nil {
			fmt.Fprintf(os.Stderr, "写汇总失败: %v\n", err)
			return 1
		}
		fmt.Printf("汇总已写入 %s\n", summaryOut)
	}
	if !allPass {
		return 1
	}
	return 0
}

func escapeMD(s string) string {
	s = strings.ReplaceAll(s, "|", "\\|")
	s = strings.ReplaceAll(s, "\n", " ")
	return s
}

func mustJSON(v any) string {
	b, err := json.Marshal(v)
	if err != nil {
		return fmt.Sprintf("%v", v)
	}
	return string(b)
}

func nowStamp() string {
	return timeNow().Format("2006-01-02 15:04:05 MST")
}
