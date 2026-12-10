package main

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// runGate 读取 bad/accept/long 三份 JSON，打印总表并生成 SUMMARY.md。
// 任一报告缺失/损坏或其硬门未过都返回非零。
func runGate(args []string) int {
	summaryOut := "reports/compress/SUMMARY.md"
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
		paths = []string{
			"reports/compress/bad.json",
			"reports/compress/accept.json",
			"reports/compress/long.json",
		}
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
	sb.WriteString("# 压缩写路径性能修复 —— 验收汇总\n\n")
	sb.WriteString(fmt.Sprintf("任务 UID：`%s`　生成时间：%s\n\n", taskUID, nowStamp()))
	sb.WriteString("判定规则：每份报告的全部硬门（Hard=true）通过才算该场景通过。")
	sb.WriteString("阈值全部取自题面：单条处理 ≤25μs、常驻/峰值内存 ≤512MB、处理占用 ≤60%、")
	sb.WriteString("压缩率 ≥1.8 倍、磁盘占用 ≤2 倍、读到一致、并发计数正确、低可压缩边界长期不退化。\n\n")

	fmt.Println("\n================ 压缩验收总表 ================")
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
			fmt.Printf("  %s %-38s measured=%.4f %-6s threshold=%s\n",
				mark, c.Name, c.Measured, c.Unit, c.Threshold)
			sb.WriteString(fmt.Sprintf("| %s%s | %s | %.4f %s | %s | %s | %s |\n",
				c.Name, hard, c.Requirement, c.Measured, c.Unit, c.Threshold, mark, escapeMD(c.Detail)))
		}
		sb.WriteString("\n")
	}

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
		sb.WriteString("- bad 场景在独立进程复现了修复前逐条 gzip level9 路径的高延迟、高占用与约 1.1 倍压缩率；\n")
		sb.WriteString("- accept 场景中新的分片块级自适应管线满足题面全部 SLA，并发计数与回读一致性为 0 错误；\n")
		sb.WriteString("- long 场景在 100% 高熵负载下直通不硬压，分窗延迟/占用/RSS 与前后漂移全部达标。\n")
		fmt.Println("\n================ 全部硬门通过 ================")
	} else {
		sb.WriteString("## 结论：存在未通过项 ❌\n\n请查看上方 ❌ 门的实测值与 `reports/compress/*.log`。\n")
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
	return time.Now().Format("2006-01-02 15:04:05 MST")
}
