package main

import (
	"flag"
	"fmt"
	"os"

	"gokv/internal/bloomcheck"
	"gokv/internal/memtable"
	"gokv/internal/wal"
)

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: gokv demo | gokv bloom-acceptance [--mode quick|full] [--report PATH] [--md PATH]")
		os.Exit(2)
	}

	switch os.Args[1] {
	case "demo":
		runDemo()
	case "bloom-acceptance":
		os.Exit(runBloomAcceptance(os.Args[2:]))
	default:
		fmt.Fprintf(os.Stderr, "未知子命令：%s\n", os.Args[1])
		fmt.Fprintln(os.Stderr, "usage: gokv demo | gokv bloom-acceptance [--mode quick|full]")
		os.Exit(2)
	}
}

// runDemo 保持基线 cmd/gokv 的演示输出不变。
func runDemo() {
	m := memtable.New(1 << 20)
	for i := 0; i < 5; i++ {
		_ = m.Put(fmt.Sprintf("k%02d", i), []byte("v"))
	}
	fmt.Println("entries", m.Len(), "bytes", m.Bytes())

	w, err := wal.Create("/tmp/gokv.wal")
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	_ = w.Append([]byte("hello"))
	_ = w.Sync()
	fmt.Println("wal size", w.Size())
	_ = w.Close()
}

// runBloomAcceptance 跑 Bloom 过滤器诊断与硬门槛验收，
// 写 JSON/Markdown 报告；任一门槛不过返回非零退出码。
func runBloomAcceptance(args []string) int {
	fs := flag.NewFlagSet("bloom-acceptance", flag.ContinueOnError)
	mode := fs.String("mode", "quick", "验收模式：quick（默认，约 1 分钟）或 full（生产规模取证）")
	reportPath := fs.String("report", "reports/bloom-summary.json", "JSON 报告输出路径")
	mdPath := fs.String("md", "reports/bloom-report.md", "Markdown 报告输出路径")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if *mode != "quick" && *mode != "full" {
		fmt.Fprintf(os.Stderr, "非法 --mode=%q，只支持 quick/full\n", *mode)
		return 2
	}

	fmt.Printf("== Bloom 过滤器验收开始（mode=%s）==\n", *mode)
	rep, err := bloomcheck.Run(*mode)
	if err != nil {
		fmt.Fprintf(os.Stderr, "验收运行失败：%v\n", err)
		return 1
	}

	if dir := dirOf(*reportPath); dir != "." {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			fmt.Fprintf(os.Stderr, "创建报告目录失败：%v\n", err)
			return 1
		}
	}
	if dir := dirOf(*mdPath); dir != "." {
		_ = os.MkdirAll(dir, 0o755)
	}
	if err := bloomcheck.WriteJSON(rep, *reportPath); err != nil {
		fmt.Fprintf(os.Stderr, "写 JSON 报告失败：%v\n", err)
		return 1
	}
	if err := bloomcheck.WriteMarkdown(rep, *mdPath); err != nil {
		fmt.Fprintf(os.Stderr, "写 Markdown 报告失败：%v\n", err)
		return 1
	}

	fmt.Println()
	for _, g := range rep.Gates {
		tag := "PASS"
		if !g.Pass {
			tag = "FAIL"
		}
		fmt.Printf("[%s] %-42s value=%.6g %s\n", tag, g.Name, g.Value, g.Unit)
	}
	fmt.Println()
	if rep.AllPass {
		fmt.Printf("全部 %d 条门槛通过 ✅  报告：%s / %s（耗时 %.1fs）\n",
			len(rep.Gates), *reportPath, *mdPath, rep.ElapsedSeconds)
		return 0
	}
	fmt.Printf("有 %d 条门槛未通过：\n", len(rep.Failures))
	for _, f := range rep.Failures {
		fmt.Println("  -", f)
	}
	fmt.Printf("报告：%s / %s\n", *reportPath, *mdPath)
	return 1
}

func dirOf(p string) string {
	for i := len(p) - 1; i >= 0; i-- {
		if p[i] == '/' {
			if i == 0 {
				return "/"
			}
			return p[:i]
		}
	}
	return "."
}
