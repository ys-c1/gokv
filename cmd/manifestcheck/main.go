// Command manifestcheck 复现“重启后文件列表与磁盘不一致”工单并执行
// internal/manifestcheck 的全部量化门槛，产出 JSON / Markdown 报告。
//
//	go run ./cmd/manifestcheck [--rounds 10] [--report reports/manifest-acceptance.json] \
//	    [--md reports/manifest-report.md] [--keep-root]
//
// 任一门槛不通过时进程以非零码退出，可直接作为验收脚本的硬门禁。
package main

import (
	"flag"
	"fmt"
	"os"

	"gokv/internal/manifestcheck"
)

func main() {
	rounds := flag.Int("rounds", manifestcheck.DefaultRounds, "修复后重复重启轮数")
	legacyRounds := flag.Int("legacy-rounds", manifestcheck.LegacyRounds, "旧路径对照轮数")
	reads := flag.Int("reads", manifestcheck.ReadTotal, "修复后循环读请求数（默认 10000）")
	root := flag.String("root", "", "指定场景目录；为空则在临时目录重建")
	keepRoot := flag.Bool("keep-root", false, "保留临时场景目录并打印路径")
	reportPath := flag.String("report", "reports/manifest-acceptance.json", "JSON 报告输出路径")
	mdPath := flag.String("md", "reports/manifest-report.md", "Markdown 报告输出路径")
	flag.Parse()

	rep, err := manifestcheck.Run(manifestcheck.Config{
		Rounds:       *rounds,
		LegacyRounds: *legacyRounds,
		ReadTotal:    *reads,
		Root:         *root,
		KeepRoot:     *keepRoot,
	})
	if err != nil {
		fmt.Fprintln(os.Stderr, "验收场景执行失败:", err)
		os.Exit(1)
	}
	if err := manifestcheck.WriteJSON(*reportPath, rep); err != nil {
		fmt.Fprintln(os.Stderr, "写 JSON 报告失败:", err)
		os.Exit(1)
	}
	if err := manifestcheck.WriteMarkdown(*mdPath, rep); err != nil {
		fmt.Fprintln(os.Stderr, "写 Markdown 报告失败:", err)
		os.Exit(1)
	}

	fmt.Print(manifestcheck.Summary(rep))
	fmt.Printf("JSON 报告:     %s\n", *reportPath)
	fmt.Printf("Markdown 报告: %s\n", *mdPath)
	if !rep.Pass {
		os.Exit(1)
	}
}
