// Command kvbench 是 gokv 28795 任务的可复跑验收工具：
//
//	kvbench build   批量构造确定性数据集（直接写 L1 SST）
//	kvbench read     在已构造数据集上跑同一批查询，输出窗口化指标 JSON
//	kvbench concur   并发读写 + 强一致校验 + 关闭重开核对
//	kvbench report   对比 pre/post JSON，按题面阈值判定并生成报告
package main

import (
	"flag"
	"fmt"
	"os"
)

func main() {
	if len(os.Args) < 2 {
		usage()
		os.Exit(2)
	}
	var err error
	switch os.Args[1] {
	case "build":
		err = cmdBuild(os.Args[2:])
	case "read":
		err = cmdRead(os.Args[2:])
	case "concur":
		err = cmdConcur(os.Args[2:])
	case "long":
		err = cmdLong(os.Args[2:])
	case "report":
		err = cmdReport(os.Args[2:])
	case "help", "-h", "--help":
		usage()
	default:
		usage()
		os.Exit(2)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "kvbench 失败:", err)
		os.Exit(1)
	}
}

func usage() {
	fmt.Fprintln(os.Stderr, `用法: kvbench <build|read|concur|report> [flags]

一键验收（真实进程重启对照）:
  bash scripts/verify_p95.sh quick

各子命令常用参数见 -h。`)
}

func parseFlags(name string, args []string) *flag.FlagSet {
	fs := flag.NewFlagSet(name, flag.ContinueOnError)
	fs.SetOutput(os.Stderr)
	return fs
}
