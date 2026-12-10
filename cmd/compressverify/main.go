// Command compressverify 入口与子命令分发。
package main

import (
	"fmt"
	"os"
)

func main() {
	if len(os.Args) < 2 {
		usage()
		os.Exit(2)
	}
	var code int
	switch os.Args[1] {
	case "bad":
		code = runBad(os.Args[2:])
	case "accept":
		code = runAccept(os.Args[2:])
	case "long":
		code = runLong(os.Args[2:])
	case "gate":
		code = runGate(os.Args[2:])
	case "calibrate":
		code = runCalibrate(os.Args[2:])
	case "-h", "--help", "help":
		usage()
	default:
		fmt.Fprintf(os.Stderr, "未知子命令：%s\n", os.Args[1])
		usage()
		code = 2
	}
	os.Exit(code)
}

func usage() {
	fmt.Fprintln(os.Stderr, "usage: compressverify <bad|accept|long|gate|calibrate> [flags]")
	fmt.Fprintln(os.Stderr, "  bad        复现修复前逐条 gzip 故障路径")
	fmt.Fprintln(os.Stderr, "  accept     新管线全部 SLA 硬门 + 并发计数/一致性")
	fmt.Fprintln(os.Stderr, "  long       高熵不可压缩边界长稳")
	fmt.Fprintln(os.Stderr, "  calibrate  三种 codec 采样并用 compress.Pick 做预算内选择")
	fmt.Fprintln(os.Stderr, "  gate       汇总 JSON 报告生成 SUMMARY.md")
}
