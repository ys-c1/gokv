// Command overwriteverify 入口：naive | accept | long | gate。
package main

import (
	"fmt"
	"os"
	"time"
)

// timeNow 单独包一层，便于测试与未来注入。
func timeNow() time.Time { return time.Now() }

func usage() {
	fmt.Fprint(os.Stderr, `usage: overwriteverify <naive|accept|long|gate> [flags]

子命令:
  naive   复现故障实现（版本永久追加）的内存膨胀/删除不回收/读退化
  accept  对 versionkv.Store 执行题面全部 SLA 与并发一致性硬门
  long    200 万键规模下 90s 覆盖+ churn 长稳与延迟漂移观测
  gate    汇总三份 JSON 报告生成 SUMMARY.md 并判定总结果

常用可调参数（各子命令 -h 查看全部）:
  -keys 2000000        键空间大小
  -value-bytes 64       单值字节数
  -out PATH             JSON 报告路径
`)
}

func main() {
	if len(os.Args) < 2 {
		usage()
		os.Exit(2)
	}
	cmd := os.Args[1]
	var code int
	switch cmd {
	case "naive":
		code = runNaive(os.Args[2:])
	case "accept":
		code = runAccept(os.Args[2:])
	case "long":
		code = runLong(os.Args[2:])
	case "gate":
		code = runGate(os.Args[2:])
	case "-h", "--help", "help":
		usage()
		return
	default:
		fmt.Fprintf(os.Stderr, "unknown subcommand %q\n", cmd)
		usage()
		code = 2
	}
	os.Exit(code)
}
