//go:build linux

package engine

import (
	"os"
	"runtime"
	"strconv"
	"strings"
)

// procRSSMB 从 /proc/self/status 读取当前常驻集 VmRSS 与历史峰值 VmHWM（MB）。
func procRSSMB() (currentMB, peakMB float64) {
	raw, err := os.ReadFile("/proc/self/status")
	if err != nil {
		return 0, 0
	}
	var rssKB, hwmKB int64
	for _, line := range strings.Split(string(raw), "\n") {
		if strings.HasPrefix(line, "VmRSS:") {
			rssKB = parseKBLine(line)
		} else if strings.HasPrefix(line, "VmHWM:") {
			hwmKB = parseKBLine(line)
		}
	}
	return float64(rssKB) / 1024.0, float64(hwmKB) / 1024.0
}

func parseKBLine(line string) int64 {
	fields := strings.Fields(line)
	if len(fields) < 2 {
		return 0
	}
	v, _ := strconv.ParseInt(fields[1], 10, 64)
	return v
}

// procHeapInuseMB 返回 Go 堆 Inuse 字节数（MB）。
func procHeapInuseMB() float64 {
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	return float64(ms.HeapInuse) / (1 << 20)
}
