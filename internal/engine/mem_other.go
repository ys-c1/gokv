//go:build !linux

package engine

import "runtime"

// procRSSMB 在非 Linux 平台退回 Go 堆统计（仅用于可移植构建）。
func procRSSMB() (currentMB, peakMB float64) {
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	mb := float64(ms.Sys) / (1 << 20)
	return mb, mb
}

func procHeapInuseMB() float64 {
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	return float64(ms.HeapInuse) / (1 << 20)
}
