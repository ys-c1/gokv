//go:build linux

package versionkv

import "syscall"

// PeakRSSBytes 返回进程生命周期内 RSS 的高水位（rusage.Maxrss，Linux 单位 kB）。
// 用高水位核对“占用不超过 800MB”比瞬时采样更严格：过程中任何一次尖峰都会被记录。
func PeakRSSBytes() int64 {
	var ru syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &ru); err == nil {
		return ru.Maxrss * 1024
	}
	return ProcessRSSBytes()
}
