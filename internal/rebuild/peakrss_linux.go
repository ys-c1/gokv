//go:build linux

package rebuild

import "syscall"

// PeakRSSBytes 返回当前进程生命周期内常驻内存的高水位（rusage.Maxrss，
// Linux 单位为 KiB）。用高水位核对 128MB 上限比瞬时采样更严格：
// 过程中任何一次尖峰都会被记录。
func PeakRSSBytes() int64 {
	var ru syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &ru); err == nil {
		return int64(ru.Maxrss) * 1024
	}
	return 0
}
