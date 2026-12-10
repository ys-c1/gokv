//go:build !linux

package rebuild

// PeakRSSBytes 在非 Linux 平台返回 0（内存门禁在 Linux/WSL 上执行）。
func PeakRSSBytes() int64 { return 0 }
