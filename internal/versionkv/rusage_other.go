//go:build !linux

package versionkv

// PeakRSSBytes 在非 Linux 平台回退为当前 RSS（macOS 的 rusage 单位是字节，
// 且本验收目标环境为 Linux，这里只保证包在其他平台可编译）。
func PeakRSSBytes() int64 { return ProcessRSSBytes() }
