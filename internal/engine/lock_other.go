//go:build !linux

package engine

import (
	"os"
	"path/filepath"
)

// 非 Linux 平台的简化锁：仅创建 LOCK 文件（本验收目标环境为 Linux）。
func acquireLock(dir string) (*os.File, error) {
	return os.OpenFile(filepath.Join(dir, "LOCK"), os.O_RDWR|os.O_CREATE, 0o644)
}

func releaseLock(f *os.File) {
	if f != nil {
		_ = f.Close()
	}
}
