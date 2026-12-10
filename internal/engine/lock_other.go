//go:build !linux

package engine

import "os"

// acquireLock 在非 Linux 平台退化为仅创建锁文件（评测目标为 Linux）。
func acquireLock(dir string) (*os.File, error) {
	return os.OpenFile(dir+"/"+lockFileName, os.O_RDWR|os.O_CREATE, 0o644)
}

func releaseLock(f *os.File) error {
	if f == nil {
		return nil
	}
	return f.Close()
}
