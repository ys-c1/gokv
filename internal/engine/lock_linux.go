//go:build linux

package engine

import (
	"fmt"
	"os"
	"syscall"
)

// acquireLock 对 dir/LOCK 加排他咨询锁；进程被强杀时内核自动释放。
func acquireLock(dir string) (*os.File, error) {
	f, err := os.OpenFile(dir+"/"+lockFileName, os.O_RDWR|os.O_CREATE, 0o644)
	if err != nil {
		return nil, err
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		_ = f.Close()
		return nil, fmt.Errorf("获取目录锁失败（已有进程打开同一数据目录）: %w", err)
	}
	return f, nil
}

func releaseLock(f *os.File) error {
	if f == nil {
		return nil
	}
	_ = syscall.Flock(int(f.Fd()), syscall.LOCK_UN)
	return f.Close()
}
