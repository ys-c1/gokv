package compacttune

import (
	"errors"
	"fmt"
)

// 本包统一的错误哨兵，便于测试与上层判断。
var (
	// ErrCorrupt 表示文件校验失败或格式损坏。
	ErrCorrupt = errors.New("compacttune: 数据校验失败")
	// ErrClosed 表示引擎已关闭。
	ErrClosed = errors.New("compacttune: 引擎已关闭")
	// ErrNotFound 表示键不存在或只有墓碑。
	ErrNotFound = errors.New("compacttune: 键不存在")
	// ErrCancelled 表示合并被上下文取消（可安全重试）。
	ErrCancelled = errors.New("compacttune: 合并被取消")
)

func errCorrupt(msg string) error { return fmt.Errorf("%w: %s", ErrCorrupt, msg) }
