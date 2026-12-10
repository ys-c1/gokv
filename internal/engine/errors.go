package engine

import "errors"

// errLocked 表示数据目录已被另一个进程持有。
var errLocked = errors.New("engine: 数据目录已被其他进程锁定")

// ErrClosed 表示 DB 已关闭。
var ErrClosed = errors.New("engine: DB 已关闭")
