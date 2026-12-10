// Package model 放存储引擎共用的类型与错误。
package model

import "errors"

var (
	ErrBadOption = errors.New("参数非法")
	ErrNotFound  = errors.New("键不存在")
	ErrCorrupt   = errors.New("数据损坏")
	ErrFull      = errors.New("容量已满")
	// ErrNoSpace 表示磁盘或配额空间不足。引擎内所有空间类失败
	// （含系统调用 ENOSPC/EDQUOT）都包装成该错误，调用方用 errors.Is 判定，
	// 保证任何边界上错误码稳定一致。
	ErrNoSpace = errors.New("磁盘空间不足")
	// ErrClosed 表示引擎已关闭，拒绝再写入。
	ErrClosed = errors.New("引擎已关闭")
)

// Entry 是一条键值记录，Deleted 表示墓碑。
type Entry struct {
	Key     string
	Value   []byte
	Deleted bool
}
