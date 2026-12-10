// Package model 放存储引擎共用的类型与错误。
package model

import "errors"

var (
	ErrBadOption = errors.New("参数非法")
	ErrNotFound  = errors.New("键不存在")
	ErrCorrupt   = errors.New("数据损坏")
	ErrFull      = errors.New("容量已满")
	ErrClosed    = errors.New("存储已关闭")
)

// Entry 是一条键值记录，Deleted 表示墓碑。
type Entry struct {
	Key     string
	Value   []byte
	Deleted bool
}
