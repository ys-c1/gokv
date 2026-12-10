package prefetch

import "errors"

// ErrBlockNotFound 表示块设备上不存在该块（例如预取窗口越过设备末尾）。
// 预取遇到它只记计数、不影响读路径。
var ErrBlockNotFound = errors.New("块不存在")

// BlockSource 是预取引擎背后的块设备抽象：按块号读取定长块。
// 实现必须并发安全（多个读 goroutine 与后台预取 worker 会同时调用）。
type BlockSource interface {
	ReadBlock(id int64) ([]byte, error)
}

// BlockWriter 是可选的写路径能力。设备实现它后，Engine.Write 可以做
// 写穿透 + 失效，保证预取缓存里不会残留旧块。
type BlockWriter interface {
	WriteBlock(id int64, data []byte) error
}

// blockKey 把块号规整成非负键；块号从 0 开始，负数视为非法。
func validBlockID(id int64) bool { return id >= 0 }
