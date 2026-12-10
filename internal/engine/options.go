package engine

import "gokv/internal/model"

// Options 是引擎配置。
type Options struct {
	// Dir 是数据目录，必须存在或可创建。
	Dir string
	// MemBytes 是单个内存表刷盘阈值，默认 32MiB。
	MemBytes int
	// MaxSegments 是触发后台压缩的不可变段数上限，默认 8。
	MaxSegments int
	// SyncWrites 为 true 时，Put 返回前对应记录已 fsync 落盘（组提交）。
	SyncWrites bool
	// NoWAL 仅用于基准/测试：关闭 WAL 写入与恢复。
	NoWAL bool
	// NoHistory 允许压缩只保留每个键的最新版本。适用于导出读视图
	// 已不再需要旧位点的引擎；默认 false，保留多版本快照能力。
	NoHistory bool
}

func (o Options) withDefaults() Options {
	if o.MemBytes <= 0 {
		o.MemBytes = 32 << 20
	}
	if o.MaxSegments <= 0 {
		o.MaxSegments = 8
	}
	return o
}

func (o Options) validate() error {
	if o.Dir == "" {
		return model.ErrBadOption
	}
	if o.MemBytes < 0 || o.MaxSegments < 0 {
		return model.ErrBadOption
	}
	return nil
}
