// Package watermark 决定刷盘水位与背压时机。
package watermark

import "gokv/internal/model"

// Level 是水位配置，单位字节。
type Level struct {
	Soft int64
	Hard int64
}

// Decide 返回动作：0 继续写入，1 触发刷盘，2 施加背压。
func Decide(l Level, used int64) (int, error) {
	if l.Soft <= 0 || l.Hard <= l.Soft {
		return 0, model.ErrBadOption
	}
	if used >= l.Hard {
		return 2, nil
	}
	if used >= l.Soft {
		return 1, nil
	}
	return 0, nil
}

// Headroom 返回距离背压还剩多少字节。
func Headroom(l Level, used int64) int64 {
	if used >= l.Hard {
		return 0
	}
	return l.Hard - used
}
