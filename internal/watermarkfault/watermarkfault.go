// Package watermarkfault 注入水位配置反转。
package watermarkfault

// Level 是水位。
type Level struct {
	Soft int64
	Hard int64
}

// Invert 交换软硬水位，制造永不背压。
func Invert(l Level) Level { return Level{Soft: l.Hard, Hard: l.Soft} }

// Valid 判断水位配置是否自洽。
func Valid(l Level) bool { return l.Soft > 0 && l.Hard > l.Soft }

// Overshoot 返回超过硬水位的字节数。
func Overshoot(l Level, used int64) int64 {
	if used <= l.Hard {
		return 0
	}
	return used - l.Hard
}

// BackpressureMissed 判断是否该背压却没背压。
func BackpressureMissed(l Level, used int64, pressured bool) bool {
	return Overshoot(l, used) > 0 && !pressured
}
