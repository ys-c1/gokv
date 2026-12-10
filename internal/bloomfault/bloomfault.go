// Package bloomfault 注入过滤器参数错误并评估误判。
package bloomfault

// Filter 是过滤器参数。
type Filter struct {
	Bits int
	K    int
}

// Valid 判断参数是否可用。
func Valid(f Filter) bool { return f.Bits > 0 && f.K > 0 }

// Degrade 把参数退化成不可用状态，模拟配置丢失。
func Degrade(f Filter) Filter {
	return Filter{Bits: f.Bits, K: 0}
}

// FalsePositiveRate 估算误判率，K 非法时返回 1。
func FalsePositiveRate(f Filter, inserted int) float64 {
	if !Valid(f) {
		return 1
	}
	if inserted <= 0 {
		return 0
	}
	load := float64(inserted) / float64(f.Bits)
	if load > 1 {
		return 1
	}
	return load * float64(f.K) / 8
}
