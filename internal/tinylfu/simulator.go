// Package tinylfu 的 simulator 部分提供可复现的回源磁盘、工作负载与
// 延迟分位统计，用来验证命中率、读 p99 与容量边界行为，不依赖真实时钟。
package tinylfu

import (
	"sort"

	"gokv/internal/model"
)

// Latency 模型（模拟单位，可按实际硬件重新标定）：
// 命中只走进程内链表与拷贝；未命中额外付出一次块设备读。
// 磁盘读按典型 SSD 单次随机读 7ms 标定，给 8ms 的端到端 p99 预算留出余量。
const (
	LatencyHit  = 200  // 微秒：缓存命中（链表定位 + 值拷贝）
	LatencyDisk = 7000 // 微秒：未命中回源的一次磁盘读
)

// Disk 是回源存储。读一次记一次磁盘 IO；返回值副本，与缓存互不共享底层数组。
type Disk struct {
	data  map[string][]byte
	reads int
}

// NewDisk 建回源盘并预填键值。
func NewDisk(kv map[string][]byte) *Disk {
	d := &Disk{data: make(map[string][]byte, len(kv))}
	for k, v := range kv {
		d.data[k] = append([]byte(nil), v...)
	}
	return d
}

// Read 回源读取，键不存在返回 ErrNotFound。
func (d *Disk) Read(key string) ([]byte, error) {
	v, ok := d.data[key]
	if !ok {
		return nil, model.ErrNotFound
	}
	d.reads++
	return append([]byte(nil), v...), nil
}

// Reads 返回累计磁盘读次数。
func (d *Disk) Reads() int { return d.reads }

// Access 驱动一次完整读路径：先查缓存，未命中则回源并回填。
// 返回本次延迟（微秒）与是否命中。
func Access(c *Cache, d *Disk, key string) (latencyMicros int, hit bool) {
	if _, ok := c.Get(key); ok {
		return LatencyHit, true
	}
	v, err := d.Read(key)
	if err != nil {
		return LatencyDisk, false
	}
	_ = c.Put(key, v)
	return LatencyDisk, false
}

// Run 按序列回放工作负载，返回每次访问的延迟（顺序与序列一致）。
func Run(c *Cache, d *Disk, keys []string) []int {
	out := make([]int, len(keys))
	for i, k := range keys {
		out[i], _ = Access(c, d, k)
	}
	return out
}

// Percentile 返回排序意义上的 p 分位（p 取 0..100）。
func Percentile(latencies []int, p float64) int {
	if len(latencies) == 0 {
		return 0
	}
	cp := append([]int(nil), latencies...)
	sort.Ints(cp)
	if p <= 0 {
		return cp[0]
	}
	if p >= 100 {
		return cp[len(cp)-1]
	}
	idx := int(float64(len(cp)-1) * p / 100)
	return cp[idx]
}

// ZipfKeys 生成确定性的偏斜访问序列：hot 个热键以 1/r 权重（Zipf 形态）
// 占据 hotShare（0..1）比例的访问，其余在 [0, universe) 内线性同均散布，
// 模拟容量边界附近的大范围访问。
func ZipfKeys(rounds, hot, universe int, seed uint32) []string {
	return ZipfKeysSkew(rounds, hot, universe, 0.9, seed)
}

// ZipfKeysSkew 与 ZipfKeys 相同，但可指定热键访问占比 hotShare。
func ZipfKeysSkew(rounds, hot, universe int, hotShare float64, seed uint32) []string {
	if universe < max1(hot) {
		universe = max1(hot)
	}
	// Zipf 权重 1/(r+1) 的前缀和，热键按权重而非均匀抽取。
	weights := make([]uint32, max1(hot))
	var sum float64
	for i := range weights {
		sum += 1.0 / float64(i+1)
		weights[i] = uint32(sum*10000 + 0.5)
	}
	total := weights[len(weights)-1]
	threshold := uint32(hotShare * 100)
	out := make([]string, 0, rounds)
	x := seed
	if x == 0 {
		x = 1
	}
	for i := 0; i < rounds; i++ {
		x = x*1103515245 + 12345
		if (x>>16)%100 < threshold {
			x = x*1103515245 + 12345
			r := (x >> 16) % total
			idx := sort.Search(len(weights), func(j int) bool { return weights[j] > r })
			if idx >= len(weights) {
				idx = len(weights) - 1
			}
			out = append(out, keyOf(idx))
			continue
		}
		x = x*1103515245 + 12345
		out = append(out, keyOf(int((x>>16)%uint32(universe))))
	}
	return out
}

// ScanKeys 生成一轮一次性扫描：区间内每个键恰好出现一次，外加热键回访。
func ScanKeys(start, end, hotKey int, repeats int) []string {
	if end < start {
		start, end = end, start
	}
	var out []string
	for r := 0; r < repeats; r++ {
		for k := start; k <= end; k++ {
			out = append(out, keyOf(k))
		}
		out = append(out, keyOf(hotKey))
	}
	return out
}

func keyOf(i int) string {
	return "k" + itoa(i)
}

func itoa(i int) string {
	if i == 0 {
		return "0"
	}
	var buf [20]byte
	n := len(buf)
	neg := i < 0
	if neg {
		i = -i
	}
	for i > 0 {
		n--
		buf[n] = byte('0' + i%10)
		i /= 10
	}
	if neg {
		n--
		buf[n] = '-'
	}
	return string(buf[n:])
}

func max1(i int) int {
	if i < 1 {
		return 1
	}
	return i
}
