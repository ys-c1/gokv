package tinylfu

import (
	"testing"
)

// 题面验收常量：命中率 >= 0.85，读 p99 <= 8ms（模拟单位下以 9ms 磁盘读标定），
// 常驻内存 <= 512MiB。
const (
	minHitRate = 0.85
	maxP99Us   = 8000
	memBudget  = int64(512) * 1024 * 1024
)

func buildDisk(n, valSize int) *Disk {
	kv := make(map[string][]byte, n)
	for i := 0; i < n; i++ {
		v := make([]byte, valSize)
		for j := range v {
			v[j] = byte('a' + (i+j)%26)
		}
		kv[keyOf(i)] = v
	}
	return NewDisk(kv)
}

// TestSLO_HitRateAndP99 偏斜负载下命中率与 p99 同时达标。
func TestSLO_HitRateAndP99(t *testing.T) {
	const (
		universe = 20000 // 工作集条目数
		valSize  = 4096  // 每块 4KiB
		rounds   = 200000
		hot      = 1800 // 热键工作集约 7.2MiB，远小于 512MiB 预算
	)
	disk := buildDisk(universe, valSize)
	c, err := New(Config{MaxBytes: memBudget, SketchSize: 32768, Seed: 42})
	if err != nil {
		t.Fatal(err)
	}
	seq := ZipfKeys(rounds, hot, universe, 99)
	lat := Run(c, disk, seq)

	rate := c.HitRate()
	if rate < minHitRate {
		t.Fatalf("命中率 %.3f 低于 %.2f（hits=%d misses=%d）", rate, minHitRate,
			c.Stats().Hits, c.Stats().Misses)
	}
	if p99 := Percentile(lat, 99); p99 > maxP99Us {
		t.Fatalf("读 p99 %dus 超过 %dus", p99, maxP99Us)
	}
	if st := c.Stats(); st.Resident > memBudget {
		t.Fatalf("常驻 %d 超过预算 %d", st.Resident, memBudget)
	}
	// 磁盘读速率应与未命中率一致：3000->9000 次/秒的回归在这里体现为 miss 数。
	if disk.Reads() != c.Stats().Misses {
		t.Fatalf("每次未命中应恰有一次磁盘读：disk=%d miss=%d",
			disk.Reads(), c.Stats().Misses)
	}
	t.Logf("命中率=%.3f p99=%dus 常驻=%.1fMiB 淘汰=%d 拒绝=%d 磁盘读=%d",
		rate, Percentile(lat, 99),
		float64(c.Stats().Resident)/1024/1024,
		c.Stats().Evictions, c.Stats().Rejects, disk.Reads())
}

// TestSLO_BoundaryNoSustainedDecline 在容量边界附近持续大范围访问时，
// 分段命中率不得逐段下滑（抗扫描；对照朴素 LRU 的失效模式）。
func TestSLO_BoundaryNoSustainedDecline(t *testing.T) {
	const (
		universe = 4000
		valSize  = 4096
		hot      = 200
		segments = 6
		perSeg   = 30000
	)
	disk := buildDisk(universe, valSize)
	c, _ := New(Config{MaxBytes: memBudget / 8, SketchSize: 16384, Seed: 5})

	var rates []float64
	prevHits, prevMiss := 0, 0
	for s := 0; s < segments; s++ {
		seq := ZipfKeys(perSeg, hot, universe, uint32(100+s))
		Run(c, disk, seq)
		st := c.Stats()
		h, m := st.Hits-prevHits, st.Misses-prevMiss
		prevHits, prevMiss = st.Hits, st.Misses
		rates = append(rates, float64(h)/float64(h+m))
		if st.Resident > st.MaxBytes {
			t.Fatalf("第 %d 段常驻 %d 超上限 %d", s, st.Resident, st.MaxBytes)
		}
	}
	// 跳过预热段（第 1 段），后续每段命中率不得比前一段低超过 5 个百分点，
	// 且末段命中率不得明显低于稳态均值——即不允许持续下滑。
	var steadySum float64
	for i := 1; i < segments; i++ {
		steadySum += rates[i]
		if rates[i] < rates[i-1]-0.05 {
			t.Fatalf("第 %d 段命中率持续下滑：%v", i, rates)
		}
	}
	steady := steadySum / float64(segments-1)
	if rates[segments-1] < steady-0.05 {
		t.Fatalf("末段命中率 %.3f 明显低于稳态 %.3f：%v",
			rates[segments-1], steady, rates)
	}
	if rates[segments-1] < minHitRate {
		t.Fatalf("边界访问下末段命中率 %.3f 低于 %.2f：%v",
			rates[segments-1], minHitRate, rates)
	}
	t.Logf("分段命中率：%.3f %v", steady, rates)
}

// TestSLO_ScanDoesNotFlushHotKeys 扫描洪流过后，热键仍在缓存中。
func TestSLO_ScanDoesNotFlushHotKeys(t *testing.T) {
	const (
		hot     = 300
		valSize = 4096
	)
	disk := buildDisk(hot+6000, valSize)
	c, _ := New(Config{MaxBytes: memBudget / 16, SketchSize: 8192, Seed: 21})

	// 预热热键。
	warm := ZipfKeys(hot*10, hot, hot, 17)
	Run(c, disk, warm)

	// 一次性扫描 6000 个冷键（容量边界之外的洪流），每批后回访热键。
	scan := ScanKeys(hot, hot+5999, 0, 1)
	Run(c, disk, scan)

	// 扫描后重新分段统计，再访问热键：热键若被冲掉，命中率会显著低于门槛。
	c.ResetStats()
	after := ZipfKeys(hot*10, hot, hot, 23)
	Run(c, disk, after)
	if r := c.HitRate(); r < minHitRate {
		t.Fatalf("扫描后热键命中率 %.3f 低于 %.2f（stats=%+v）", r, minHitRate, c.Stats())
	}
}

// TestSLO_Reproducible 同种子、同序列下两次运行的统计与淘汰数完全一致。
func TestSLO_Reproducible(t *testing.T) {
	runOnce := func() Stats {
		disk := buildDisk(3000, 2048)
		c, _ := New(Config{MaxBytes: 4 * 1024 * 1024, SketchSize: 4096, Seed: 88})
		seq := ZipfKeys(60000, 300, 3000, 88)
		Run(c, disk, seq)
		st := c.Stats()
		st.Hits += disk.Reads() // 把磁盘读也纳入比对，保证回源行为一致
		return st
	}
	a, b := runOnce(), runOnce()
	if a != b {
		t.Fatalf("同种子结果不可复现：\n%+v\n%+v", a, b)
	}
	if a.Evictions == 0 {
		t.Fatal("该负载应发生淘汰")
	}
}

// TestSLO_MemoryBudget 大条目压力下常驻内存始终不超过 512MiB。
func TestSLO_MemoryBudget(t *testing.T) {
	disk := buildDisk(5000, 32*1024) // 单条 32KiB
	c, _ := New(Config{MaxBytes: memBudget, SketchSize: 8192, Seed: 6})
	seq := ZipfKeys(100000, 500, 5000, 6)
	Run(c, disk, seq)
	if st := c.Stats(); st.Resident > memBudget {
		t.Fatalf("常驻 %d 超过 512MiB 预算", st.Resident)
	}
	if c.HitRate() < minHitRate {
		t.Fatalf("命中率 %.3f 低于 %.2f", c.HitRate(), minHitRate)
	}
}
