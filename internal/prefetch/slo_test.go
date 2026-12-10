package prefetch

import (
	"bytes"
	"sort"
	"testing"
	"time"
)

// 题面硬性门禁（与 cmd/prefetchverify 同口径）。
const (
	gateMinUtilization = 0.40
	gateMaxMemoryBytes = int64(200 << 20) // 200 MiB
	gateMaxLatency     = 6 * time.Millisecond
)

// TestSLOLowSequentialityGates 在顺序度约 0.05 的突发随机读负载上，
// 核对题面四项结果：利用率 ≥0.4、常驻内存 ≤200MB、计数恒等式、
// 以及缓存读到的内容与块设备直读一致。
func TestSLOLowSequentialityGates(t *testing.T) {
	trace, measured := burstTrace(80_000, 0.03, 3, 20261211, 2_000_000)
	t.Logf("生成负载 n=%d 实测顺序度=%.4f（题面边界 0.05）", len(trace), measured)
	if measured > 0.25 {
		t.Fatalf("测试负载顺序度偏离低顺序边界：%.4f", measured)
	}

	src := newSynthSource(4096, 0)
	obs := &atomicObserver{}
	e, err := New(Config{
		Source:      src,
		BudgetBytes: gateMaxMemoryBytes,
		Observer:    obs.on,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()

	var maxResident int64
	for i, id := range trace {
		if _, err := e.Read(id); err != nil {
			t.Fatalf("第 %d 次 Read(%d) 出错：%v", i, id, err)
		}
		if i%8000 == 0 {
			if b := e.ResidentBytes(); b > maxResident {
				maxResident = b
			}
		}
	}

	st := e.Stats()
	t.Logf("Stats: reads=%d hits=%d issued=%d used=%d wasted=%d unusedRes=%d U=%.3f "+
		"residentBlocks=%d residentBytes=%.1fMiB maxSampled=%.1fMiB depth=%d seq=%.4f",
		st.Reads, st.Hits, st.PrefetchIssued, st.PrefetchUsed, st.PrefetchWasted,
		st.UnusedResidentBlocks, st.Utilization, st.ResidentBlocks,
		float64(st.ResidentBytes)/1048576, float64(maxResident)/1048576,
		st.Depth, st.Sequentiality)

	if st.PrefetchIssued < 1000 {
		t.Fatalf("预取发放量过小（%d），利用率门禁不具统计意义", st.PrefetchIssued)
	}
	if st.Utilization < gateMinUtilization {
		t.Fatalf("预取块利用率 %.3f < 0.40（issued=%d used=%d wasted=%d unused=%d）",
			st.Utilization, st.PrefetchIssued, st.PrefetchUsed, st.PrefetchWasted, st.UnusedResidentBlocks)
	}
	if st.ResidentBytes > gateMaxMemoryBytes || maxResident > gateMaxMemoryBytes {
		t.Fatalf("常驻内存超限：final=%d max=%d budget=%d", st.ResidentBytes, maxResident, gateMaxMemoryBytes)
	}
	if !st.InvariantOK() {
		t.Fatalf("预取计数恒等式不成立：issued=%d used=%d wasted=%d unused=%d",
			st.PrefetchIssued, st.PrefetchUsed, st.PrefetchWasted, st.UnusedResidentBlocks)
	}
	if obs.issued.Load() != st.PrefetchIssued ||
		obs.used.Load() != st.PrefetchUsed ||
		obs.wasted.Load() != st.PrefetchWasted ||
		obs.demand.Load() != st.Reads {
		t.Fatalf("Observer 独立计数与 Stats 不一致：obs(issued=%d used=%d wasted=%d demand=%d) stats(...)",
			obs.issued.Load(), obs.used.Load(), obs.wasted.Load(), obs.demand.Load())
	}

	// 一致性：抽样把引擎读到的内容与设备确定性内容逐字节比对。
	for i := 0; i < 1000; i++ {
		id := trace[(i*89+17)%len(trace)]
		got, err := e.Read(id)
		if err != nil {
			t.Fatalf("一致性复查 Read(%d): %v", id, err)
		}
		want := src.pattern(id)
		if !bytes.Equal(got, want) {
			t.Fatalf("块 %d 内容不一致：引擎返回 %d 字节，设备 %d 字节", id, len(got), len(want))
		}
	}
}

// TestMemoryBudgetHardBound 用合成源制造远超预算的唯一块工作集，
// 确认字节预算是硬上限而不是软目标。
func TestMemoryBudgetHardBound(t *testing.T) {
	src := newSynthSource(4096, 0)
	const budget = 32 << 20 // 32MiB，约 7600 个 4KiB 块
	e, err := New(Config{Source: src, BudgetBytes: budget})
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()

	// 默认自适应策略面对互不相邻的 id 不会预取；60000 个唯一需求块
	// 足以把缓存逼到预算边界并持续淘汰。
	for i := int64(0); i < 60_000; i++ {
		if _, err := e.Read(i * 1_000_003); err != nil { // 大步长保证不相邻
			t.Fatal(err)
		}
	}
	st := e.Stats()
	if st.ResidentBytes > budget {
		t.Fatalf("常驻 %d 超过预算 %d", st.ResidentBytes, budget)
	}
	if st.ResidentBlocks > 8000 {
		t.Fatalf("缓存条目数 %d 超出 32MiB/4KiB 合理上界", st.ResidentBlocks)
	}
	if st.Evictions == 0 {
		t.Fatal("工作集超预算后应发生淘汰")
	}
	if !st.InvariantOK() {
		t.Fatalf("计数恒等式不成立：%+v", st)
	}
}

// TestReadLatencySLO 用带固定设备延迟的合成源 + 异步预取，
// 验证按需读延迟分位在 6ms 门禁内（测试环境留足余量）。
func TestReadLatencySLO(t *testing.T) {
	trace, _ := burstTrace(1_400, 0.05, 3, 99, 100_000)
	src := newSynthSource(4096, 100*time.Microsecond)
	e, err := New(Config{
		Source:      src,
		BudgetBytes: gateMaxMemoryBytes,
		Async:       true,
		Workers:     4,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()

	for i := 0; i < 200; i++ { // 预热：让流识别与后台预取进入状态
		if _, err := e.Read(trace[i]); err != nil {
			t.Fatal(err)
		}
	}
	e.Drain()

	lat := make([]time.Duration, 0, len(trace)-200)
	for _, id := range trace[200:] {
		start := time.Now()
		if _, err := e.Read(id); err != nil {
			t.Fatal(err)
		}
		lat = append(lat, time.Since(start))
	}
	e.Drain()
	sort.Slice(lat, func(i, j int) bool { return lat[i] < lat[j] })
	mean := time.Duration(0)
	for _, d := range lat {
		mean += d
	}
	mean /= time.Duration(len(lat))
	p99 := lat[int(float64(len(lat))*0.99)]
	t.Logf("延迟 n=%d mean=%v p90=%v p99=%v max=%v",
		len(lat), mean, lat[int(float64(len(lat))*0.90)], p99, lat[len(lat)-1])
	if p99 > gateMaxLatency {
		t.Fatalf("p99 读延迟 %v 超过 6ms", p99)
	}
	if mean > gateMaxLatency {
		t.Fatalf("平均读延迟 %v 超过 6ms", mean)
	}
}
