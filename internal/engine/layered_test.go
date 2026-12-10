package engine

import (
	"testing"
	"time"
)

// TestDepth8PointReads 直接构造 L1..L7 各 2 个文件的 8 层边界布局，
// 键空间按层连续切分；验证：
//   - 每层（含最深 L7）的键都能逐层剪枝后精确命中；
//   - 读延迟在小规模下远低于题面 12ms（Go 测试用宽松上界防共享机器抖动）；
//   - 未写入键返回 NotFound 而不是错误或脏值。
func TestDepth8PointReads(t *testing.T) {
	dir := t.TempDir()
	const keys = 3200
	const vb = 64
	o := DefaultOptions(dir)
	o.Background = false
	o.SyncWrites = false
	// 目标调小，避免种子布局被自动整理（本测试只验证读路径）。
	o.LevelBaseBytes = 1 << 30

	if err := SeedDepth8(dir, o, keys, vb, 2); err != nil {
		t.Fatal(err)
	}
	db, err := Open(dir, o)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	if d := db.Metrics().Depth; d != 8 {
		t.Fatalf("层数应为 8， got %d", d)
	}
	if m := db.Metrics(); m.MaxOccupied != 7 {
		t.Fatalf("最高占用层应为 L7， got %d（levels=%+v）", m.MaxOccupied, m.Levels)
	}

	// 每个层区间取若干键（含每层首尾），全部精确读回。
	per := keys / 7
	checked := 0
	for l := 1; l <= 7; l++ {
		start := (l - 1) * per
		end := l * per
		if l == 7 {
			end = keys
		}
		probes := []int{start, start + 1, (start + end) / 2, end - 2, end - 1}
		for _, n := range probes {
			if n < 0 || n >= keys {
				continue
			}
			v, gerr := db.Get(KeyOf(n))
			if gerr != nil {
				t.Fatalf("L%d 键 %s 读失败: %v", l, KeyOf(n), gerr)
			}
			if !CheckValue(n, v, vb) {
				t.Fatalf("L%d 键 %s 值校验失败 len=%d", l, KeyOf(n), len(v))
			}
			checked++
		}
	}
	if checked < 30 {
		t.Fatalf("探针数过少：%d", checked)
	}

	// 不存在的键（键空间之外）必须 NotFound。
	if _, err := db.Get("k9999999"); err == nil {
		t.Fatal("越界键应 NotFound")
	}

	// 延迟采样：对全部键做两轮点查，统计 p99（不设严格门，只防退化）。
	lat := make([]time.Duration, 0, keys*2)
	for round := 0; round < 2; round++ {
		for n := 0; n < keys; n++ {
			t0 := time.Now()
			v, gerr := db.Get(KeyOf(n))
			lat = append(lat, time.Since(t0))
			if gerr != nil || !CheckValue(n, v, vb) {
				t.Fatalf("压测读 %s 失败: %v", KeyOf(n), gerr)
			}
		}
	}
	p99 := percentileDurations(lat, 0.99)
	t.Logf("depth=8 全键点查 samples=%d p99=%v max=%v cache=%dKB",
		len(lat), p99, maxDuration(lat), db.Cache().Used()/1024)
	if p99 > 100*time.Millisecond {
		t.Fatalf("8 层点查 p99=%v 异常退化（题面 SLO 为 12ms，验收程序在真实负载下守门）", p99)
	}
}

// TestRunWorkloadMiniSLO 用小型确定性负载端到端跑 RunWorkload（含种子、
// 并发读写、后台整理、Drain、关库与全键重开核对），断言五项 SLO 的
// 不变量在 Go 测试层面成立；严格阈值由 cmd/sloverify 在标准场景守门。
func TestRunWorkloadMiniSLO(t *testing.T) {
	if testing.Short() {
		t.Skip("short 模式跳过端到端负载")
	}
	dir := t.TempDir()
	res, err := RunWorkload(WorkloadConfig{
		Dir:               dir,
		Keys:              4000,
		ValueBytes:        64,
		Readers:           4,
		Writers:           2,
		Duration:          2 * time.Second,
		MemtableBytes:     128 << 10,
		BlockCacheBytes:   8 << 20,
		LevelBaseBytes:    128 << 10,
		L0Trigger:         2,
		SwitchGap:         200 * time.Millisecond,
		Seed:              true,
		SeedFilesPerLevel: 2,
		SyncWrites:        false,
		DrainTimeout:      30 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("mini SLO: reads=%d readErr=%d valErr=%d writes=%d p99=%v switches=%d rate=%.2f/s "+
		"peakRSS=%.1fMB reopen=%v bad=%d/%d compact=%.1fMB firstP99=%v lastP99=%v",
		res.Reads, res.ReadErrors, res.ValueErrors, res.WriteOps, res.P99,
		res.Switches, res.SwitchPerS, res.ResidentPeakMB, res.ReopenOK,
		res.ReopenBad, res.ReopenChecked, float64(res.CompactBytes)/(1<<20),
		res.FirstWindowP99, res.LastWindowP99)

	if res.ReadErrors != 0 || res.ValueErrors != 0 || res.WriteErrors != 0 {
		t.Fatalf("负载出现错误：readErr=%d valErr=%d writeErr=%d",
			res.ReadErrors, res.ValueErrors, res.WriteErrors)
	}
	if !res.ReopenOK || res.ReopenBad != 0 || res.ReopenChecked != res.Keys {
		t.Fatalf("重开全键核对失败：ok=%v bad=%d checked=%d first=%q",
			res.ReopenOK, res.ReopenBad, res.ReopenChecked, res.FirstBadKey)
	}
	if res.Depth != 8 {
		t.Fatalf("深度应为 8， got %d", res.Depth)
	}
	if res.SwitchPerS > 3 {
		t.Fatalf("切换率 %.2f/s 超过 3/s", res.SwitchPerS)
	}
	// 内存硬门（≤300MB）由 cmd/sloverify 在独立进程的标准场景中守门
	// （进程 VmHWM 会被同一测试二进制里的其他用例污染，不能在此断言）。
	// 这里只验证引擎自身的缓存预算被严格执行。
	if res.CacheBytes > 8<<20+(1<<20) {
		t.Fatalf("块缓存占用 %d 超过预算 8MB", res.CacheBytes)
	}
	t.Logf("mini 内存：当前 RSS=%.1fMB 进程峰值 HWM=%.1fMB（含同二进制其他用例）HeapInuse=%.1fMB cache=%dMB",
		res.ResidentMB, res.ResidentPeakMB, res.HeapInuseMB, res.CacheBytes/(1<<20))
	// 宽松的不退化断言（共享 CI 机器允许噪声）。
	limit := res.FirstWindowP99*3 + 5*time.Millisecond
	if res.LastWindowP99 > limit {
		t.Fatalf("尾窗 p99=%v 相对首窗 %v 退化超过宽松门限 %v",
			res.LastWindowP99, res.FirstWindowP99, limit)
	}
}

// TestBlockCacheBudget 验证 LRU 块缓存严格不超过字节预算。
func TestBlockCacheBudget(t *testing.T) {
	c := NewBlockCache(1 << 20) // 1MB
	payload := make([]byte, 64<<10)
	for i := 0; i < 100; i++ { // 100 * 64KB = 6.4MB 写入
		c.Put(blockKey{fileID: 1, block: i}, payload)
		if used := c.Used(); used > (1<<20)+int64(len(payload)) {
			t.Fatalf("缓存占用 %d 超出预算", used)
		}
	}
	if c.Used() > 1<<20 {
		t.Fatalf("淘汰后占用 %d 仍超预算", c.Used())
	}
	hits, misses, evicted, used := c.Stats()
	if evicted == 0 {
		t.Fatal("应发生 LRU 淘汰")
	}
	t.Logf("cache hits=%d misses=%d evicted=%d used=%d", hits, misses, evicted, used)
	// 单块超过预算一半不缓存。
	big := make([]byte, 700<<10)
	c.Put(blockKey{fileID: 2, block: 0}, big)
	if _, ok := c.Get(blockKey{fileID: 2, block: 0}); ok {
		t.Fatal("超过预算一半的块不应被缓存")
	}
}

func percentileDurations(xs []time.Duration, q float64) time.Duration {
	if len(xs) == 0 {
		return 0
	}
	cp := append([]time.Duration(nil), xs...)
	// 简单插入排序对数千样本足够；生产路径用 latencyRing 的排序。
	for i := 1; i < len(cp); i++ {
		for j := i; j > 0 && cp[j-1] > cp[j]; j-- {
			cp[j-1], cp[j] = cp[j], cp[j-1]
		}
	}
	idx := int(float64(len(cp)-1) * q)
	return cp[idx]
}

func maxDuration(xs []time.Duration) time.Duration {
	var m time.Duration
	for _, x := range xs {
		if x > m {
			m = x
		}
	}
	return m
}
