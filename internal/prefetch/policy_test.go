package prefetch

import "testing"

func TestAdaptiveDetectsStreamAndBacksOff(t *testing.T) {
	p := NewAdaptivePolicy(DefaultAdaptiveConfig())

	// 无关随机访问：不应产生候选。
	p.Observe(1000)
	p.Observe(5000)
	if got := p.Plan(5000); got != nil {
		t.Fatalf("非顺序访问不应预取，得到 %v", got)
	}

	// 出现一次相邻跳变：识别为新流，保守深度 1，只预取下一块。
	p.Observe(10)
	p.Observe(11)
	got := p.Plan(11)
	if len(got) != 1 || got[0] != 12 {
		t.Fatalf("新顺序流应只预取 12，得到 %v", got)
	}
	if p.Depth() != 1 {
		t.Fatalf("新流深度应为 1，得到 %d", p.Depth())
	}

	// 流断裂：下一次跳到无关块，立即停止预取。
	p.Observe(9000)
	if got := p.Plan(9000); got != nil {
		t.Fatalf("流结束后不应预取，得到 %v", got)
	}

	// 反向顺序流也应识别。
	p.Observe(100)
	p.Observe(99)
	got = p.Plan(99)
	if len(got) != 1 || got[0] != 98 {
		t.Fatalf("反向流应预取 98，得到 %v", got)
	}

	if seq := p.Sequentiality(); seq < 0 || seq > 1 {
		t.Fatalf("顺序度 EWMA 越界：%v", seq)
	}
}

func TestAdaptiveGrowsOnHealthyUsage(t *testing.T) {
	cfg := DefaultAdaptiveConfig()
	cfg.GrowEvery = 2
	p := NewAdaptivePolicy(cfg)

	// 一段长正向顺序扫描：观测持续相邻。
	for id := int64(0); id < 300; id++ {
		p.Observe(id)
	}
	// 大量预取块被消费：利用率反馈健康，深度应一路加深到天花板。
	for i := 0; i < 400; i++ {
		p.Record(true)
	}
	if d := p.Depth(); d < 16 {
		t.Fatalf("健康顺序流下深度应明显增长，得到 %d", d)
	}
	if d := p.Depth(); d > cfg.MaxDepth {
		t.Fatalf("深度越过天花板：%d > %d", d, cfg.MaxDepth)
	}

	// 反馈转差：深度应快速收缩但不低于 MinDepth。
	for i := 0; i < 200; i++ {
		p.Record(false)
	}
	if d := p.Depth(); d < cfg.MinDepth || d > cfg.MaxDepth {
		t.Fatalf("收缩后深度越界：%d", d)
	}
}

func TestAdaptiveLowUtilizationKeepsDepthSmall(t *testing.T) {
	p := NewAdaptivePolicy(DefaultAdaptiveConfig())
	// 模拟低顺序度边界上持续的浪费反馈：深度必须被压到下限 1。
	for i := 0; i < 500; i++ {
		p.Record(false)
	}
	if d := p.Depth(); d != 1 {
		t.Fatalf("持续浪费时深度应收敛到 MinDepth=1，得到 %d", d)
	}
}

func TestNaivePolicyFixedDepth(t *testing.T) {
	p := NewNaivePolicy(64)
	got := p.Plan(100)
	if len(got) != 64 || got[0] != 101 || got[63] != 164 {
		t.Fatalf("固定深度 64 计划不对：len=%d head=%v tail=%v", len(got), got[:3], got[len(got)-3:])
	}
	if p.Depth() != 64 || p.Sequentiality() != 0 {
		t.Fatal("NaivePolicy 深度/顺序度不符")
	}
	p.Observe(1)
	p.Record(false) // 不应影响任何状态
	if p.Depth() != 64 {
		t.Fatal("NaivePolicy 不应响应反馈")
	}
	if NewNaivePolicy(0).Depth() != 64 {
		t.Fatal("零深度应回落到 64")
	}
}

// TestCounterAccountingExact 用脚本化读序列手工核对计数恒等式与
// used/wasted/issued 的精确值（含 LRU 容量淘汰）。
func TestCounterAccountingExact(t *testing.T) {
	src := newSynthSource(16, 0) // 每块 16 字节 -> 记账 144
	const budget = 3 * 144       // 缓存恰好容纳 3 项
	e, err := New(Config{
		Source:      src,
		Policy:      NewNaivePolicy(2),
		BudgetBytes: budget,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()

	mustRead := func(id int64) {
		t.Helper()
		if _, err := e.Read(id); err != nil {
			t.Fatalf("Read(%d): %v", id, err)
		}
	}

	mustRead(100) // 需求 100；预取 101、102（缓存 100,101,102）
	mustRead(101) // 命中预取块 101 -> used=1；新预取 103 挤掉需求块 100
	mustRead(102) // 命中 102 -> used=2；预取 104 挤掉已用的 101
	mustRead(103) // 命中 103 -> used=3；预取 105 挤掉已用的 102
	mustRead(200) // 全新需求块；插入后挤掉未使用预取 104 -> wasted=1
	// 200 的预取 201、202：201 挤掉已用的 103；202 挤掉未使用的 105 -> wasted=2

	st := e.Stats()
	if st.PrefetchIssued != 7 { // 101,102,103,104,105,201,202
		t.Fatalf("issued 应为 7，实际 %d", st.PrefetchIssued)
	}
	if st.PrefetchUsed != 3 { // 101,102,103
		t.Fatalf("used 应为 3，实际 %d", st.PrefetchUsed)
	}
	if st.PrefetchWasted != 2 { // 104,105
		t.Fatalf("wasted 应为 2，实际 %d", st.PrefetchWasted)
	}
	if st.UnusedResidentBlocks != 2 { // 201,202
		t.Fatalf("未使用常驻应为 2，实际 %d", st.UnusedResidentBlocks)
	}
	if !st.InvariantOK() {
		t.Fatalf("计数恒等式不成立：%+v", st)
	}
	if got := st.Utilization; got != 3.0/7.0 {
		t.Fatalf("利用率应为 3/7，实际 %v", got)
	}
	if st.ResidentBytes > budget {
		t.Fatalf("常驻字节 %d 超过预算 %d", st.ResidentBytes, budget)
	}
}
