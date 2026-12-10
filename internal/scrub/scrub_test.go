package scrub

import (
	"sync"
	"testing"
	"time"

	"gokv/internal/model"
)

func makeBlocks(n int) []Block {
	bs := make([]Block, n)
	for i := range bs {
		bs[i] = NewBlock(i, []byte{byte(i), byte(i >> 8), 0x5a})
	}
	return bs
}

// 目标一：坏块零遗漏。12 处坏块必须全部上报，不能只报前 3 个。
func TestScanFindsEveryBadBlock(t *testing.T) {
	bs := makeBlocks(200)
	badIdx := []int{0, 1, 2, 7, 13, 42, 99, 100, 101, 150, 177, 199}
	for _, idx := range badIdx {
		bs[idx] = Corrupt(bs[idx], 0)
	}

	r := Scan(bs)
	if r.Scanned != 200 {
		t.Fatalf("应扫完全部 200 块，实际 %d", r.Scanned)
	}
	if len(r.Bad) != len(badIdx) {
		t.Fatalf("坏块零遗漏：期望 %d 处，实报 %d 处", len(badIdx), len(r.Bad))
	}
	got := r.BadIDs()
	for i, idx := range badIdx {
		if got[i] != idx {
			t.Fatalf("第 %d 个坏块应为 %d，实得 %d", i, idx, got[i])
		}
	}
}

// 坏块位于末尾时，短路式扫描最容易漏掉；显式回归。
func TestScanCatchesTailBadBlock(t *testing.T) {
	bs := makeBlocks(50)
	bs[49] = Corrupt(bs[49], 1)
	r := Scan(bs)
	if r.Healthy() || len(r.Bad) != 1 || r.Bad[0].BlockID != 49 {
		t.Fatalf("末尾坏块必须被发现，报告=%+v", r)
	}
}

// 读到的必须一致：校验失败不得返回错误内容，无副本时报 ErrCorrupt。
func TestReadNeverReturnsCorruptContent(t *testing.T) {
	bs := makeBlocks(4)
	bs[2] = Corrupt(bs[2], 0)
	s := NewStore(bs)

	if _, err := s.Read(2); err != model.ErrCorrupt {
		t.Fatalf("坏块应返回 ErrCorrupt，实得 %v", err)
	}
	if b, err := s.Read(1); err != nil || !b.Verify() {
		t.Fatalf("好块应正常读出：%v %v", b, err)
	}
	if _, err := s.Read(99); err != model.ErrNotFound {
		t.Fatalf("不存在的块应 ErrNotFound，实得 %v", err)
	}
}

// 有健康副本时，读路径自动重建出与原始校验和一致的内容。
func TestReadRebuildsFromReplica(t *testing.T) {
	orig := NewBlock(5, []byte("hello")).WithReplica([]byte("hello"))
	bad := Corrupt(orig, 2) // 主数据翻转，副本保持健康
	s := NewStore([]Block{bad})

	b, err := s.Read(5)
	if err != nil {
		t.Fatalf("有副本应可重建：%v", err)
	}
	if !b.Verify() || string(b.Data) != "hello" {
		t.Fatalf("重建内容必须通过校验且与原值一致：%+v", b)
	}
}

// 断点续扫：中断后从游标补扫，合并报告仍覆盖全部坏块。
func TestResumeScanMergesAllBadBlocks(t *testing.T) {
	bs := makeBlocks(100)
	badIdx := []int{3, 30, 60, 95}
	for _, idx := range badIdx {
		bs[idx] = Corrupt(bs[idx], 0)
	}
	var c Cursor
	var reports []Report
	for c.At < len(bs) {
		r, next := ScanFrom(bs, c, 25)
		reports = append(reports, r)
		c = next
	}
	merged := Merge(reports...)
	if merged.Scanned != 100 || len(merged.Bad) != 4 {
		t.Fatalf("续扫合并后应 100 扫 4 坏，实得 %+v", merged)
	}
	if c.At != 100 {
		t.Fatalf("游标应到末尾：%d", c.At)
	}
}

// Merge 对同一坏块去重（分片扫描与历史报告重叠时不会重复计数）。
func TestMergeDedups(t *testing.T) {
	a := Report{Scanned: 10, Bad: []BadBlock{{1, "x"}, {2, "x"}}}
	b := Report{Scanned: 10, Bad: []BadBlock{{2, "x"}, {3, "x"}}}
	m := Merge(a, b)
	if m.Scanned != 20 || len(m.Bad) != 3 {
		t.Fatalf("去重后应 3 处坏块：%+v", m)
	}
	if m.BadIDs()[0] != 1 || m.BadIDs()[2] != 3 {
		t.Fatalf("坏块应排序：%v", m.BadIDs())
	}
}

// 目标三：200GB / 6h 的现状要压到 2h 内——至少 3 个 worker，计划可行。
func TestMakePlanMeetsDeadline(t *testing.T) {
	const gb = 1 << 30
	// 现状：单线程约 200GB/6h ≈ 9.3MB/s，取整 10MB/s 做单 worker 吞吐。
	plan, err := MakePlan(200*gb, 10*1024*1024, 2*3600)
	if err != nil {
		t.Fatal(err)
	}
	if !plan.Feasible {
		t.Fatalf("计划必须在 2 小时内可行：%+v", plan)
	}
	if plan.Workers < 3 {
		t.Fatalf("至少需要 3 个 worker 才能把 6h 压到 2h：%+v", plan)
	}
	if plan.EstSeconds > 2*3600 {
		t.Fatalf("预估耗时超标：%+v", plan)
	}
}

func TestMakePlanRejectsBadArgs(t *testing.T) {
	if _, err := MakePlan(0, 0, 1); err != model.ErrBadOption {
		t.Fatalf("非法参数应报错：%v", err)
	}
}

// 分片并行扫描结果与单线程全量扫描一致：坏块零遗漏。
func TestShardScanMatchesSequential(t *testing.T) {
	bs := makeBlocks(300)
	badIdx := []int{0, 5, 299, 150, 151}
	for _, idx := range badIdx {
		bs[idx] = Corrupt(bs[idx], 0)
	}
	seq := Scan(bs)
	par, err := ShardScan(bs, 4)
	if err != nil {
		t.Fatal(err)
	}
	if par.Scanned != seq.Scanned || len(par.Bad) != len(seq.Bad) {
		t.Fatalf("并行(%+v)应与串行(%+v)一致", par, seq)
	}
	for i := range seq.Bad {
		if par.Bad[i].BlockID != seq.Bad[i].BlockID {
			t.Fatalf("第 %d 个坏块不一致：%d vs %d", i, par.Bad[i].BlockID, seq.Bad[i].BlockID)
		}
	}
}

// 目标二：在线读 p99 不超过 10ms。
// 调度器每 tick 给前台预留预算，后台申请超出剩余预算时必须让路。
func TestSchedulerThrottlesBackground(t *testing.T) {
	// 每 tick 100 单位预算，70 预留给在线读，后台最多用 30。
	sch, err := NewScheduler(100, 70)
	if err != nil {
		t.Fatal(err)
	}
	if sch.Background(40) {
		t.Fatal("超出让路余量的申请必须被拒，不得与在线读争抢")
	}
	if !sch.Background(30) {
		t.Fatal("余量内的申请应通过")
	}
	if sch.Background(1) {
		t.Fatal("余量耗尽后应让路，等待下一 tick")
	}
	sch.Tick()
	if !sch.Background(30) {
		t.Fatal("新 tick 预算补充后应恢复")
	}
}

// 模拟校验期间持续在线读：前台读耗时样本稳定，p99 不超过阈值。
func TestForegroundP99WithinBudget(t *testing.T) {
	sch, _ := NewScheduler(100, 70)
	// 在线读每次 8（代表 8ms 量级耗时），跑 1000 次；后台每 tick 尝试吃满余量。
	for i := 0; i < 1000; i++ {
		sch.Foreground(8)
		for sch.Background(30) {
		}
		if i%10 == 0 {
			sch.Tick()
		}
	}
	if p99 := sch.ForegroundP99(); p99 > 10 {
		t.Fatalf("在线读 p99 必须 ≤10（ms），实得 %d", p99)
	}
}

func TestSchedulerRejectsBadArgs(t *testing.T) {
	if _, err := NewScheduler(0, 1); err != model.ErrBadOption {
		t.Fatal("零预算应报错")
	}
	if _, err := NewScheduler(10, 11); err != model.ErrBadOption {
		t.Fatal("预留超过总预算应报错")
	}
}

// 目标四：坏块边界附近并发读写结果稳定。
// 多个 reader 持续读相邻块，一个 writer 原子替换坏块；reader 只能看到
// “旧好块”或“新好块”，永远拿不到校验失败的内容或撕裂数据。
func TestConcurrentReadersWritersAtBoundary(t *testing.T) {
	bs := makeBlocks(8)
	// 给每个块加副本，保证整个测试期间读始终可重建为一致内容。
	for i := range bs {
		bs[i] = bs[i].WithReplica(bs[i].Data)
	}
	s := NewStore(bs)

	var wg sync.WaitGroup
	stop := make(chan struct{})
	for r := 0; r < 4; r++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
					// 集中在边界块 3、4 附近读。
					for _, id := range []int{2, 3, 4, 5} {
						b, err := s.Read(id)
						if err != nil {
							t.Errorf("并发读块 %d 失败：%v", id, err)
							return
						}
						if !b.Verify() || len(b.Data) != 3 {
							t.Errorf("读到不一致内容：%+v", b)
							return
						}
					}
				}
			}
		}()
	}

	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 200; i++ {
			// 原子发布全新不可变块（模拟坏块修复后替换）。
			nb := NewBlock(3, []byte{byte(i), byte(i >> 8), 0x5a}).WithReplica([]byte{byte(i), byte(i >> 8), 0x5a})
			if _, ok := s.Replace(nb); !ok {
				t.Error("替换应命中同 ID 块")
				return
			}
		}
		close(stop)
	}()

	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("并发读写超时，可能死锁")
	}
}

// Replace 未命中 ID 时返回 false 且不改存储。
func TestReplaceMissing(t *testing.T) {
	s := NewStore(makeBlocks(3))
	if _, ok := s.Replace(NewBlock(99, []byte("x"))); ok {
		t.Fatal("不存在的块 ID 应替换失败")
	}
	if len(s.Snapshot()) != 3 {
		t.Fatal("存储不应被修改")
	}
}

// NewBlock 做防御性拷贝：外部改切片不影响已发布的块。
func TestBlockImmutability(t *testing.T) {
	data := []byte("abc")
	b := NewBlock(1, data)
	data[0] = 'z'
	if b.Data[0] != 'a' || !b.Verify() {
		t.Fatal("发布后外部修改不得影响块内容")
	}
}
