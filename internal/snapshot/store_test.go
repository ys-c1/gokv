package snapshot

import (
	"bytes"
	"fmt"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"gokv/internal/model"
)

// 以下测试逐条对应题目验收要求：
//  1. 同一快照内两次（多次）读同一键结果固定，并发写入下不一致率为 0；
//  2. 挂 12 个快照持续写入时，保留占用只与快照数/活跃数据相关，不随写入量膨胀；
//  3. 快照创建耗时远低于 2ms（含并发写抢占）；
//  4. 并发创建/释放后计数精确配平；
//  5. 长期运行后无版本泄漏、占用回到活跃数据量级、读值始终正确。

// mustPut 是测试辅助：写入失败立即终止。
func mustPut(t *testing.T, s *Store, key string, val []byte) {
	t.Helper()
	if _, err := s.Put(key, val); err != nil {
		t.Fatalf("Put %s 失败：%v", key, err)
	}
}

// TestSnapshotReadFixedWithinView 复现题面故障形态：挂 12 个快照、
// 写者持续覆盖同一个热键，每个快照内反复读该键必须始终等于该快照
// 创建时固定的版本，不一致次数必须为 0。
func TestSnapshotReadFixedWithinView(t *testing.T) {
	s := NewStore()
	const snapN = 12

	want := make([]string, snapN)
	mustPut(t, s, "hot", []byte("v0"))
	snaps := make([]*View, snapN)
	v0, err := s.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	snaps[0] = v0
	want[0] = "v0"
	for g := 1; g < snapN; g++ {
		val := fmt.Sprintf("v%d", g)
		mustPut(t, s, "hot", []byte(val))
		v, err := s.Snapshot()
		if err != nil {
			t.Fatal(err)
		}
		snaps[g] = v
		want[g] = val
	}

	// 建立后先逐视图核对边界值。
	for i, v := range snaps {
		got, err := v.Get("hot")
		if err != nil || string(got) != want[i] {
			t.Fatalf("快照 %d 初始边界错误：got=%q want=%q err=%v", i, got, want[i], err)
		}
	}

	stop := make(chan struct{})
	var wg sync.WaitGroup
	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			n := 0
			for {
				select {
				case <-stop:
					return
				default:
				}
				n++
				_, _ = s.Put("hot", []byte(fmt.Sprintf("writer-%d-gen-%d", w, n)))
			}
		}(w)
	}

	var reads, mismatches atomic.Int64
	var nextIdx atomic.Int64
	for r := 0; r < 8; r++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				idx := int(nextIdx.Add(1)) % snapN
				got, err := snaps[idx].Get("hot")
				reads.Add(1)
				if err != nil || string(got) != want[idx] {
					mismatches.Add(1)
				}
			}
		}()
	}

	time.Sleep(300 * time.Millisecond)
	close(stop)
	wg.Wait()

	// 写者停止后再做一轮密集读，并执行题面的“同一份快照内两次读同一键”。
	for i, v := range snaps {
		first, err := v.Get("hot")
		if err != nil || string(first) != want[i] {
			t.Fatalf("停写后快照 %d 首读错误：%q %v", i, first, err)
		}
		for j := 0; j < 200; j++ {
			got, err := v.Get("hot")
			reads.Add(1)
			if err != nil || !bytes.Equal(got, first) {
				mismatches.Add(1)
			}
		}
	}

	total := reads.Load()
	bad := mismatches.Load()
	t.Logf("12 快照并发读写：总读 %d 次，不一致 %d 次，不一致率 %.4f%%",
		total, bad, float64(bad)/float64(total)*100)
	if bad != 0 {
		t.Fatalf("同一快照内读到了不同版本：%d/%d 次不一致", bad, total)
	}

	for _, v := range snaps {
		if err := v.Release(); err != nil {
			t.Fatal(err)
		}
	}
	if got := s.SnapshotCount(); got != 0 {
		t.Fatalf("全部释放后存活快照应为 0：%d", got)
	}
}

// TestSnapshotBoundaryVisibility 验证快照卡在提交边界上：
// 快照之后的写入对旧视图不可见，当前读与新快照能看到新值。
func TestSnapshotBoundaryVisibility(t *testing.T) {
	s := NewStore()
	const n = 50
	for i := 0; i < n; i++ {
		mustPut(t, s, fmt.Sprintf("k%02d", i), []byte("old"))
	}
	old, err := s.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < n; i++ {
		mustPut(t, s, fmt.Sprintf("k%02d", i), []byte("new"))
	}
	for i := 0; i < n; i++ {
		k := fmt.Sprintf("k%02d", i)
		got, err := old.Get(k)
		if err != nil || string(got) != "old" {
			t.Fatalf("旧快照应固定看到 old：k=%s got=%q err=%v", k, got, err)
		}
		cur, err := s.Get(k)
		if err != nil || string(cur) != "new" {
			t.Fatalf("当前读应看到 new：k=%s got=%q err=%v", k, cur, err)
		}
	}
	fresh, err := s.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	got, err := fresh.Get("k00")
	if err != nil || string(got) != "new" {
		t.Fatalf("新快照应看到 new：%q %v", got, err)
	}
	_ = old.Release()
	_ = fresh.Release()
}

// TestTombstoneVisibilityInSnapshot 验证墓碑在快照中的可见性。
func TestTombstoneVisibilityInSnapshot(t *testing.T) {
	s := NewStore()
	mustPut(t, s, "gone", []byte("v1"))
	v, err := s.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Delete("gone"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Get("gone"); err != model.ErrNotFound {
		t.Fatalf("删除后当前读应 ErrNotFound：%v", err)
	}
	got, err := v.Get("gone")
	if err != nil || string(got) != "v1" {
		t.Fatalf("旧快照应仍能读到删除前的值：%q %v", got, err)
	}
	after, err := s.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := after.Get("gone"); err != model.ErrNotFound {
		t.Fatalf("删除后的新快照应看到墓碑：%v", err)
	}
	_ = v.Release()
	_ = after.Release()
}

// TestViewDoubleReleaseSafe 验证视图重复释放安全且计数归位。
func TestViewDoubleReleaseSafe(t *testing.T) {
	s := NewStore()
	mustPut(t, s, "k", []byte("v"))
	v, err := s.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	if err := v.Release(); err != nil {
		t.Fatal(err)
	}
	if err := v.Release(); err != nil {
		t.Fatalf("重复 Release 应安全返回 nil：%v", err)
	}
	if got := s.SnapshotCount(); got != 0 {
		t.Fatalf("重复释放后快照数应为 0：%d", got)
	}
}

// TestTwelveSnapshotsSpaceBounded 对应“12 个快照持续写入，
// 占用不得随写入量膨胀”：5000 个静态大值键模拟 8GB 基线数据，
// 16 个热键在 12 轮中产生 12 个交错快照，之后再进行 300 轮
// 全量热键覆盖写。精确 GC 后每键至多保留 12 个快照边界版本
// 加 1 个当前版本，占用相对活跃数据的倍数有上界且不随后续轮次增长。
func TestTwelveSnapshotsSpaceBounded(t *testing.T) {
	s := NewStore()
	const staticKeys = 5000
	const hotKeys = 16
	const snapN = 12
	const churnRounds = 300

	staticVal := bytes.Repeat([]byte("x"), 512)
	for i := 0; i < staticKeys; i++ {
		mustPut(t, s, fmt.Sprintf("key-%07d", i), staticVal)
	}
	baseLive := s.LiveBytes()
	if baseLive <= 0 {
		t.Fatal("活跃字节核算异常")
	}

	hotValue := func(gen byte, h int) []byte {
		v := make([]byte, 64)
		v[0] = gen
		for i := 1; i < len(v); i++ {
			v[i] = byte('a' + h%26)
		}
		return v
	}

	snaps := make([]*View, snapN)
	wantHot := make([][][]byte, snapN) // [snap][hot]
	for g := 0; g < snapN; g++ {
		wantHot[g] = make([][]byte, hotKeys)
		for h := 0; h < hotKeys; h++ {
			val := hotValue(byte(g), h)
			wantHot[g][h] = append([]byte(nil), val...)
			mustPut(t, s, fmt.Sprintf("hot-%03d", h), val)
		}
		v, err := s.Snapshot()
		if err != nil {
			t.Fatal(err)
		}
		snaps[g] = v
	}

	// 12 个快照都必须能读到各自轮次的热键版本（GC 不得过度回收）。
	for g, v := range snaps {
		for h := 0; h < hotKeys; h++ {
			got, err := v.Get(fmt.Sprintf("hot-%03d", h))
			if err != nil || !bytes.Equal(got, wantHot[g][h]) {
				t.Fatalf("快照 %d 热键 %d 版本被错误回收：got=%q err=%v", g, h, got, err)
			}
		}
	}

	maxVersions := int64(staticKeys + hotKeys*(snapN+1))

	// 持续写入阶段：300 轮覆盖全部热键，每轮后占用必须稳定在有界区间。
	var diskAfterFirstChurn, diskAfterLastChurn int64
	for r := 0; r < churnRounds; r++ {
		for h := 0; h < hotKeys; h++ {
			val := hotValue(byte(100+r%150), h)
			mustPut(t, s, fmt.Sprintf("hot-%03d", h), val)
		}
		if r == 0 {
			diskAfterFirstChurn = s.DiskBytes()
		}
		diskAfterLastChurn = s.DiskBytes()
		versions := s.RetainedVersions()
		if versions > maxVersions {
			t.Fatalf("第 %d 轮后保留版本数 %d 超过上界 %d（写入量在增长而保留量不应增长）",
				r, versions, maxVersions)
		}
	}

	disk := s.DiskBytes()
	live := s.LiveBytes()
	ratio := float64(disk) / float64(live)
	t.Logf("12 快照空间场景：静态活跃=%d B，结束 disk=%d B，live=%d B，ratio=%.4f；"+
		"保留版本=%d（上界 %d），首轮流式后 disk=%d，末轮 disk=%d，累计回收=%d B",
		baseLive, disk, live, ratio, s.RetainedVersions(), maxVersions,
		diskAfterFirstChurn, diskAfterLastChurn, s.ReclaimedBytes())

	if ratio > 1.10 {
		t.Fatalf("占用/活跃数据 = %.3f 超过 1.10：disk=%d live=%d（题面预算口径 12GB/8GB=1.5）",
			ratio, disk, live)
	}
	// 后续 299 轮写入不得让占用继续增长：版本链剪枝到快照边界+当前版本。
	if diskAfterLastChurn > diskAfterFirstChurn*101/100 {
		t.Fatalf("持续写入 300 轮后占用退化：首轮后=%d 末轮=%d",
			diskAfterFirstChurn, diskAfterLastChurn)
	}
	if s.ReclaimedVersions() == 0 {
		t.Fatal("GC 从未回收版本，空间约束没有生效")
	}

	// 释放全部快照并 GC：只剩每个键的当前版本，占用应回到活跃数据量。
	for _, v := range snaps {
		if err := v.Release(); err != nil {
			t.Fatal(err)
		}
	}
	if freed := s.GC(); freed < 0 {
		t.Fatalf("GC 回收字节异常：%d", freed)
	}
	if got := s.SnapshotCount(); got != 0 {
		t.Fatalf("快照释放后计数应为 0：%d", got)
	}
	if got, want := s.RetainedVersions(), int64(staticKeys+hotKeys); got != want {
		t.Fatalf("全部释放后应只剩 %d 个当前版本，实际 %d", want, got)
	}
	if s.DiskBytes() != s.LiveBytes() {
		t.Fatalf("回收后逻辑占用 %d 应等于活跃数据 %d", s.DiskBytes(), s.LiveBytes())
	}
}

// TestSnapshotCreateLatencyWithin2ms 验证快照创建耗时上限：
// 2000 键存量数据 + 4 个持续写线程抢占下，1000 次创建的 p99 不得超过
// 题面 2ms，平均耗时保持在亚毫秒级；在无 race 插桩的生产口径构建下，
// 单次最大耗时也必须满足 2ms（race 构建只用于查数据竞争，其计时被
// 插桩放大且在整机过载时偶发调度离群，故只校验 p99 并记录 max）。
func TestSnapshotCreateLatencyWithin2ms(t *testing.T) {
	s := NewStore()
	const keys = 2000
	for i := 0; i < keys; i++ {
		mustPut(t, s, fmt.Sprintf("k-%05d", i), []byte("v"))
	}

	stop := make(chan struct{})
	var wg sync.WaitGroup
	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			n := 0
			for {
				select {
				case <-stop:
					return
				default:
				}
				n++
				_, _ = s.Put(fmt.Sprintf("w%03d-%d", w, n%64), []byte("x"))
			}
		}(w)
	}

	// 预热：让锁路径、GC 剪枝与调度进入稳态，不计入样本。
	for i := 0; i < 100; i++ {
		v, err := s.Snapshot()
		if err != nil {
			t.Fatal(err)
		}
		_ = v.Release()
	}

	const n = 1000
	durs := make([]time.Duration, n)
	var total time.Duration
	for i := 0; i < n; i++ {
		start := time.Now()
		v, err := s.Snapshot()
		durs[i] = time.Since(start)
		if err != nil {
			t.Fatal(err)
		}
		total += durs[i]
		if err := v.Release(); err != nil {
			t.Fatal(err)
		}
	}
	close(stop)
	wg.Wait()

	sorted := append([]time.Duration(nil), durs...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	avg := total / n
	p99 := sorted[n*99/100]
	maxElapsed := sorted[n-1]
	overBudget := 0
	for _, d := range durs {
		if d > 2*time.Millisecond {
			overBudget++
		}
	}
	t.Logf("快照创建耗时（含并发写抢占）：N=%d avg=%v p99=%v max=%v，超 2ms 样本=%d；预算 2ms；race=%v",
		n, avg, p99, maxElapsed, overBudget, raceInstrumented)
	if p99 > 2*time.Millisecond {
		t.Fatalf("快照创建 p99 耗时 %v 超过 2ms 预算", p99)
	}
	if avg > 250*time.Microsecond {
		t.Fatalf("快照创建平均耗时 %v 偏高（期望 <250µs）", avg)
	}
	if !raceInstrumented && maxElapsed > 2*time.Millisecond {
		t.Fatalf("生产口径下快照创建最大耗时 %v 超过 2ms 预算", maxElapsed)
	}
}

// TestConcurrentSnapshotCreateReleaseCounts 验证高并发创建/释放下
// 计数精确配平、无错误、无残留版本。
func TestConcurrentSnapshotCreateReleaseCounts(t *testing.T) {
	s := NewStore()
	for i := 0; i < 100; i++ {
		mustPut(t, s, fmt.Sprintf("k%03d", i), []byte("v"))
	}

	stop := make(chan struct{})
	var writerWG sync.WaitGroup
	writerWG.Add(1)
	go func() {
		defer writerWG.Done()
		n := 0
		for {
			select {
			case <-stop:
				return
			default:
			}
			n++
			_, _ = s.Put(fmt.Sprintf("hot-%02d", n%20), []byte(fmt.Sprintf("%d", n)))
		}
	}()

	var readerWG sync.WaitGroup
	var bad atomic.Int64
	const goroutines, perG = 16, 200
	for g := 0; g < goroutines; g++ {
		readerWG.Add(1)
		go func() {
			defer readerWG.Done()
			for i := 0; i < perG; i++ {
				v, err := s.Snapshot()
				if err != nil {
					bad.Add(1)
					continue
				}
				if _, err := v.Get("k050"); err != nil {
					bad.Add(1)
				}
				if err := v.Release(); err != nil {
					bad.Add(1)
				}
			}
		}()
	}
	readerWG.Wait()
	close(stop)
	writerWG.Wait()

	if bad.Load() != 0 {
		t.Fatalf("并发快照操作出现 %d 次错误", bad.Load())
	}
	if got := s.SnapshotCount(); got != 0 {
		t.Fatalf("并发配平后存活快照应为 0：%d", got)
	}
	creates, releases := s.Manager().Counters()
	if creates != int64(goroutines*perG) {
		t.Fatalf("累计创建计数不对：%d（应 %d）", creates, goroutines*perG)
	}
	if releases != int64(goroutines*perG) {
		t.Fatalf("累计释放计数不对：%d（应 %d）", releases, goroutines*perG)
	}
	s.GC()
	// 100 个 k 键 + 20 个 hot 键，回收后每个键只剩当前版本。
	if got, want := s.RetainedVersions(), int64(120); got != want {
		t.Fatalf("并发长跑后版本残留：%d（应 %d）", got, want)
	}
}

// TestLongRunningNoDegrade 让写入者、短生命周期快照读者与 12 个
// 长挂快照同时运行 1.2 秒，期间任何视图内读都不得漂移；结束后
// 计数归零、版本数回到键数、占用回到活跃数据量（无泄漏无退化）。
func TestLongRunningNoDegrade(t *testing.T) {
	s := NewStore()
	const baseKeys = 200
	const hotKeys = 50
	for i := 0; i < baseKeys; i++ {
		mustPut(t, s, fmt.Sprintf("k-%04d", i), []byte("base"))
	}

	// 12 个长挂快照，分别钉住热键的第 g 代。
	const longN = 12
	long := make([]*View, longN)
	for g := 0; g < longN; g++ {
		for h := 0; h < hotKeys; h++ {
			mustPut(t, s, fmt.Sprintf("hot-%03d", h), []byte(fmt.Sprintf("gen-%02d", g)))
		}
		v, err := s.Snapshot()
		if err != nil {
			t.Fatal(err)
		}
		long[g] = v
	}

	stop := make(chan struct{})
	var wg sync.WaitGroup
	var bad atomic.Int64
	var keyIdx atomic.Int64

	for w := 0; w < 3; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			n := 0
			for {
				select {
				case <-stop:
					return
				default:
				}
				n++
				_, _ = s.Put(fmt.Sprintf("hot-%03d", n%hotKeys),
					[]byte(fmt.Sprintf("writer-%d-%d", w, n)))
			}
		}(w)
	}
	for r := 0; r < 6; r++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				v, err := s.Snapshot()
				if err != nil {
					bad.Add(1)
					continue
				}
				key := fmt.Sprintf("hot-%03d", keyIdx.Add(1)%hotKeys)
				first, ferr := v.Get(key)
				for i := 0; i < 4; i++ {
					got, err := v.Get(key)
					if err != nil || ferr != nil || !bytes.Equal(got, first) {
						bad.Add(1)
						break
					}
				}
				_ = v.Release()
			}
		}()
	}

	time.Sleep(1200 * time.Millisecond)
	close(stop)
	wg.Wait()

	if bad.Load() != 0 {
		t.Fatalf("长期并发运行期间出现 %d 次错误或快照内不一致", bad.Load())
	}

	// 长挂快照在整个冲刷过程后仍读得到各自钉住的世代。
	for g, v := range long {
		for h := 0; h < hotKeys; h++ {
			key := fmt.Sprintf("hot-%03d", h)
			got, err := v.Get(key)
			want := []byte(fmt.Sprintf("gen-%02d", g))
			if err != nil || !bytes.Equal(got, want) {
				t.Fatalf("长挂快照 %d 键 %s 漂移：got=%q want=%q err=%v", g, key, got, want, err)
			}
		}
	}
	for _, v := range long {
		_ = v.Release()
	}

	if got := s.SnapshotCount(); got != 0 {
		t.Fatalf("长跑后快照计数残留：%d", got)
	}
	s.GC()
	if got, want := s.RetainedVersions(), int64(baseKeys+hotKeys); got != want {
		t.Fatalf("长跑后版本未回收干净：%d（应 %d）", got, want)
	}
	if s.DiskBytes() != s.LiveBytes() {
		t.Fatalf("长跑后占用 %d 与活跃数据 %d 不一致（存在泄漏）", s.DiskBytes(), s.LiveBytes())
	}
	t.Logf("长期运行 1.2s 结束：回收版本累计=%d，回收字节累计=%d，当前 disk=%d live=%d",
		s.ReclaimedVersions(), s.ReclaimedBytes(), s.DiskBytes(), s.LiveBytes())
}
