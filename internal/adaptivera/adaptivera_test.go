package adaptivera

import (
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"

	"gokv/internal/model"
)

// memDevice 是内存块设备，统计同步读次数，支持注入失败。
// 每次读返回数据的独立副本并带版本标记，配合受控并发测试验证
// 预读器永远不会把跨版本内容返回给调用方。
type memDevice struct {
	mu        sync.Mutex
	blocks    map[int][]byte
	versions  map[int]uint64
	syncReads int64 // ReadBlock 调用次数（每次代表一次真实磁盘读）
	batch     int64 // ReadAhead 调用次数
	fail      bool
}

func newMemDevice(n int) *memDevice {
	m := &memDevice{blocks: map[int][]byte{}, versions: map[int]uint64{}}
	for i := 0; i < n; i++ {
		m.blocks[i] = []byte(fmt.Sprintf("block-%04d", i))
		m.versions[i] = 0
	}
	return m
}

func (m *memDevice) ReadBlock(blockNo int) ([]byte, error) {
	atomic.AddInt64(&m.syncReads, 1)
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.fail {
		return nil, errors.New("注入 IO 失败")
	}
	v, ok := m.blocks[blockNo]
	if !ok {
		return nil, model.ErrNotFound
	}
	out := append([]byte(nil), v...)
	// 把版本编进返回数据，调用方可直接核对拿到的是哪个版本。
	return append(out, []byte(fmt.Sprintf("@%d", m.versions[blockNo]))...), nil
}

// ReadAhead 是批量接口：整批只算一次磁盘 IO（与单块逐次读相区别），
// 用于验证预读把多个逻辑读合并成更少的物理 IO。
func (m *memDevice) ReadAhead(blockNos []int) ([][]byte, error) {
	atomic.AddInt64(&m.batch, 1)
	atomic.AddInt64(&m.syncReads, 1)
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.fail {
		return nil, errors.New("注入 IO 失败")
	}
	out := make([][]byte, len(blockNos))
	for i, bn := range blockNos {
		v, ok := m.blocks[bn]
		if !ok {
			return nil, model.ErrNotFound
		}
		out[i] = append(append([]byte(nil), v...), []byte(fmt.Sprintf("@%d", m.versions[bn]))...)
	}
	return out, nil
}

// write 改块并返回新版本号；读侧用 currentVersion 核对。
func (m *memDevice) write(blockNo int, val []byte) uint64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.blocks[blockNo] = append([]byte(nil), val...)
	m.versions[blockNo]++
	return m.versions[blockNo]
}

func (m *memDevice) current(blockNo int) []byte {
	m.mu.Lock()
	defer m.mu.Unlock()
	v := m.blocks[blockNo]
	return append(append([]byte(nil), v...), []byte(fmt.Sprintf("@%d", m.versions[blockNo]))...)
}

func TestConfigValidation(t *testing.T) {
	if _, err := New(DefaultConfig(), nil); err != model.ErrBadOption {
		t.Fatalf("空设备应报错：%v", err)
	}
	bad := DefaultConfig()
	bad.MaxWindow = 0
	if _, err := New(bad, ReaderFunc(func(int) ([]byte, error) { return nil, nil })); err != model.ErrBadOption {
		t.Fatalf("非法 MaxWindow 应报错：%v", err)
	}
	bad = DefaultConfig()
	bad.BackToSeqThresh = bad.RandomThresh - 0.1
	if _, err := New(bad, ReaderFunc(func(int) ([]byte, error) { return nil, nil })); err != model.ErrBadOption {
		t.Fatalf("回切阈值低于随机阈值应报错：%v", err)
	}
	if _, err := New(DefaultConfig(), ReaderFunc(func(int) ([]byte, error) { return nil, nil })); err != nil {
		t.Fatalf("默认配置应可用：%v", err)
	}
}

// TestSequentialHitRateAndWaste：顺序扫描下命中率 ≥0.8、浪费 ≤0.2。
func TestSequentialHitRateAndWaste(t *testing.T) {
	const n = 2000
	dev := newMemDevice(n)
	cfg := DefaultConfig()
	r, err := New(cfg, dev)
	if err != nil {
		t.Fatal(err)
	}

	for i := 0; i < n; i++ {
		got, err := r.Read(i)
		if err != nil {
			t.Fatalf("读块 %d 失败：%v", i, err)
		}
		want := fmt.Sprintf("block-%04d@0", i)
		if string(got) != want {
			t.Fatalf("块 %d 数据不一致：got=%q want=%q", i, got, want)
		}
	}

	st := r.Stats()
	if st.HitRate < 0.8 {
		t.Fatalf("顺序命中率 %.3f 低于 0.8", st.HitRate)
	}
	if st.WasteRate > 0.2 {
		t.Fatalf("顺序浪费比例 %.3f 超过 0.2", st.WasteRate)
	}
	if st.Mode != ModeSequential {
		t.Fatalf("顺序扫描不应切到随机模式：%v", st.Mode)
	}
	// 窗口应已从最小值爬坡扩大。
	if st.Window <= cfg.MinWindow {
		t.Fatalf("顺序模式窗口应扩大：%v", st.Window)
	}
	// 预读把多次逻辑读合并成更少的磁盘 IO：真实磁盘读应明显小于
	// “无预读基线”（等于逻辑读数）。
	baseline := int64(n)
	if got := atomic.LoadInt64(&dev.syncReads); got >= baseline {
		t.Fatalf("预读应减少磁盘读：syncReads=%d baseline=%d", got, baseline)
	}
	if st.Hits == 0 {
		t.Fatal("顺序扫描应产生缓存命中")
	}
	t.Logf("顺序扫描：命中率=%.3f 浪费=%.3f 窗口=%d 磁盘读=%d/%d",
		st.HitRate, st.WasteRate, st.Window, dev.syncReads, n)
}

// TestRandomModeLowLatency：纯随机访问应切随机模式且不再预读，
// 每块只读一次磁盘（没有预读放大）。
func TestRandomModeLowLatency(t *testing.T) {
	const n = 300
	dev := newMemDevice(n)
	// 小缓存、大窗口更容易暴露随机下的预读浪费。
	cfg := DefaultConfig()
	cfg.CacheBlocks = 8
	cfg.MaxWindow = 16
	r, _ := New(cfg, dev)

	// 确定性伪随机序列（线性同余），块号跳跃、无连续相邻。
	seq := make([]int, n)
	seed := uint64(12345)
	for i := range seq {
		seed = seed*6364136223846793005 + 1442695040888963407
		seq[i] = int((seed >> 33) % uint64(n))
	}

	for _, bn := range seq {
		if _, err := r.Read(bn); err != nil {
			t.Fatal(err)
		}
	}

	st := r.Stats()
	if st.Mode != ModeRandom {
		t.Fatalf("随机访问应切到随机模式，实际模式=%v 命中率=%.3f", st.Mode, st.HitRate)
	}
	if st.Window != cfg.MinWindow {
		t.Fatalf("随机模式窗口应收到最小值 %d，实际 %d", cfg.MinWindow, st.Window)
	}

	// 切到随机模式后再读一批：Prefetched 不应再增长，每块最多一次磁盘读。
	before := r.Stats().Prefetched
	for i := 0; i < 100; i++ {
		seed = seed*6364136223846793005 + 1442695040888963407
		bn := int((seed >> 33) % uint64(n))
		if _, err := r.Read(bn); err != nil {
			t.Fatal(err)
		}
	}
	if after := r.Stats().Prefetched; after != before {
		t.Fatalf("随机模式不应发起预读：before=%d after=%d", before, after)
	}

	// 延迟口径：随机模式下每次逻辑读最多触发一次物理 IO（仅同步读请求块），
	// 不允许预读把 3ms 的单块读放大成 60ms 的整窗口读。
	ioBefore := atomic.LoadInt64(&dev.syncReads)
	const randomReads = 50
	for i := 0; i < randomReads; i++ {
		seed = seed*6364136223846793005 + 1442695040888963407
		bn := int((seed >> 33) % uint64(n))
		if _, err := r.Read(bn); err != nil {
			t.Fatal(err)
		}
	}
	ioUsed := atomic.LoadInt64(&dev.syncReads) - ioBefore
	if ioUsed > randomReads {
		t.Fatalf("随机读每块最多一次物理 IO，实际 %d 次 / %d 次读", ioUsed, randomReads)
	}
	t.Logf("随机访问：模式=%v 命中率=%.3f 浪费=%.3f 物理IO=%d/%d",
		st.Mode, st.HitRate, st.WasteRate, ioUsed, randomReads)
}

// TestModeRecovery：随机后恢复顺序访问，应能切回顺序模式。
func TestModeRecovery(t *testing.T) {
	const n = 600
	dev := newMemDevice(n)
	cfg := DefaultConfig()
	cfg.CacheBlocks = 8
	r, _ := New(cfg, dev)

	seed := uint64(99)
	randRead := func() int {
		seed = seed*6364136223846793005 + 1442695040888963407
		return int((seed >> 33) % uint64(n))
	}
	for i := 0; i < 300; i++ {
		if _, err := r.Read(randRead()); err != nil {
			t.Fatal(err)
		}
	}
	if r.Mode() != ModeRandom {
		t.Fatalf("前置随机阶段未进入随机模式：%v", r.Mode())
	}

	// 连续顺序读，命中率应快速回升并切回顺序。
	for i := 0; i < n; i++ {
		if _, err := r.Read(i); err != nil {
			t.Fatal(err)
		}
	}
	if r.Mode() != ModeSequential {
		st := r.Stats()
		t.Fatalf("恢复顺序后应切回顺序模式：mode=%v hit=%.3f waste=%.3f",
			r.Mode(), st.HitRate, st.WasteRate)
	}
}

// TestConsistencyAfterInvalidate：写后失效，缓存绝不返回旧版本数据。
func TestConsistencyAfterInvalidate(t *testing.T) {
	dev := newMemDevice(20)
	r, _ := New(DefaultConfig(), dev)

	// 顺序读把块 0..15 全部预读进缓存。
	for i := 0; i < 16; i++ {
		if _, err := r.Read(i); err != nil {
			t.Fatal(err)
		}
	}

	// 底层写入新值并失效块 5。
	dev.write(5, []byte("fresh-value"))
	r.Invalidate(5)

	got, err := r.Read(5)
	if err != nil {
		t.Fatal(err)
	}
	if want := "fresh-value@1"; string(got) != want {
		t.Fatalf("失效后读到旧数据：got=%q want=%q", got, want)
	}
	if st := r.Stats(); st.Invalidated == 0 {
		t.Fatal("应记录版本失效计数")
	}

	// 全量失效后所有缓存块都不能命中旧数据。
	dev.write(7, []byte("seven-v2"))
	r.Invalidate()
	got, err = r.Read(7)
	if err != nil {
		t.Fatal(err)
	}
	if want := "seven-v2@1"; string(got) != want {
		t.Fatalf("全量失效后读到旧数据：got=%q want=%q", got, want)
	}
}

// TestWasteAccountingNoDoubleCount：浪费计数 ≤ 预读计数，且每块只结算一次。
func TestWasteAccountingNoDoubleCount(t *testing.T) {
	// 极小缓存制造大量淘汰。
	dev := newMemDevice(500)
	cfg := DefaultConfig()
	cfg.CacheBlocks = 4
	cfg.MaxWindow = 8
	r, _ := New(cfg, dev)

	seed := uint64(7)
	for i := 0; i < 400; i++ {
		seed = seed*6364136223846793005 + 1442695040888963407
		bn := int((seed >> 33) % 400)
		if _, err := r.Read(bn); err != nil {
			t.Fatal(err)
		}
		// 中途穿插失效，覆盖“在途预读被失效”和“缓存块被失效”两条路径。
		if i%37 == 0 {
			r.Invalidate(bn)
		}
	}
	st := r.Stats()
	if st.Wasted > st.Prefetched {
		t.Fatalf("浪费块数 %d 不应超过预读块数 %d（存在重复计数）", st.Wasted, st.Prefetched)
	}
	if st.WasteRate < 0 || st.WasteRate > 1 {
		t.Fatalf("浪费比例越界：%v", st.WasteRate)
	}
	// 每一个预读块最终必然二选一：被访问（rwHits 口径）或被浪费（Wasted）。
	// 存活在缓存里的预读块尚未结算，因此 Wasted ≤ Prefetched，差值即可解释。
	if st.Prefetched-st.Wasted < 0 {
		t.Fatal("预读结算不平衡")
	}
}

// TestBoundaryLongRun：命中率长期压在阈值边界上，长时间运行不异常、
// 内存恒定、计数不溢出、无重复结算。
func TestBoundaryLongRun(t *testing.T) {
	const iterations = 200000
	dev := newMemDevice(64)
	cfg := DefaultConfig()
	cfg.CacheBlocks = 32
	cfg.WindowSamples = 16
	r, _ := New(cfg, dev)

	// 交替“顺序两连 + 随机一跳”，把命中率压在 0.5 附近的模式切换边界。
	seed := uint64(2026)
	for i := 0; i < iterations; i++ {
		var bn int
		if i%3 != 2 {
			bn = i % 60
		} else {
			seed = seed*6364136223846793005 + 1442695040888963407
			bn = int((seed>>33)%60) + 2
		}
		if _, err := r.Read(bn); err != nil {
			t.Fatalf("第 %d 次读失败：%v", i, err)
		}
	}

	st := r.Stats()
	if st.CacheBlocks > cfg.CacheBlocks {
		t.Fatalf("缓存块数 %d 超过容量 %d", st.CacheBlocks, cfg.CacheBlocks)
	}
	if st.Wasted > st.Prefetched {
		t.Fatalf("长期运行出现重复结算：wasted=%d prefetched=%d", st.Wasted, st.Prefetched)
	}
	if st.HitRate < 0 || st.HitRate > 1 || st.WasteRate < 0 || st.WasteRate > 1 {
		t.Fatalf("比例越界：hit=%v waste=%v", st.HitRate, st.WasteRate)
	}
	if st.Hits+st.Misses != int64(iterations) {
		t.Fatalf("命中+未命中应等于总请求数：%d+%d != %d", st.Hits, st.Misses, iterations)
	}
	t.Logf("边界长跑 %d 次：mode=%v window=%d hit=%.3f waste=%.3f cache=%d",
		iterations, st.Mode, st.Window, st.HitRate, st.WasteRate, st.CacheBlocks)
}

// TestBoundaryThresholdStability：把命中率长期压在 RandomThresh 边界附近，
// 模式与窗口可以变化，但不得出现剧烈震荡、计数泄漏或比例越界。
func TestBoundaryThresholdStability(t *testing.T) {
	const iterations = 50000
	dev := newMemDevice(128)
	cfg := DefaultConfig()
	cfg.CacheBlocks = 32
	cfg.WindowSamples = 16
	r, _ := New(cfg, dev)

	modeFlips := 0
	prevMode := r.Mode()
	// 一半请求严格顺序、一半随机跳跃，把命中率压在阈值附近。
	seed := uint64(31337)
	for i := 0; i < iterations; i++ {
		var bn int
		if i%2 == 0 {
			bn = i % 120
		} else {
			seed = seed*6364136223846793005 + 1442695040888963407
			bn = int((seed>>33)%120) + 4
		}
		if _, err := r.Read(bn); err != nil {
			t.Fatalf("第 %d 次读失败：%v", i, err)
		}
		if m := r.Mode(); m != prevMode {
			modeFlips++
			prevMode = m
		}
	}
	st := r.Stats()
	if st.CacheBlocks > cfg.CacheBlocks {
		t.Fatalf("缓存超容：%d > %d", st.CacheBlocks, cfg.CacheBlocks)
	}
	if st.Wasted > st.Prefetched {
		t.Fatalf("计数泄漏：wasted=%d prefetched=%d", st.Wasted, st.Prefetched)
	}
	if st.Hits+st.Misses != int64(iterations) {
		t.Fatalf("请求计数不平：%d+%d != %d", st.Hits, st.Misses, iterations)
	}
	// 有冷却期保护，模式切换次数应远少于迭代次数（不震荡）。
	if modeFlips > iterations/100 {
		t.Fatalf("模式震荡 %d 次，冷却期未生效", modeFlips)
	}
	t.Logf("边界稳定性：flips=%d mode=%v window=%d hit=%.3f waste=%.3f",
		modeFlips, st.Mode, st.Window, st.HitRate, st.WasteRate)
}

// TestConcurrentScans：并发扫描下命中计数正确、无数据竞争。
func TestConcurrentScans(t *testing.T) {
	const n = 300
	const workers = 8
	dev := newMemDevice(n)
	cfg := DefaultConfig()
	cfg.CacheBlocks = 64
	r, _ := New(cfg, dev)

	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(offset int) {
			defer wg.Done()
			// 每个 worker 顺序扫两遍，起点错开。
			for round := 0; round < 2; round++ {
				for i := 0; i < n; i++ {
					bn := (i + offset) % n
					got, err := r.Read(bn)
					if err != nil {
						t.Errorf("读块 %d 失败：%v", bn, err)
						return
					}
					wantPrefix := fmt.Sprintf("block-%04d@", bn)
					if len(got) < len(wantPrefix) || string(got[:len(wantPrefix)]) != wantPrefix {
						t.Errorf("块 %d 数据不一致：%q", bn, got)
						return
					}
				}
			}
		}(w * 7)
	}
	wg.Wait()

	st := r.Stats()
	total := st.Hits + st.Misses
	if total != int64(n*workers*2) {
		t.Fatalf("总请求计数不对：hits=%d misses=%d total=%d want=%d",
			st.Hits, st.Misses, total, n*workers*2)
	}
	if st.Wasted > st.Prefetched {
		t.Fatalf("并发下浪费 %d 超过预读 %d", st.Wasted, st.Prefetched)
	}
	// 8 个 worker 共享预读水位，部分预读预算被并发请求各自的同步读
	// 抢占，命中率略低于单线程 0.8 目标，但必须显著高于固定窗口的 0.3。
	if st.HitRate < 0.75 {
		t.Fatalf("并发顺序扫描命中率过低：%.3f", st.HitRate)
	}
}

// TestConcurrentInvalidateNoStaleRead：并发读与失效交错，绝不返回跨版本数据。
// 用单块串行化“写+失效”和读校验：写者通过通道把块号交给读者，
// 读者在失效完成后读取，读到的必须严格等于设备当前版本。
func TestConcurrentInvalidateNoStaleRead(t *testing.T) {
	const n = 100
	dev := newMemDevice(n)
	r, _ := New(DefaultConfig(), dev)

	// 先把块全部预读进缓存，让后续失效路径真正走到“旧副本丢弃”。
	for i := 0; i < n; i++ {
		if _, err := r.Read(i); err != nil {
			t.Fatal(err)
		}
	}

	const rounds = 2000
	written := make(chan int, 16)
	var wg sync.WaitGroup

	// 写者：改写 → 失效 → 通知读者。写与失效之间不允许读者介入，
	// 因此读者被唤醒时设备版本与预读器版本必然一致。
	wg.Add(1)
	go func() {
		defer wg.Done()
		for ver := 1; ver <= rounds; ver++ {
			bn := ver % n
			dev.write(bn, []byte(fmt.Sprintf("v%d", ver)))
			r.Invalidate(bn)
			written <- bn
		}
		close(written)
	}()

	// 读者：每次失效后读该块，必须拿到带最新版本后缀的数据。
	wg.Add(1)
	go func() {
		defer wg.Done()
		for bn := range written {
			got, err := r.Read(bn)
			if err != nil {
				t.Errorf("读失败：%v", err)
				return
			}
			want := dev.current(bn)
			if string(got) != string(want) {
				t.Errorf("块 %d 读到跨版本数据：got=%q want=%q", bn, got, want)
				return
			}
		}
	}()
	wg.Wait()

	// 再做一轮全量失效：所有旧副本必须不可见。
	dev.write(3, []byte("final"))
	r.Invalidate()
	got, err := r.Read(3)
	if err != nil {
		t.Fatal(err)
	}
	if want := dev.current(3); string(got) != string(want) {
		t.Fatalf("全量失效后读到旧数据：got=%q want=%q", got, want)
	}
}

// TestPrefetchFailureNotFatal：预读失败不影响前台读，预算按浪费结算。
func TestPrefetchFailureNotFatal(t *testing.T) {
	dev := newMemDevice(32)
	dev.fail = true
	r, _ := New(DefaultConfig(), dev)

	if _, err := r.Read(0); err == nil {
		t.Fatal("设备整体失败时前台读应透传错误")
	}

	// 仅预读目标失败、请求块成功的场景：用自定义 Reader。
	calls := int64(0)
	flaky := ReaderFunc(func(bn int) ([]byte, error) {
		if bn == 0 {
			return []byte("ok"), nil
		}
		atomic.AddInt64(&calls, 1)
		return nil, errors.New("预读目标不可用")
	})
	r2, _ := New(DefaultConfig(), flaky)
	got, err := r2.Read(0)
	if err != nil {
		t.Fatalf("前台块应可读：%v", err)
	}
	if string(got) != "ok" {
		t.Fatalf("前台数据不对：%q", got)
	}
	st := r2.Stats()
	if st.Prefetched == 0 || st.Wasted != st.Prefetched {
		t.Fatalf("失败预读应全部计浪费：prefetched=%d wasted=%d", st.Prefetched, st.Wasted)
	}
}

// TestRafterBatches：实现 Rafter 的设备走批量预读接口。
func TestRafterBatches(t *testing.T) {
	dev := newMemDevice(64)
	r, _ := New(DefaultConfig(), dev)
	for i := 0; i < 32; i++ {
		if _, err := r.Read(i); err != nil {
			t.Fatal(err)
		}
	}
	if atomic.LoadInt64(&dev.batch) == 0 {
		t.Fatal("应至少发起一次批量预读")
	}
}
