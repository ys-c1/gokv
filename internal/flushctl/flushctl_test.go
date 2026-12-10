package flushctl

import (
	"bytes"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"gokv/internal/model"
)

// newFakeClock 建假时钟；起点取真实当前时间，避免零值与 softSince 哨兵冲突。
func newFakeClock() *fakeClock {
	return &fakeClock{now: time.Now()}
}

// fakeClock 是手动推进的假时钟，推进时可通知控制器的协调 goroutine。
type fakeClock struct {
	mu     sync.Mutex
	now    time.Time
	onTick func()
}

func (f *fakeClock) Now() time.Time {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.now
}

// Advance 推进时钟并唤醒等待截止时间的协调 goroutine。
func (f *fakeClock) Advance(d time.Duration) {
	f.mu.Lock()
	f.now = f.now.Add(d)
	f.mu.Unlock()
	if f.onTick != nil {
		f.onTick()
	}
}

// recFlusher 记录落盘内容，可用 gate 控制刷盘何时完成。
type recFlusher struct {
	mu      sync.Mutex
	flushed [][]model.Entry
	gate    chan struct{} // 非 nil 时刷盘阻塞到 gate 关闭
	calls   int64
	fail    error
	store   *memStore // 非 nil 时成功刷盘的记录应用进该持久层
}

func (r *recFlusher) flush(entries []model.Entry) error {
	atomic.AddInt64(&r.calls, 1)
	if r.gate != nil {
		<-r.gate
	}
	if r.fail != nil {
		return r.fail
	}
	cp := append([]model.Entry(nil), entries...)
	r.mu.Lock()
	r.flushed = append(r.flushed, cp)
	r.mu.Unlock()
	if r.store != nil {
		r.store.apply(cp)
	}
	return nil
}

func (r *recFlusher) snapshot() [][]model.Entry {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([][]model.Entry, len(r.flushed))
	copy(out, r.flushed)
	return out
}

// memStore 是测试用持久层：按刷盘顺序应用记录，墓碑遮蔽旧值，等价于 SSTable 合并语义。
type memStore struct {
	mu      sync.Mutex
	vals    map[string][]byte
	deleted map[string]bool
}

func newMemStore() *memStore {
	return &memStore{vals: map[string][]byte{}, deleted: map[string]bool{}}
}

func (s *memStore) apply(entries []model.Entry) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, e := range entries {
		if e.Deleted {
			delete(s.vals, e.Key)
			s.deleted[e.Key] = true
			continue
		}
		s.vals[e.Key] = append([]byte(nil), e.Value...)
		delete(s.deleted, e.Key)
	}
}

func (s *memStore) Get(key string) ([]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if v, ok := s.vals[key]; ok {
		return append([]byte(nil), v...), nil
	}
	return nil, model.ErrNotFound
}

// 与生产要求同比例的缩小配置：软 64 / 硬 128 / 总上限 256。
// 默认软延迟取 1 小时：测试不主动推进时钟就不会自动冻结，
// 软延迟纪律由 TestByteDrivenNotCountDriven 显式 Advance 验证。
func testOpt(clk *fakeClock) Option {
	return Option{Soft: 64, Hard: 128, TableSize: 128, SoftDelay: time.Hour, Clock: clk}
}

// newController 装配控制器，并把假时钟推进接到控制器唤醒上。
// 若 rf 带 store，则挂为持久层，刷盘记录自动应用进去。
func newController(t *testing.T, opt Option, rf *recFlusher) *Controller {
	t.Helper()
	if rf.store != nil && opt.Store == nil {
		opt.Store = rf.store
	}
	c, err := New(opt, rf.flush)
	if err != nil {
		t.Fatal(err)
	}
	if clk, ok := opt.Clock.(*fakeClock); ok {
		clk.onTick = c.wake
	}
	return c
}

func keyFor(i int) string {
	const digits = "0123456789abcdef"
	return string([]byte{'k', digits[(i>>8)&15], digits[i&15], 'x'})
}

// putN 写入 n 条大小为 sz 的记录（key 占 4 字节）。
func putN(t *testing.T, c *Controller, n, sz int) {
	t.Helper()
	for i := 0; i < n; i++ {
		if err := c.Put(keyFor(i), make([]byte, sz-4)); err != nil {
			t.Fatalf("put %d 失败：%v", i, err)
		}
	}
}

// waitFor 轮询条件成立，模拟真实并发，避免对调度时机的硬假设。
func waitFor(t *testing.T, timeout time.Duration, cond func() bool, what string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("等待超时：%s", what)
}

// 1. 按字节记账，条数不决定触发；过软水位 1 个时间单位内必须开始刷盘。
func TestByteDrivenNotCountDriven(t *testing.T) {
	clk := newFakeClock()
	rf := &recFlusher{}
	opt := testOpt(clk)
	opt.SoftDelay = time.Second
	c := newController(t, opt, rf)
	defer c.Close()

	// 8 条 ×5 字节（4 key + 1 值）= 40 字节：条数不少，但未到软水位 64，给足时间也不刷。
	putN(t, c, 8, 5)
	clk.Advance(10 * time.Second)
	time.Sleep(20 * time.Millisecond)
	if c.FrozenCount() != 0 || c.FlushCount() != 0 {
		t.Fatal("未过软水位，无论多少条、多久都不应刷盘")
	}

	// 再写若干新 key 越过 64 字节软水位。
	for i := 100; c.Bytes() < opt.Soft; i++ {
		if err := c.Put(keyFor(i), make([]byte, 1)); err != nil {
			t.Fatal(err)
		}
	}
	if c.Bytes() < opt.Soft {
		t.Fatalf("应已越过软水位：%d", c.Bytes())
	}
	// 软延迟未到：不能提前刷。
	time.Sleep(20 * time.Millisecond)
	if c.FrozenCount() != 0 {
		t.Fatal("软延迟未到不应冻结")
	}
	// 推进 1 个时间单位：必须在“1 秒内”开始刷盘。
	clk.Advance(time.Second)
	waitFor(t, time.Second, func() bool { return c.FlushCount() == 1 }, "软延迟到期后刷盘")
}

// 2. 硬水位之前必须背压：写入线程阻塞，刷盘释放后自动放行（无需任何外部驱动）。
func TestHardWatermarkBackpressure(t *testing.T) {
	clk := newFakeClock()
	gate := make(chan struct{})
	rf := &recFlusher{gate: gate}
	opt := testOpt(clk)
	opt.SoftDelay = time.Second
	c := newController(t, opt, rf)

	// 灌满软水位并冻结：冻结表 64 字节，刷盘被 gate 挂住。
	putN(t, c, 16, 4)
	clk.Advance(time.Second)
	waitFor(t, time.Second, func() bool { return c.FrozenCount() == 1 }, "软水位冻结")

	// 再写 64 字节：活跃表 64 + 冻结 64 = 128，恰在硬水位上。
	putN(t, c, 16, 4)
	if c.Bytes() != 128 {
		t.Fatalf("应停在硬水位：%d", c.Bytes())
	}

	done := make(chan error, 1)
	go func() { done <- c.Put("zzz1", []byte("v")) }() // 5 字节，越过硬水位
	select {
	case <-done:
		t.Fatal("过硬水位必须背压，写入应阻塞")
	case <-time.After(50 * time.Millisecond):
	}

	close(gate) // 放行刷盘，冻结表释放 64 字节，协调/刷盘 goroutine 自动放行写入
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("刷盘放行后写入应成功：%v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("刷盘完成后背压未解除")
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
}

// 3. 任何时刻总占用不得超过 硬水位 + 单表上限（对应生产的 256MB）。
func TestMemoryCeiling(t *testing.T) {
	clk := newFakeClock()
	gate := make(chan struct{})
	var first int64
	rf := &recFlusher{gate: gate}
	flusher := func(e []model.Entry) error {
		if atomic.SwapInt64(&first, 1) == 0 {
			return rf.flush(e) // 第一次刷盘被 gate 挂住，强制背压真实生效
		}
		return rf.flush(e)
	}
	opt := testOpt(clk)
	// 软延迟设 0：放行后系统靠内部协调持续刷盘，不依赖假时钟推进。
	opt.SoftDelay = 0
	c, err := New(opt, flusher)
	if err != nil {
		t.Fatal(err)
	}
	clk.onTick = c.wake

	var wg sync.WaitGroup
	stop := make(chan struct{})
	for w := 0; w < 8; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			i := 0
			for {
				select {
				case <-stop:
					return
				default:
				}
				_ = c.Put(keyFor(id*10000+i), []byte("0123456789ab")) // 16 字节
				i++
			}
		}(w)
	}

	time.Sleep(100 * time.Millisecond) // 让背压真正生效
	ceiling := opt.Hard + int64(opt.TableSize)
	if got := c.Bytes(); got > ceiling {
		t.Fatalf("背压期间总占用 %d 超过上限 %d", got, ceiling)
	}
	close(gate) // 放行第一次刷盘，之后 flusher 不再阻塞，系统自行持续刷盘
	time.Sleep(100 * time.Millisecond)
	if c.MaxObserved() > ceiling {
		t.Fatalf("放行后历史峰值 %d 超过上限 %d", c.MaxObserved(), ceiling)
	}
	close(stop)
	wg.Wait()
	if c.MaxObserved() > ceiling {
		t.Fatalf("历史峰值 %d 超过上限 %d", c.MaxObserved(), ceiling)
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
}

// 4. 背压放开后内存不失控回弹：持续写也只能贴着硬水位走。
func TestNoReboundAfterRelease(t *testing.T) {
	clk := newFakeClock()
	gate := make(chan struct{})
	rf := &recFlusher{gate: gate}
	opt := testOpt(clk)
	opt.SoftDelay = time.Second
	c := newController(t, opt, rf)

	// 灌满硬水位：先冻结 64 字节（被 gate 挂住），活跃表再写 64 字节。
	putN(t, c, 16, 4)
	clk.Advance(time.Second)
	waitFor(t, time.Second, func() bool { return c.FrozenCount() == 1 }, "冻结")
	putN(t, c, 16, 4)
	if c.Bytes() != opt.Hard {
		t.Fatalf("应停在硬水位：%d", c.Bytes())
	}

	writerDone := make(chan struct{})
	go func() {
		defer close(writerDone)
		for i := 0; i < 300; i++ {
			if err := c.Put(keyFor(9000+i), make([]byte, 12)); err != nil {
				return
			}
		}
	}()

	time.Sleep(50 * time.Millisecond) // 写入者已被背压挂起
	close(gate)                       // 放开刷盘：复现“背压放开”瞬间

	ceiling := opt.Hard + int64(opt.TableSize)
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		clk.Advance(time.Second) // 驱动后续软延迟到期
		if c.MaxObserved() > ceiling {
			t.Fatalf("回弹失控：峰值 %d > %d", c.MaxObserved(), ceiling)
		}
		time.Sleep(2 * time.Millisecond)
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	<-writerDone
}

// 5. 读一致性：刷盘前后、墓碑、覆盖写、跨冻结表都读对。
func TestReadConsistency(t *testing.T) {
	clk := newFakeClock()
	rf := &recFlusher{store: newMemStore()}
	opt := testOpt(clk)
	opt.SoftDelay = time.Second
	c := newController(t, opt, rf)
	defer c.Close()

	putN(t, c, 16, 4) // 64 字节
	clk.Advance(time.Second)
	waitFor(t, time.Second, func() bool { return c.FlushCount() == 1 }, "第一张表落盘")

	if err := c.Put(keyFor(0), []byte("new-value")); err != nil { // 覆盖旧值
		t.Fatal(err)
	}
	if err := c.Delete(keyFor(1)); err != nil { // 对已落盘的 key 写墓碑
		t.Fatal(err)
	}
	if !c.FlushNow() { // 第二张表未到软水位，显式刷盘
		t.Fatal("FlushNow 应冻结非空活跃表")
	}
	waitFor(t, time.Second, func() bool { return c.FlushCount() == 2 }, "第二张表落盘")

	if v, err := c.Get(keyFor(0)); err != nil || string(v) != "new-value" {
		t.Fatalf("覆盖写读错：%q %v", v, err)
	}
	if _, err := c.Get(keyFor(1)); err != model.ErrNotFound {
		t.Fatalf("墓碑不能复活：%v", err)
	}
	if _, err := c.Get("nope"); err != model.ErrNotFound {
		t.Fatalf("不存在的 key 应 ErrNotFound：%v", err)
	}

	// 落盘内容必须包含墓碑，SSTable 重放才不会让删除复活。
	var foundTomb bool
	for _, batch := range rf.snapshot() {
		for _, e := range batch {
			if e.Key == keyFor(1) && e.Deleted {
				foundTomb = true
			}
		}
	}
	if !foundTomb {
		t.Fatal("刷盘记录缺少墓碑标记")
	}
}

// 6. 并发写入下水位计数正确（配合 -race），无漏记重记。
func TestConcurrentAccounting(t *testing.T) {
	clk := newFakeClock()
	rf := &recFlusher{}
	opt := testOpt(clk)
	opt.SoftDelay = 0 // 内部协调 goroutine 自驱刷盘
	c := newController(t, opt, rf)
	defer c.Close()

	const writers = 8
	const perWriter = 500
	var wg sync.WaitGroup
	for w := 0; w < writers; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < perWriter; i++ {
				if err := c.Put(keyFor(id*perWriter+i), []byte("0123456789ab")); err != nil {
					t.Error(err)
					return
				}
			}
		}(w)
	}
	wg.Wait()

	waitFor(t, 2*time.Second, func() bool { return c.FrozenCount() == 0 }, "全部刷完")
	if c.Bytes() < 0 || c.MaxObserved() <= 0 {
		t.Fatalf("水位计数异常：used=%d peak=%d", c.Bytes(), c.MaxObserved())
	}
	if c.FlushCount() == 0 {
		t.Fatal("高并发写入应触发多次刷盘")
	}
	ceiling := opt.Hard + int64(opt.TableSize)
	if c.MaxObserved() > ceiling {
		t.Fatalf("并发峰值 %d 超上限 %d", c.MaxObserved(), ceiling)
	}
}

// 7. 水位边界上长期运行：反复在软/硬水位附近震荡，计数始终闭合。
func TestLongRunAtBoundaries(t *testing.T) {
	clk := newFakeClock()
	rf := &recFlusher{}
	opt := testOpt(clk)
	opt.SoftDelay = 0
	c := newController(t, opt, rf)
	defer c.Close()

	ceiling := opt.Hard + int64(opt.TableSize)
	for round := 0; round < 200; round++ {
		// 每轮写 16 条（64 字节），软延迟 0 自动冻结刷盘。
		putN(t, c, 16, 4)
		if c.Bytes() > ceiling {
			t.Fatalf("第 %d 轮超限：%d", round, c.Bytes())
		}
		// 覆盖写：字节先减旧值再加新值，不能把计数顶穿。
		for i := 0; i < 16; i++ {
			if err := c.Put(keyFor(i), make([]byte, 20)); err != nil {
				t.Fatalf("覆盖写失败：%v", err)
			}
		}
		if c.Bytes() > ceiling {
			t.Fatalf("第 %d 轮覆盖后超限：%d", round, c.Bytes())
		}
	}
	waitFor(t, 2*time.Second, func() bool { return c.FrozenCount() == 0 }, "收尾刷盘")
	if c.MaxObserved() > ceiling {
		t.Fatalf("长期运行峰值 %d 超上限 %d", c.MaxObserved(), ceiling)
	}
	if c.FlushCount() < 10 {
		t.Fatalf("长期运行应持续刷盘，实际 %d 次", c.FlushCount())
	}
}

// 8. SoftDelay=0 时过软水位立即冻结（生产“1 秒内”要求的最严格形态）。
func TestZeroDelayImmediateFlush(t *testing.T) {
	clk := newFakeClock()
	rf := &recFlusher{}
	opt := testOpt(clk)
	opt.SoftDelay = 0
	c := newController(t, opt, rf)
	defer c.Close()

	putN(t, c, 16, 4) // 恰 64 字节，SoftDelay=0 时写入路径上立即冻结并很快刷完
	waitFor(t, time.Second, func() bool { return c.FlushCount() == 1 }, "立即刷盘")
	// 全部 16 条都在第一批刷盘记录里，说明越过软水位的当次写入就触发了冻结。
	if total := len(rf.snapshot()[0]); total != 16 {
		t.Fatalf("应一次性冻结 16 条，实际 %d", total)
	}
}

// 9. 刷盘失败必须上抛，不能静默丢数据后继续接纳写入。
func TestFlushErrorPropagates(t *testing.T) {
	clk := newFakeClock()
	boom := errors.New("disk gone")
	rf := &recFlusher{fail: boom}
	opt := testOpt(clk)
	opt.SoftDelay = time.Second
	c := newController(t, opt, rf)
	putN(t, c, 16, 4)
	clk.Advance(time.Second)
	waitFor(t, time.Second, func() bool { return atomic.LoadInt64(&rf.calls) > 0 }, "刷盘被调用")
	time.Sleep(20 * time.Millisecond) // 等错误写回控制器
	if err := c.Put("x123", []byte("v")); !errors.Is(err, boom) {
		t.Fatalf("刷盘错误应上抛到写入路径：%v", err)
	}
	if err := c.Close(); !errors.Is(err, boom) {
		t.Fatalf("Close 应返回刷盘错误：%v", err)
	}
}

// 10. 非法配置与超大记录拒绝。
func TestInvalidOptionsAndOversizeRecord(t *testing.T) {
	newC := func(o Option) error {
		_, err := New(o, func([]model.Entry) error { return nil })
		return err
	}
	base := testOpt(newFakeClock())
	bad := base
	bad.Soft = 0
	if !errors.Is(newC(bad), model.ErrBadOption) {
		t.Fatal("软水位非法应报错")
	}
	bad = base
	bad.Soft, bad.Hard = 128, 64
	if !errors.Is(newC(bad), model.ErrBadOption) {
		t.Fatal("软硬水位反转应报错")
	}
	bad = base
	bad.TableSize = int(bad.Soft) - 1
	if !errors.Is(newC(bad), model.ErrBadOption) {
		t.Fatal("单表上限小于软水位应报错")
	}
	if _, err := New(base, nil); !errors.Is(err, model.ErrBadOption) {
		t.Fatal("flusher 为 nil 应报错")
	}

	rf := &recFlusher{}
	c := newController(t, base, rf)
	defer c.Close()
	// 单条 257 字节 > 硬 128 + 单表 128 = 256，永远放不下。
	if err := c.Put("k00x", make([]byte, 253)); !errors.Is(err, model.ErrBadOption) {
		t.Fatalf("超大记录应拒绝：%v", err)
	}
	if err := c.Put("", []byte("v")); !errors.Is(err, model.ErrBadOption) {
		t.Fatalf("空 key 应报错：%v", err)
	}
}

// 11. 墓碑字节计入占用：删除也受水位约束，刷盘后正确归还。
func TestTombstoneAccounting(t *testing.T) {
	clk := newFakeClock()
	rf := &recFlusher{}
	c := newController(t, testOpt(clk), rf)
	defer c.Close()

	before := c.Bytes()
	if err := c.Delete("k00x"); err != nil { // 4 字节墓碑
		t.Fatal(err)
	}
	if c.Bytes() != before+4 {
		t.Fatalf("墓碑应计入字节：%d", c.Bytes())
	}
	if _, err := c.Get("k00x"); !errors.Is(err, model.ErrNotFound) {
		t.Fatalf("墓碑应遮蔽读取：%v", err)
	}
	// 同 key 再写值，墓碑清除且字节按值重算。
	if err := c.Put("k00x", []byte("ab")); err != nil {
		t.Fatal(err)
	}
	if c.Bytes() != 6 {
		t.Fatalf("覆盖墓碑后字节应为 6：%d", c.Bytes())
	}
}

// 12. Close 保证所有冻结表落盘，落盘内容按键有序且完整。
func TestCloseDrainsFrozenTables(t *testing.T) {
	clk := newFakeClock()
	rf := &recFlusher{}
	opt := testOpt(clk)
	opt.SoftDelay = 0
	c := newController(t, opt, rf)
	putN(t, c, 48, 4) // 192 字节，跨多张内存表
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	total := 0
	for _, batch := range rf.snapshot() {
		total += len(batch)
		for i := 1; i < len(batch); i++ {
			if bytes.Compare([]byte(batch[i-1].Key), []byte(batch[i].Key)) >= 0 {
				t.Fatal("刷盘内容必须按键有序")
			}
		}
	}
	if total < 48 {
		t.Fatalf("Close 应刷完所有记录，仅落盘 %d 条", total)
	}
}

// 13. 未到软水位的活跃表在 Close 时也必须落盘，优雅关闭不丢数据。
func TestCloseFlushesActiveTable(t *testing.T) {
	clk := newFakeClock()
	rf := &recFlusher{}
	c := newController(t, testOpt(clk), rf) // 软延迟 1 小时，不会自动冻结
	putN(t, c, 4, 5)                        // 仅 20 字节，远低于软水位
	if c.FlushCount() != 0 {
		t.Fatal("未到软水位不应自动刷盘")
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	batches := rf.snapshot()
	if len(batches) != 1 || len(batches[0]) != 4 {
		t.Fatalf("Close 应把活跃表 4 条全部落盘，实际 %+v", batches)
	}
}
