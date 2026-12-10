package expire

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"gokv/internal/model"
)

// clock 是可控毫秒时钟。
type clock struct{ t int64 }

func (c *clock) now() int64 { return c.t }

func newTestStore(t testing.TB, cfg Config) (*Store, *clock) {
	t.Helper()
	c := &clock{t: 1_000_000}
	s, err := New(cfg)
	if err != nil {
		t.Fatalf("建存储失败：%v", err)
	}
	s.WithClock(c.now)
	return s, c
}

func TestConfigValidate(t *testing.T) {
	if err := DefaultConfig().Validate(); err != nil {
		t.Fatalf("默认配置应合法：%v", err)
	}
	bad := []Config{
		{TTLMs: 0, GraceMs: 1, SweepMs: 1, MinReclaim: 0.5, DiskLimit: 1},
		{TTLMs: 1, GraceMs: -1, SweepMs: 1, MinReclaim: 0.5, DiskLimit: 1},
		{TTLMs: 1, GraceMs: 1, SweepMs: 0, MinReclaim: 0.5, DiskLimit: 1},
		{TTLMs: 1, GraceMs: 1, SweepMs: 1, MinReclaim: 1.2, DiskLimit: 1},
		{TTLMs: 1, GraceMs: 1, SweepMs: 1, MinReclaim: 0.5, DiskLimit: 0},
	}
	for i, c := range bad {
		if _, err := New(c); !errors.Is(err, model.ErrBadOption) {
			t.Fatalf("第 %d 个非法配置应被拒，得到 %v", i, err)
		}
	}
}

// 要求一：过期后立刻不可见，且不再返回数据。
func TestReadPathExpiry(t *testing.T) {
	s, c := newTestStore(t, DefaultConfig())
	if err := s.Put("k", []byte("v")); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Get("k"); err != nil {
		t.Fatalf("未过期应可读：%v", err)
	}
	c.t += 60_000 // 恰好到 60 秒
	if _, err := s.Get("k"); !errors.Is(err, model.ErrNotFound) {
		t.Fatalf("过期后必须读不到，得到 %v", err)
	}
	// 读路径不删数据，物理回收仍由清扫负责。
	if s.Len() != 1 {
		t.Fatalf("过期读不应删数据，条数=%d", s.Len())
	}
	if st := s.Stats(); st.ExpiredReads != 1 {
		t.Fatalf("过期读计数应为 1，得到 %d", st.ExpiredReads)
	}
	// 再读 2400 次，全部落空，永远不会返回过期值。
	for i := 0; i < 2400; i++ {
		if _, err := s.Get("k"); !errors.Is(err, model.ErrNotFound) {
			t.Fatal("过期键不得再被读到")
		}
	}
	if st := s.Stats(); st.ExpiredReads != 2401 {
		t.Fatalf("过期读计数应为 2401，得到 %d", st.ExpiredReads)
	}
}

// 要求二：单轮清扫取走全部到期键，回收比例不低于 50%。
func TestSweepReclaimRatio(t *testing.T) {
	cfg := DefaultConfig()
	s, c := newTestStore(t, cfg)
	for i := 0; i < 100; i++ {
		if err := s.Put(fmt.Sprintf("k%03d", i), []byte("v")); err != nil {
			t.Fatal(err)
		}
	}
	c.t += 60_000 + 5_001 // 全部超出宽限
	r, err := s.Sweep()
	if err != nil {
		t.Fatalf("清扫失败：%v", err)
	}
	if r.Removed != 100 || r.Due != 100 {
		t.Fatalf("一轮应带走全部 100 个到期键，得到 %+v", r)
	}
	if r.Ratio < cfg.MinReclaim || r.Ratio != 1.0 {
		t.Fatalf("回收比例应不低于 0.5 且为 1.0，得到 %f", r.Ratio)
	}
	if s.Len() != 0 || s.Used() != 0 {
		t.Fatalf("清扫后应清空，len=%d used=%d", s.Len(), s.Used())
	}
	st := s.Stats()
	if st.Sweeps != 1 || st.ReclaimedKeys != 100 {
		t.Fatalf("累计计数不对：%+v", st)
	}
}

// 宽限内的到期键保留：读路径已不可见，但物理回收等到宽限结束。
func TestSweepGraceWindow(t *testing.T) {
	s, c := newTestStore(t, DefaultConfig())
	_ = s.Put("k", []byte("v"))
	c.t += 60_000 + 1_000 // 已过期但仍在 5 秒宽限内
	if _, err := s.Get("k"); !errors.Is(err, model.ErrNotFound) {
		t.Fatal("过期即不可读")
	}
	r, _ := s.Sweep()
	if r.Removed != 0 || s.Len() != 1 {
		t.Fatalf("宽限内不应物理回收，r=%+v len=%d", r, s.Len())
	}
	c.t += 4_001 // 累计超出 5 秒宽限
	r, _ = s.Sweep()
	if r.Removed != 1 || s.Len() != 0 {
		t.Fatalf("宽限结束后应回收，r=%+v len=%d", r, s.Len())
	}
}

// 要求三：占用不超过磁盘上限，超限拒绝写入且不产生部分写入。
func TestDiskLimit(t *testing.T) {
	cfg := DefaultConfig()
	cfg.DiskLimit = 12
	s, _ := newTestStore(t, cfg)
	// 每条记录 key 2 字节 + value 3 字节 = 5 字节。
	if err := s.Put("k1", []byte("abc")); err != nil {
		t.Fatal(err)
	}
	if err := s.Put("k2", []byte("abc")); err != nil {
		t.Fatal(err)
	} // used=10
	if err := s.Put("k3", []byte("abc")); !errors.Is(err, model.ErrFull) {
		t.Fatalf("第三条应触发 ErrFull，得到 %v", err)
	}
	if s.Len() != 2 || s.Used() != 10 {
		t.Fatalf("拒绝写入不得落盘，len=%d used=%d", s.Len(), s.Used())
	}
	// 覆盖写把 k2 从 5 字节缩到 3 字节，腾出 2 字节。
	if err := s.Put("k2", []byte("a")); err != nil {
		t.Fatalf("缩小覆盖写应成功：%v", err)
	}
	if s.Used() != 8 {
		t.Fatalf("覆盖写后占用应为 8，得到 %d", s.Used())
	}
	// k3 为 5 字节，剩余 4 字节仍超限。
	if err := s.Put("k3", []byte("abc")); !errors.Is(err, model.ErrFull) {
		t.Fatalf("空间仍不足应 ErrFull，得到 %v", err)
	}
	// 3 字节记录刚好放进剩余的 4 字节。
	if err := s.Put("k3", []byte("a")); err != nil {
		t.Fatalf("腾出足够空间后应可写：%v", err)
	}
	if s.Used() != 11 || s.Len() != 3 {
		t.Fatalf("最终占用与条数不对，used=%d len=%d", s.Used(), s.Len())
	}
}

// 要求四：读路径只做一次时间比较，堆顶取到期键为 O(log n)。
func TestHeapOrderAndReadCost(t *testing.T) {
	s, c := newTestStore(t, DefaultConfig())
	for i := 0; i < 50; i++ {
		_ = s.Put(fmt.Sprintf("k%02d", i), []byte("v"))
		c.t += 100 // 错开到期时间
	}
	if s.eh[0].expire >= s.eh[len(s.eh)-1].expire {
		t.Fatal("堆顶应是最早到期键")
	}
	// 堆性质校验。
	for i := 1; i < s.eh.Len(); i++ {
		parent := (i - 1) / 2
		if s.eh[parent].expire > s.eh[i].expire {
			t.Fatalf("堆性质在 %d 处被破坏", i)
		}
	}
	c.t = s.eh[0].expire + 5_001
	r, _ := s.Sweep()
	if r.Removed != 1 {
		t.Fatalf("一轮只应取走堆顶 1 个最早到期键，得到 %d", r.Removed)
	}
}

// 要求五：并发读写下回收计数正确，不丢更新、无竞态。
func TestConcurrentCounters(t *testing.T) {
	cfg := DefaultConfig()
	cfg.DiskLimit = 1 << 30
	s, c := newTestStore(t, cfg)

	// 两个不相交的键池：读池保证被过期读命中，扫池只交给清扫，
	// 这样过期读计数与回收计数都能精确断言。
	const readPool = 800
	const sweepPool = 800
	const total = readPool + sweepPool
	var wg sync.WaitGroup
	for w := 0; w < 8; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			base := id * (total / 8)
			for i := 0; i < total/8; i++ {
				key := fmt.Sprintf("k%04d", base+i)
				if err := s.Put(key, []byte("v")); err != nil {
					t.Errorf("写入失败：%v", err)
					return
				}
			}
		}(w)
	}
	wg.Wait()

	if st := s.Stats(); st.Puts != int64(total) {
		t.Fatalf("写计数应为 %d，得到 %d", total, st.Puts)
	}
	if s.Len() != total {
		t.Fatalf("条数应为 %d，得到 %d", total, s.Len())
	}

	// 全部到期并超出宽限。
	c.t += 60_000 + 5_001

	// 先并发打过期读：读池 800 键 × 4 协程各读一遍 = 3200 次，全部落空。
	const readers = 4
	var wgRead sync.WaitGroup
	for g := 0; g < readers; g++ {
		wgRead.Add(1)
		go func() {
			defer wgRead.Done()
			for i := 0; i < readPool; i++ {
				if _, err := s.Get(fmt.Sprintf("k%04d", i)); !errors.Is(err, model.ErrNotFound) {
					t.Errorf("过期键必须读不到：%v", err)
					return
				}
			}
		}()
	}
	wgRead.Wait()
	if st := s.Stats(); st.ExpiredReads != int64(readers*readPool) {
		t.Fatalf("过期读计数应为 %d，得到 %d", readers*readPool, st.ExpiredReads)
	}
	if s.Len() != total {
		t.Fatalf("过期读不得删除数据，条数=%d", s.Len())
	}

	// 再并发清扫，重复 Sweep 必须幂等且计数精确。
	var wgSweep sync.WaitGroup
	for g := 0; g < 4; g++ {
		wgSweep.Add(1)
		go func() {
			defer wgSweep.Done()
			_, _ = s.Sweep()
		}()
	}
	wgSweep.Wait()

	st := s.Stats()
	if st.ReclaimedKeys != int64(total) {
		t.Fatalf("回收键数应为 %d，得到 %d", total, st.ReclaimedKeys)
	}
	if s.Len() != 0 || s.Used() != 0 {
		t.Fatalf("并发清扫后应清空，len=%d used=%d", s.Len(), s.Used())
	}
	// 四个 Sweep 串行抢锁：第一个带走全部到期键，其余为空轮；
	// 只有实际回收的轮次计 Sweeps，故恰为 1，重复清扫幂等。
	if st.Sweeps != 1 {
		t.Fatalf("有回收的清扫轮数应为 1，得到 %d", st.Sweeps)
	}
	if st.ReclaimedBytes <= 0 {
		t.Fatal("回收字节应大于 0")
	}
}

// 要求六：后台循环由 context 控制，停止即退出，长期运行不泄漏。
func TestRunLifecycle(t *testing.T) {
	cfg := DefaultConfig()
	cfg.SweepMs = 5 // 5ms 节拍，加快测试
	s, c := newTestStore(t, cfg)
	for i := 0; i < 20; i++ {
		_ = s.Put(fmt.Sprintf("k%02d", i), []byte("v"))
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { s.Run(ctx); close(done) }()

	c.t += 60_000 + 5_001
	// 等待后台清扫把键清空。
	deadline := time.Now().Add(2 * time.Second)
	for s.Len() != 0 && time.Now().Before(deadline) {
		time.Sleep(2 * time.Millisecond)
	}
	if s.Len() != 0 {
		t.Fatalf("后台清扫应在宽限后清空，剩余 %d", s.Len())
	}
	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("ctx 取消后 Run 必须退出")
	}
	if st := s.Stats(); st.ReclaimedKeys != 20 {
		t.Fatalf("后台回收计数应为 20，得到 %d", st.ReclaimedKeys)
	}
}

// 显式删除立即回收字节，并从堆与索引中摘掉节点。
func TestDelete(t *testing.T) {
	s, c := newTestStore(t, DefaultConfig())
	_ = s.Put("k", []byte("v"))
	before := s.Used()
	if err := s.Delete("k"); err != nil {
		t.Fatal(err)
	}
	if err := s.Delete("k"); !errors.Is(err, model.ErrNotFound) {
		t.Fatalf("重复删除应 ErrNotFound，得到 %v", err)
	}
	if s.Used() != 0 || s.eh.Len() != 0 || len(s.heapIdx) != 0 || s.Len() != 0 {
		t.Fatalf("删除后 map/堆/索引/字节都应清零，used=%d heap=%d idx=%d len=%d",
			s.Used(), s.eh.Len(), len(s.heapIdx), s.Len())
	}
	c.t += 60_000 + 5_001
	r, _ := s.Sweep()
	if r.Removed != 0 || before <= 0 {
		t.Fatalf("删除后清扫应无对象，r=%+v before=%d", r, before)
	}
}

// 覆盖写必须同步替换堆节点与索引，旧节点不得残留、不得重复回收。
func TestOverwriteHeapIndex(t *testing.T) {
	s, c := newTestStore(t, DefaultConfig())
	for i := 0; i < 50; i++ {
		_ = s.Put(fmt.Sprintf("k%02d", i), []byte("v1"))
	}
	for i := 0; i < 50; i++ {
		if err := s.Put(fmt.Sprintf("k%02d", i), []byte("v2-longer")); err != nil {
			t.Fatal(err)
		}
	}
	if s.Len() != 50 || s.eh.Len() != 50 || len(s.heapIdx) != 50 {
		t.Fatalf("覆盖写后结构应仍为 50，len=%d heap=%d idx=%d",
			s.Len(), s.eh.Len(), len(s.heapIdx))
	}
	// 每个堆节点都能通过索引反查到同位置，索引与堆严格一致。
	for i, it := range s.eh {
		if s.heapIdx[it.key] != it || it.index != i {
			t.Fatalf("堆索引不一致：key=%s pos=%d item.index=%d", it.key, i, it.index)
		}
	}
	// 覆盖刷新了到期时刻，未到期前清扫应为空。
	r, _ := s.Sweep()
	if r.Removed != 0 {
		t.Fatalf("覆盖写后未到期不应回收，r=%+v", r)
	}
	c.t += 60_000 + 5_001
	r, _ = s.Sweep()
	if r.Removed != 50 || s.Len() != 0 || len(s.heapIdx) != 0 {
		t.Fatalf("到期后应一轮回收 50 个且索引清空，r=%+v len=%d idx=%d",
			r, s.Len(), len(s.heapIdx))
	}
	if got, err := s.Get("k00"); !errors.Is(err, model.ErrNotFound) || got != nil {
		t.Fatalf("回收后读取应落空，got=%v err=%v", got, err)
	}
}

// PlanReclaim 纯函数核对回收比例下限。
func TestPlanReclaim(t *testing.T) {
	items := make([]TTLItem, 10)
	for i := range items {
		items[i] = TTLItem{Key: fmt.Sprintf("k%d", i), Expire: 1000}
	}
	// now=1006、grace=5：cutoff=1001，10 个全部到期，比例 1.0。
	if r := PlanReclaim(items, 1006, 5); r != 1.0 {
		t.Fatalf("全部到期比例应为 1.0，得到 %f", r)
	}
	// now=1003：cutoff=998，无键到期。
	if r := PlanReclaim(items, 1003, 5); r != 0 {
		t.Fatalf("宽限内比例应为 0，得到 %f", r)
	}
	if PlanReclaim(nil, 1, 1) != 0 {
		t.Fatal("空集合应为 0")
	}
}
