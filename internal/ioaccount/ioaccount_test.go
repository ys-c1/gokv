package ioaccount

import (
	"math"
	"runtime"
	"sync"
	"testing"
	"unsafe"

	"gokv/internal/model"
)

func TestAmplificationFromSameSnapshot(t *testing.T) {
	m := New()
	for i := 0; i < 47; i++ {
		if err := m.RecordWrite(10, 100); err != nil {
			t.Fatal(err)
		}
	}
	for i := 0; i < 34; i++ {
		if err := m.RecordRead(20); err != nil {
			t.Fatal(err)
		}
	}
	s := m.Snapshot()
	if s.UserBytes != 470 || s.DiskWriteBytes != 4700 || s.WriteOps != 47 {
		t.Fatalf("写计数不对：%+v", s)
	}
	if s.DiskReadBytes != 680 || s.ReadOps != 34 {
		t.Fatalf("读计数不对：%+v", s)
	}
	if got := s.WriteAmplification(); math.Abs(got-10) > 1e-9 {
		t.Fatalf("写放大应为 10：%v", got)
	}
	if got := s.ReadAmplification(); math.Abs(got-20) > 1e-9 {
		t.Fatalf("读放大应为 20：%v", got)
	}
}

func TestReportedVersusMeasuredWithinTenPercent(t *testing.T) {
	m := New()
	const user = int64(1 << 20)
	if err := m.RecordWrite(user, user*47/10); err != nil {
		t.Fatal(err)
	}
	if err := m.RecordRead(user * 34 / 10); err != nil {
		t.Fatal(err)
	}

	actualWrite := user*47/10 + user/10 // 实测偏高 10% 以内
	actualRead := user * 34 / 10
	r := Check(m.Snapshot(), Measured{DiskWriteBytes: actualWrite, DiskReadBytes: actualRead}, 0)
	if !r.Pass {
		t.Fatalf("10%% 以内应通过：%+v", r)
	}
	if r.WriteDeviation > DefaultTolerance {
		t.Fatalf("写偏差越界：%v", r.WriteDeviation)
	}

	// 偏高 20% 必须判失败。
	bad := Check(m.Snapshot(), Measured{DiskWriteBytes: user * 47 / 10 * 12 / 10, DiskReadBytes: actualRead}, 0)
	if bad.Pass || bad.WriteOK {
		t.Fatalf("20%% 偏差应失败：%+v", bad)
	}
	// 显式更严的阈值同样生效。
	strict := Check(m.Snapshot(), Measured{DiskWriteBytes: actualWrite, DiskReadBytes: actualRead}, 0.01)
	if strict.Pass {
		t.Fatalf("1%% 阈值下 10%% 偏差应失败：%+v", strict)
	}
}

func TestConcurrentCountsNoLossNoDup(t *testing.T) {
	m := New()
	const goroutines, per = 32, 5000
	var wg sync.WaitGroup
	wg.Add(goroutines * 2)
	for g := 0; g < goroutines; g++ {
		go func() {
			defer wg.Done()
			for i := 0; i < per; i++ {
				if err := m.RecordWrite(8, 24); err != nil {
					t.Error(err)
					return
				}
			}
		}()
		go func() {
			defer wg.Done()
			for i := 0; i < per; i++ {
				if err := m.RecordRead(16); err != nil {
					t.Error(err)
					return
				}
			}
		}()
	}
	wg.Wait()

	want := Snap{
		UserBytes:      int64(8 * per * goroutines),
		DiskWriteBytes: int64(24 * per * goroutines),
		WriteOps:       int64(per * goroutines),
		DiskReadBytes:  int64(16 * per * goroutines),
		ReadOps:        int64(per * goroutines),
	}
	if got := m.Snapshot(); got != want {
		t.Fatalf("并发计数丢或重：\n got %+v\nwant %+v", got, want)
	}
}

func TestConcurrentSnapshotsMonotonic(t *testing.T) {
	m := New()
	var writers sync.WaitGroup
	for g := 0; g < 8; g++ {
		writers.Add(1)
		go func() {
			defer writers.Done()
			for i := 0; i < 20000; i++ {
				_ = m.RecordWrite(1, 3)
				_ = m.RecordRead(2)
			}
		}()
	}
	done := make(chan struct{})
	go func() { writers.Wait(); close(done) }()

	prev := m.Snapshot()
	for {
		select {
		case <-done:
			if !Covers(prev, m.Snapshot()) {
				t.Fatal("最终快照倒退")
			}
			return
		default:
			cur := m.Snapshot()
			if !Covers(prev, cur) {
				t.Fatalf("快照倒退：\nprev %+v\n cur %+v", prev, cur)
			}
			prev = cur
		}
	}
}

func TestDeltaAndCovers(t *testing.T) {
	a := Snap{UserBytes: 10, DiskWriteBytes: 30, WriteOps: 1}
	b := Snap{UserBytes: 25, DiskWriteBytes: 70, DiskReadBytes: 12, WriteOps: 2, ReadOps: 1}
	if d := Delta(a, b); d.UserBytes != 15 || d.DiskWriteBytes != 40 || d.DiskReadBytes != 12 || d.WriteOps != 1 {
		t.Fatalf("增量不对：%+v", d)
	}
	if !Covers(a, b) || Covers(b, a) {
		t.Fatal("覆盖关系判断错误")
	}
	// 逆序输入不产生负增量。
	if d := Delta(b, a); d.UserBytes != 0 || d.DiskWriteBytes != 0 {
		t.Fatalf("逆序应清零：%+v", d)
	}
}

func TestSaturationNoWrap(t *testing.T) {
	m := New()
	if err := m.AddUser(math.MaxInt64 - 5); err != nil {
		t.Fatal(err)
	}
	if err := m.AddUser(9); err != nil {
		t.Fatal(err)
	}
	if err := m.AddDiskWrite(math.MaxInt64 - 3); err != nil {
		t.Fatal(err)
	}
	if err := m.AddDiskWrite(7); err != nil {
		t.Fatal(err)
	}
	s := m.Snapshot()
	if s.UserBytes != math.MaxInt64 || s.DiskWriteBytes != math.MaxInt64 {
		t.Fatalf("应饱和而非回绕：%+v", s)
	}
	if !m.Saturated() {
		t.Fatal("应报告饱和")
	}
	// 饱和后再加也保持单调，且不改变饱和值。
	before := s
	_ = m.AddUser(10)
	_ = m.AddDiskWrite(10)
	if !Covers(before, m.Snapshot()) {
		t.Fatal("饱和后出现倒退")
	}
	if m.Snapshot().UserBytes != math.MaxInt64 {
		t.Fatal("饱和值被改写")
	}
}

func TestBoundaryAndInvalidInput(t *testing.T) {
	m := New()
	if s := m.Snapshot(); s != (Snap{}) {
		t.Fatalf("空计数非零：%+v", s)
	}
	if s := m.Snapshot(); s.WriteAmplification() != 0 || s.ReadAmplification() != 0 {
		t.Fatal("空快照放大倍数应为 0")
	}
	for _, call := range []func(int64) error{
		m.AddUser, m.AddDiskWrite, m.AddDiskRead, m.AddWriteOp, m.AddReadOp, m.RecordRead,
	} {
		if err := call(-1); err != model.ErrBadOption {
			t.Fatalf("负值应报错：%v", err)
		}
	}
	if err := m.RecordWrite(-1, 5); err != model.ErrBadOption {
		t.Fatal("负用户字节应报错")
	}
	if err := m.RecordWrite(5, -1); err != model.ErrBadOption {
		t.Fatal("负磁盘字节应报错")
	}
	// 非法调用不留下半条记录。
	if s := m.Snapshot(); s != (Snap{}) {
		t.Fatalf("非法调用污染计数：%+v", s)
	}
	// 零值更新合法且不改动内容。
	if err := m.AddUser(0); err != nil {
		t.Fatal(err)
	}
	if s := m.Snapshot(); s != (Snap{}) {
		t.Fatalf("零更新不应计数：%+v", s)
	}
}

func TestDeviationEdgeCases(t *testing.T) {
	if d := Deviation(0, 0); d != 0 {
		t.Fatalf("0/0 偏差应为 0：%v", d)
	}
	if d := Deviation(5, 0); !math.IsInf(d, 1) {
		t.Fatalf("实测为 0 而报告非 0 应为无穷：%v", d)
	}
	if !WithinTolerance(0, 0, DefaultTolerance) {
		t.Fatal("0/0 应在容忍内")
	}
	if WithinTolerance(5, 0, DefaultTolerance) {
		t.Fatal("实测为 0 而报告非 0 不应在容忍内")
	}
	if !WithinTolerance(9, 10, DefaultTolerance) || WithinTolerance(8, 10, DefaultTolerance) {
		t.Fatal("10% 边界判断错误")
	}
	if WithinTolerance(1, 1, -1) {
		t.Fatal("负容忍度应拒绝")
	}
	if WithinTolerance(math.NaN(), 1, DefaultTolerance) {
		t.Fatal("NaN 应拒绝")
	}
	if WithinTolerance(math.Inf(1), math.Inf(1), DefaultTolerance) {
		t.Fatal("无穷对无穷不可比，应拒绝")
	}
}

func TestOverheadBudget(t *testing.T) {
	if o := Overhead(1000, 1030); math.Abs(o-0.03) > 1e-9 {
		t.Fatalf("额外耗时应为 3%%：%v", o)
	}
	if o := Overhead(1000, 900); o != 0 {
		t.Fatalf("测量抖动应按 0：%v", o)
	}
	if o := Overhead(0, 500); o != 0 {
		t.Fatalf("无基线应按 0：%v", o)
	}
	if !WithinOverheadBudget(1000, 1050, 0.05) || WithinOverheadBudget(1000, 1051, 0.05) {
		t.Fatal("5%% 边界判断错误")
	}
	if WithinOverheadBudget(1000, 1100, -1) {
		t.Fatal("负预算应拒绝")
	}
}

func TestMemoryFootprintBudget(t *testing.T) {
	if !WithinMemoryBudget() {
		t.Fatalf("统计模块常驻 %d 字节超过 32MB", FootprintBytes())
	}
	var m Meter
	if n := FootprintBytes(); n != int64(unsafe.Sizeof(m)) {
		t.Fatalf("FootprintBytes 与实例不一致：%d", n)
	}
	// 常驻内存不随写入增长：写百万条后堆占用应保持稳定。
	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	mt := New()
	for i := 0; i < 1_000_000; i++ {
		_ = mt.RecordWrite(1, 1)
	}
	runtime.GC()
	runtime.ReadMemStats(&after)
	if growth := int64(after.HeapAlloc) - int64(before.HeapAlloc); growth > 1<<20 {
		t.Fatalf("写入后堆增长 %d 字节，统计应无分配", growth)
	}
}

func TestCheckReadMissingMeasured(t *testing.T) {
	m := New()
	if err := m.RecordRead(100); err != nil {
		t.Fatal(err)
	}
	if r := Check(m.Snapshot(), Measured{DiskReadBytes: 0}, 0); r.Pass {
		t.Fatalf("读实测缺失时不应通过：%+v", r)
	}
	// 统计与实测都为 0 时通过。
	if r := Check(Snap{}, Measured{}, 0); !r.Pass {
		t.Fatalf("全零应通过：%+v", r)
	}
}

// TestNaiveAccountingWouldFail 复现题面事故：只按用户字节推断磁盘写、
// 只按查询次数推断磁盘读，会把 4.7 倍写成 1.2 倍、3.4 倍读写成 1.0，
// 超过 10% 容忍；正确记账后才通过。
func TestNaiveAccountingWouldFail(t *testing.T) {
	// 真实磁盘写入 4700 字节，其中用户数据 1000 字节（4.7 倍）。
	const user, diskWrite = int64(1000), int64(4700)
	const readOps, diskRead = int64(100), int64(340)

	// 朴素口径：把用户字节当磁盘写、把一次请求当一字节读。
	naive := Snap{UserBytes: user, DiskWriteBytes: user, ReadOps: readOps, DiskReadBytes: readOps}
	r := Check(naive, Measured{DiskWriteBytes: diskWrite, DiskReadBytes: diskRead}, 0)
	if r.Pass {
		t.Fatalf("朴素口径应被判失败：%+v", r)
	}
	if got := naive.WriteAmplification(); got != 1 {
		t.Fatalf("朴素写放大应为 1：%v", got)
	}

	// 正确记账：偏差为 0。
	m := New()
	if err := m.RecordWrite(user, diskWrite); err != nil {
		t.Fatal(err)
	}
	if err := m.RecordRead(diskRead); err != nil {
		t.Fatal(err)
	}
	_ = m.AddReadOp(readOps - 1)
	good := Check(m.Snapshot(), Measured{DiskWriteBytes: diskWrite, DiskReadBytes: diskRead}, 0)
	if !good.Pass {
		t.Fatalf("正确记账应通过：%+v", good)
	}
	if got := m.Snapshot().WriteAmplification(); math.Abs(got-4.7) > 1e-9 {
		t.Fatalf("写放大应为 4.7：%v", got)
	}
	if got := m.Snapshot().ReadAmplification(); math.Abs(got-3.4) > 1e-9 {
		t.Fatalf("读放大应为 3.4：%v", got)
	}
}

func BenchmarkRecordWrite(b *testing.B) {
	m := New()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		_ = m.RecordWrite(64, 128)
	}
}

func BenchmarkRecordWriteParallel(b *testing.B) {
	m := New()
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			_ = m.RecordWrite(64, 128)
		}
	})
}

func BenchmarkSnapshot(b *testing.B) {
	m := New()
	_ = m.RecordWrite(9, 9)
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		_ = m.Snapshot()
	}
}
