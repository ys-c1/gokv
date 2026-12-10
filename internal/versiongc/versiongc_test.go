package versiongc

import (
	"fmt"
	"runtime"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"

	"gokv/internal/model"
)

const mb int64 = 1 << 20

func newTestStore(t *testing.T, keep int, ratio float64, limit int64) *Store {
	t.Helper()
	s, err := New(Config{Keep: keep, MinRatio: ratio, MemLimit: limit})
	if err != nil {
		t.Fatalf("建存储失败：%v", err)
	}
	return s
}

func dataOf(id int) map[string][]byte {
	return map[string][]byte{"k": []byte(strconv.Itoa(id))}
}

// 非钉住版本只保留最近 Keep 个；钉住版本不参与保留数窗口。
func TestKeepTwoNonPinned(t *testing.T) {
	s := newTestStore(t, 2, 0, 10*1024*mb)
	var ids []int
	for i := 1; i <= 6; i++ {
		id, err := s.Append(dataOf(i), 100*mb)
		if err != nil {
			t.Fatal(err)
		}
		ids = append(ids, id)
	}
	if err := s.Pin(ids[0]); err != nil { // v1 钉住
		t.Fatal(err)
	}

	// 非钉住 5 个（v2..v6），保留最近 2 个（v5,v6），候选 v2,v3,v4。
	rec, ratio := s.Reclaimable()
	if rec != 300*mb {
		t.Fatalf("候选应 300MB：%d", rec)
	}
	if ratio < 0.59 || ratio > 0.61 {
		t.Fatalf("比例口径应为 300/500=0.6：%v", ratio)
	}

	freed, err := s.GC(false)
	if err != nil || freed != 300*mb {
		t.Fatalf("应回收 300MB：freed=%d err=%v", freed, err)
	}
	got := s.IDs()
	want := []int{ids[0], ids[4], ids[5]}
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("应剩 v1(钉)/v5/v6：%v", got)
	}
	// 钉住版本永不可回收：再来一轮强制回收也不动它。
	if freed, _ := s.GC(true); freed != 0 {
		t.Fatalf("无候选时应为 0：%d", freed)
	}
	if s.Count() != 3 {
		t.Fatalf("版本数应为 3：%d", s.Count())
	}
}

// 题目场景：钉住版本占 60% 空间。比例口径必须排除钉住基线，否则永远到不了 0.5。
func TestRatioExcludesPinnedBaseline(t *testing.T) {
	s := newTestStore(t, 2, 0.5, 100*1024*mb)

	// 钉住 600MB（60%），非钉住 4×100MB，总 1000MB。
	pinned, err := s.Append(map[string][]byte{"base": make([]byte, 1)}, 600*mb)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Pin(pinned); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 4; i++ {
		if _, err := s.Append(dataOf(i), 100*mb); err != nil {
			t.Fatal(err)
		}
	}

	rec, ratio := s.Reclaimable()
	if rec != 200*mb {
		t.Fatalf("候选应为最老的 2 个非钉住，共 200MB：%d", rec)
	}
	// 正确口径：200 / 非钉住 400 = 0.5，恰好达标。
	if ratio < 0.499 || ratio > 0.501 {
		t.Fatalf("比例应为 0.5（排除钉住基线）：%v", ratio)
	}
	// 反证：若错误地以全量为分母，200/1000=0.2，门槛 0.5 永远触发不了回收。
	fullTotalRatio := float64(rec) / float64(s.MemBytes())
	if fullTotalRatio >= 0.5 {
		t.Fatalf("全量口径应低于门槛，证明口径必须排除钉住：%v", fullTotalRatio)
	}

	freed, err := s.GC(false)
	if err != nil {
		t.Fatal(err)
	}
	if freed != 200*mb {
		t.Fatalf("门槛达标应回收 200MB：%d", freed)
	}
	st := s.Stats()
	if st.Pinned != 1 || st.DiskBytes != 800*mb || st.GCRuns != 1 {
		t.Fatalf("回收后统计不对：%+v", st)
	}
}

// 可回收比例未达 0.5 时 GC 空转；达到后才回收。
func TestThresholdGate(t *testing.T) {
	s := newTestStore(t, 2, 0.5, 100*1024*mb)
	for i := 0; i < 3; i++ {
		if _, err := s.Append(dataOf(i), 100*mb); err != nil {
			t.Fatal(err)
		}
	}
	// 3 个非钉住，候选 100MB，比例 1/3 < 0.5。
	if freed, _ := s.GC(false); freed != 0 {
		t.Fatalf("未达门槛不应回收：%d", freed)
	}
	if s.Stats().GCRuns != 0 {
		t.Fatal("空转不计 GC 次数")
	}
	if _, err := s.Append(dataOf(3), 100*mb); err != nil {
		t.Fatal(err)
	}
	// 4 个非钉住，候选 200MB，比例 0.5，达标。
	if freed, _ := s.GC(false); freed != 200*mb {
		t.Fatalf("达标后应回收 200MB：%d", freed)
	}
	if s.Count() != 2 {
		t.Fatalf("应剩最近 2 个：%d", s.Count())
	}
}

// 常驻内存不超过 400MB：写入超限先强制回收，仍不足则拒绝写入且状态不变。
func TestMemLimit400MB(t *testing.T) {
	const limit = 400 * mb
	s := newTestStore(t, 2, 0.5, limit)

	// 4×100MB 恰好到顶。
	for i := 0; i < 4; i++ {
		if _, err := s.Append(dataOf(i), 100*mb); err != nil {
			t.Fatal(err)
		}
	}
	if s.MemBytes() != limit {
		t.Fatalf("应到 400MB：%d", s.MemBytes())
	}
	// 第 5 个版本：超限触发强制回收（忽略比例门槛），收掉最老 2 个后写入成功。
	id5, err := s.Append(dataOf(5), 100*mb)
	if err != nil {
		t.Fatalf("强制回收后应能写入：%v", err)
	}
	if s.MemBytes() > limit {
		t.Fatalf("常驻内存超 400MB：%d", s.MemBytes())
	}

	// 钉住一个版本（100MB 永久基线），再造满。
	if err := s.Pin(id5); err != nil {
		t.Fatal(err)
	}
	for s.MemBytes() < limit {
		if _, err := s.Append(dataOf(99), 100*mb); err != nil {
			break
		}
	}
	st0 := s.Stats()
	// 350MB 的新写入放不下：内部强制回收后仍不足，报 ErrFull。
	if _, err := s.Append(dataOf(7), 350*mb); err != model.ErrFull {
		t.Fatalf("应报 ErrFull：%v", err)
	}
	st1 := s.Stats()
	// 拒绝后版本集合不再增长；被拒写入本身绝不落地（可能先发生一次合法 GC）。
	if st1.Versions > st0.Versions {
		t.Fatalf("被拒写入不得落地：%d -> %d", st0.Versions, st1.Versions)
	}
	if st1.MemBytes > limit {
		t.Fatalf("常驻内存超 400MB：%d", st1.MemBytes)
	}
}

// 没有任何可回收空间时被拒写入，状态严格不变。
func TestRejectWithoutReclaimKeepsState(t *testing.T) {
	s := newTestStore(t, 1, 0.5, 200*mb)
	pinned, _ := s.Append(map[string][]byte{"p": {1}}, 150*mb)
	if err := s.Pin(pinned); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Append(dataOf(1), 50*mb); err != nil {
		t.Fatal(err)
	}
	// 150 钉住（永不可收）+ 50 受 keep=1 保护，无候选。
	rec, _ := s.Reclaimable()
	if rec != 0 {
		t.Fatalf("应无回收候选：%d", rec)
	}
	before := s.Stats()
	if _, err := s.Append(dataOf(2), 10*mb); err != model.ErrFull {
		t.Fatalf("应报 ErrFull：%v", err)
	}
	after := s.Stats()
	if after.Versions != before.Versions ||
		after.MemBytes != before.MemBytes ||
		after.ReclaimedTotal != before.ReclaimedTotal ||
		after.GCRuns != before.GCRuns {
		t.Fatalf("无候选时拒绝写入应严格不改状态：%+v -> %+v", before, after)
	}
}

// 钉住版本在内存压力下同样不可回收，只能让新写入失败。
func TestPinnedSurvivesMemoryPressure(t *testing.T) {
	s := newTestStore(t, 1, 0.5, 250*mb)
	pinned, err := s.Append(map[string][]byte{"x": {1}}, 200*mb)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Pin(pinned); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Append(dataOf(1), 50*mb); err != nil {
		t.Fatal(err)
	}
	// 250MB 已到顶；钉住的 200MB 不能动，keep=1 保护剩下 50MB，新写必失败。
	if _, err := s.Append(dataOf(2), 10*mb); err != model.ErrFull {
		t.Fatalf("钉住占满基线时应 ErrFull：%v", err)
	}
	view, err := s.Open(pinned)
	if err != nil {
		t.Fatalf("钉住版本必须仍可读：%v", err)
	}
	view.Close()
}

// 31GB 磁盘叙事：无回收会无限膨胀；按策略回收后磁盘有上界。
func TestGrowthBound31GB(t *testing.T) {
	// 钉住 18GB（约 60%），再追加 13 个 1GB 非钉住版本，共 31GB。
	s := newTestStore(t, 2, 0.5, 10*1024*1024*mb)
	pinned, err := s.Append(map[string][]byte{"b": {1}}, 18*1024*mb)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Pin(pinned); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 13; i++ {
		if _, err := s.Append(dataOf(i), 1024*mb); err != nil {
			t.Fatal(err)
		}
	}
	if s.MemBytes() != 31*1024*mb {
		t.Fatalf("初始应模拟到 31GB：%d", s.MemBytes())
	}
	rec, ratio := s.Reclaimable()
	// 候选 11GB / 非钉住 13GB ≈ 0.846；全量口径只有 11/31 ≈ 0.355。
	if rec != 11*1024*mb {
		t.Fatalf("候选应为 11GB：%d", rec)
	}
	if ratio < 0.5 {
		t.Fatalf("正确口径应越过 0.5 门槛：%v", ratio)
	}
	if freed, _ := s.GC(false); freed != 11*1024*mb {
		t.Fatalf("应回收 11GB")
	}

	// 长期运行：再写 100 个版本，每次写完按策略回收。
	// 门槛 0.5、keep=2 时，回收前非钉住最多积到 4 个版本（2/4=0.5 才触发），
	// 故门槛窗口峰值上界 = 钉住 18GB + 4GB；回收后稳态 = 18GB + 2GB。
	var peak int64
	for i := 0; i < 100; i++ {
		if _, err := s.Append(dataOf(i), 1024*mb); err != nil {
			t.Fatal(err)
		}
		if cur := s.MemBytes(); cur > peak {
			peak = cur
		}
		if _, err := s.GC(false); err != nil {
			t.Fatal(err)
		}
		if s.MemBytes() > 22*1024*mb {
			t.Fatalf("门槛窗口内磁盘应 ≤ 22GB：%dMB", s.MemBytes()/mb)
		}
	}
	if peak > 22*1024*mb {
		t.Fatalf("磁盘峰值应被压在 22GB 内，实际 %dMB", peak/mb)
	}
	if _, err := s.GC(true); err != nil {
		t.Fatal(err)
	}
	// 强制回收后回到稳态：钉住 18GB + 保留 2GB。
	if s.MemBytes() != 20*1024*mb {
		t.Fatalf("稳态应为 20GB：%dMB", s.MemBytes()/mb)
	}
	if s.Stats().Pinned != 1 {
		t.Fatal("钉住版本始终在")
	}
}

// 版本数到 100 这一边界上长期运行不异常：记账守恒、ID 单调、边界两侧都正常。
func TestBoundary100Versions(t *testing.T) {
	s := newTestStore(t, 2, 0.5, 100*1024*mb)
	var appended int64
	for i := 1; i <= 100; i++ {
		id, err := s.Append(dataOf(i), mb)
		if err != nil {
			t.Fatal(err)
		}
		appended += mb
		if id != i {
			t.Fatalf("ID 应单调递增：第 %d 个拿到 %d", i, id)
		}
		if _, err := s.GC(false); err != nil {
			t.Fatal(err)
		}
		// 记账守恒：现存 + 累计回收 == 累计写入。
		if s.MemBytes()+s.ReclaimedTotal() != appended {
			t.Fatalf("第 %d 版记账不守恒：%d+%d != %d",
				i, s.MemBytes(), s.ReclaimedTotal(), appended)
		}
	}
	if s.Count() != 2 {
		t.Fatalf("100 版边界应只剩 2 个：%d", s.Count())
	}
	if s.Latest() != 100 {
		t.Fatalf("边界版本 100 应存在：%d", s.Latest())
	}
	// 越过边界继续运行。
	id101, err := s.Append(dataOf(101), mb)
	if err != nil || id101 != 101 {
		t.Fatalf("越过 100 后写入异常：id=%d err=%v", id101, err)
	}
	if _, err := s.GC(true); err != nil {
		t.Fatal(err)
	}
	if s.MemBytes()+s.ReclaimedTotal() != appended+mb {
		t.Fatal("越界后记账仍须守恒")
	}
}

// 读视图持有期间版本不可回收，视图内读到的内容始终一致。
func TestViewConsistency(t *testing.T) {
	s := newTestStore(t, 1, 0.5, 10*1024*mb)
	id1, _ := s.Append(map[string][]byte{"a": []byte("v1")}, mb)
	s.Append(map[string][]byte{"a": []byte("v2")}, mb)
	s.Append(map[string][]byte{"a": []byte("v3")}, mb)

	view, err := s.Open(id1)
	if err != nil {
		t.Fatal(err)
	}
	// keep=1，v1 本应是回收候选，但视图持有它；只回收 v2，v3 受 keep 保护。
	if freed, _ := s.GC(true); freed != mb {
		t.Fatalf("视图持有期间 v1 不可回收：%d", freed)
	}
	if got, ok := view.Get("a"); !ok || string(got) != "v1" {
		t.Fatalf("视图必须读到一致的旧内容：%q %v", got, ok)
	}
	if s.Latest() == view.ID() {
		t.Fatal("视图版本不应成为最新版")
	}
	view.Close()
	// 视图关闭后 v1 恢复可回收。
	if freed, _ := s.GC(true); freed != mb {
		t.Fatalf("视图关闭后 v1 应可回收：%d", freed)
	}
	if _, err := s.Open(id1); err != model.ErrNotFound {
		t.Fatalf("版本已删，打开应 ErrNotFound：%v", err)
	}
	view.Close() // 幂等，不应 panic
}

// 并发读写下回收计数正确：全程 race 检测，结束后记账守恒、无重复 ID。
func TestConcurrentReadWriteGC(t *testing.T) {
	s := newTestStore(t, 4, 0.3, 10*1024*1024*mb)
	var appended int64
	stop := make(chan struct{})
	var writers, bg sync.WaitGroup

	// 4 个写者：版本内容与 ID 编码一致，读者无需共享 map 即可校验。
	for w := 0; w < 4; w++ {
		writers.Add(1)
		go func(w int) {
			defer writers.Done()
			for i := 0; i < 200; i++ {
				payload := map[string][]byte{"k": []byte(fmt.Sprintf("w%d-%d", w, i))}
				if _, err := s.Append(payload, 64*mb); err != nil {
					t.Errorf("写入失败：%v", err)
					return
				}
				atomic.AddInt64(&appended, 64*mb)
			}
		}(w)
	}

	// 4 个读者：打开最新版本视图，校验内容自洽、视图内多次读取一致。
	for r := 0; r < 4; r++ {
		bg.Add(1)
		go func() {
			defer bg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				id := s.Latest()
				if id == 0 {
					continue
				}
				view, err := s.Open(id)
				if err == model.ErrNotFound {
					continue // Latest 与 Open 之间被回收，属于合法竞态
				}
				if err != nil {
					t.Errorf("打开视图失败：%v", err)
					return
				}
				got, ok := view.Get("k")
				if !ok || len(got) == 0 {
					t.Errorf("视图读到空内容：id=%d ok=%v", view.ID(), ok)
				}
				if again, _ := view.Get("k"); string(again) != string(got) {
					t.Errorf("同一视图内读取不一致")
				}
				view.Close()
			}
		}()
	}

	// 1 个回收者。
	bg.Add(1)
	go func() {
		defer bg.Done()
		for {
			select {
			case <-stop:
				return
			default:
			}
			if _, err := s.GC(false); err != nil {
				t.Errorf("GC 失败：%v", err)
				return
			}
		}
	}()

	writers.Wait()
	close(stop)
	bg.Wait()

	if _, err := s.GC(true); err != nil {
		t.Fatalf("最终强制回收异常：%v", err)
	}

	// 守恒：现存字节 + 累计回收 == 累计写入。
	if s.MemBytes()+s.ReclaimedTotal() != atomic.LoadInt64(&appended) {
		t.Fatalf("回收计数错误：%d + %d != %d",
			s.MemBytes(), s.ReclaimedTotal(), appended)
	}
	// 现存字节与版本切片逐项求和一致，且 ID 无重复、有序。
	ids := s.IDs()
	seen := map[int]bool{}
	var sum int64
	for _, id := range ids {
		if seen[id] {
			t.Fatalf("重复版本 ID：%d", id)
		}
		seen[id] = true
		view, err := s.Open(id)
		if err != nil {
			t.Fatalf("现存版本应可打开：%v", err)
		}
		sum += view.ver.size
		view.Close()
	}
	if sum != s.MemBytes() {
		t.Fatalf("现存字节与版本求和不符：%d != %d", sum, s.MemBytes())
	}
	for i := 1; i < len(ids); i++ {
		if ids[i] <= ids[i-1] {
			t.Fatalf("版本 ID 应升序：%v", ids)
		}
	}
}

func TestBadConfigAndMissingVersion(t *testing.T) {
	bad := []Config{
		{Keep: 0, MinRatio: 0.5, MemLimit: mb},
		{Keep: 2, MinRatio: -0.1, MemLimit: mb},
		{Keep: 2, MinRatio: 1.1, MemLimit: mb},
		{Keep: 2, MinRatio: 0.5, MemLimit: 0},
	}
	for _, cfg := range bad {
		if _, err := New(cfg); err != model.ErrBadOption {
			t.Fatalf("非法配置应报错：%+v -> %v", cfg, err)
		}
	}
	s := newTestStore(t, 2, 0.5, 10*mb)
	if _, err := s.Append(nil, -1); err != model.ErrBadOption {
		t.Fatalf("负 size 应报错：%v", err)
	}
	if err := s.Pin(999); err != model.ErrNotFound {
		t.Fatalf("钉住缺失版本应 ErrNotFound：%v", err)
	}
	if err := s.Unpin(999); err != model.ErrNotFound {
		t.Fatalf("解钉缺失版本应 ErrNotFound：%v", err)
	}
	if _, err := s.Open(999); err != model.ErrNotFound {
		t.Fatalf("打开缺失版本应 ErrNotFound：%v", err)
	}

	// Pin/Unpin 幂等。
	id, _ := s.Append(dataOf(1), mb)
	if err := s.Pin(id); err != nil {
		t.Fatal(err)
	}
	if err := s.Pin(id); err != nil {
		t.Fatalf("重复钉住应幂等：%v", err)
	}
	if err := s.Unpin(id); err != nil {
		t.Fatal(err)
	}
	if err := s.Unpin(id); err != nil {
		t.Fatalf("重复解钉应幂等：%v", err)
	}
}

// BenchmarkSteadyState 验证长期运行下实际 Go 堆驻留远低于 400MB 上限。
func BenchmarkSteadyState(b *testing.B) {
	s, _ := New(Config{Keep: 2, MinRatio: 0.5, MemLimit: 400 * mb})
	id, _ := s.Append(map[string][]byte{"base": make([]byte, 64)}, 60*mb)
	_ = s.Pin(id)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := s.Append(dataOf(i), 10*mb); err != nil {
			b.Fatal(err)
		}
		if _, err := s.GC(false); err != nil {
			b.Fatal(err)
		}
	}
	b.StopTimer()
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	b.ReportMetric(float64(ms.HeapAlloc)/float64(mb), "HeapAlloc_MB")
	if ms.HeapAlloc > uint64(400*mb) {
		b.Fatalf("实际堆驻留超 400MB：%d", ms.HeapAlloc)
	}
}
