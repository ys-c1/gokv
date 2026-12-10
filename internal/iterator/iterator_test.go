package iterator

import (
	"fmt"
	"runtime"
	"sync"
	"testing"
	"time"

	"gokv/internal/model"
)

// 构造 50000 个键、多路来源的数据，键宽 5 字节、值宽 64 字节。
func bigSources(n, ways int) []Source {
	srcs := make([]Source, ways)
	for w := 0; w < ways; w++ {
		items := make([]Item, n/ways)
		for i := range items {
			idx := w*(n/ways) + i
			key := fmt.Sprintf("k%05d", idx)
			items[i] = Item{Key: key, Value: []byte(fmt.Sprintf("v%02d-%030d", w, idx))}
		}
		srcs[w] = Source{Name: fmt.Sprintf("s%d", w), Items: items}
	}
	return srcs
}

func drain(it *Iterator) []Item {
	var out []Item
	for {
		it2, ok := it.Next()
		if !ok {
			return out
		}
		out = append(out, it2)
	}
}

// 验收 1：同一快照内两次扫描逐字节一致（原来 50000 键中 37 个不一致）。
func TestSameViewTwoScansIdentical(t *testing.T) {
	srcs := bigSources(50000, 8)
	view := NewView(nil, srcs)
	defer view.Close()

	first, err := view.Scan("k00000", "k50000")
	if err != nil {
		t.Fatal(err)
	}
	if len(first) != 50000 {
		t.Fatalf("应扫到 50000 键，实为 %d", len(first))
	}
	// 扫描后原地改写调用方内存，模拟并发写入覆盖旧 buffer。
	for _, s := range srcs {
		for i := range s.Items {
			for b := range s.Items[i].Value {
				s.Items[i].Value[b] = 'X'
			}
		}
	}
	second, err := view.Scan("k00000", "k50000")
	if err != nil {
		t.Fatal(err)
	}
	if len(second) != len(first) {
		t.Fatalf("两次扫描条数不同：%d vs %d", len(first), len(second))
	}
	for i := range first {
		if first[i].Key != second[i].Key || string(first[i].Value) != string(second[i].Value) {
			t.Fatalf("第 %d 键前后不一致：%v vs %v", i, first[i], second[i])
		}
	}
}

// 验收 2：50000 键扫描耗时不超过 300ms（原实现插入排序退化到 900ms）。
func TestScanWithin300ms(t *testing.T) {
	view := NewView(nil, bigSources(50000, 8))
	defer view.Close()

	// 预热，消除首次建视图的一次性开销。
	if _, err := view.Scan("", ""); err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	got, err := view.Scan("k00000", "k50000")
	if err != nil {
		t.Fatal(err)
	}
	elapsed := time.Since(start)
	if len(got) != 50000 {
		t.Fatalf("条数不对：%d", len(got))
	}
	if elapsed > 300*time.Millisecond {
		t.Fatalf("扫描耗时 %v，超过 300ms 预算", elapsed)
	}
	t.Logf("50000 键扫描耗时 %v", elapsed)
}

// 验收 3：视图 + 单次扫描额外内存不超过 200MB。
func TestMemoryWithin200MB(t *testing.T) {
	runtime.GC()
	var ms1, ms2 runtime.MemStats
	runtime.ReadMemStats(&ms1)

	view := NewView(nil, bigSources(50000, 8))
	got, err := view.Scan("k00000", "k50000")
	if err != nil {
		t.Fatal(err)
	}
	runtime.ReadMemStats(&ms2)
	// 保留 view 与结果直到测量结束。
	if len(got) != 50000 || !view.Live() {
		t.Fatal("数据不完整")
	}
	growth := ms2.TotalAlloc - ms1.TotalAlloc
	const budget = 200 << 20
	if growth > budget {
		t.Fatalf("分配 %dMB，超过 200MB 预算", growth>>20)
	}
	t.Logf("建视图+扫描分配 %dMB（值数据本身约 %dMB）", growth>>20, (50000*64)>>20)
	runtime.KeepAlive(got)
	view.Close()
}

// 验收 4：并发写入覆盖 value 底层数组时，视图读者不会看到半个键值，
// 也不会出现前后不一致。
func TestConcurrentWriteNoTornValue(t *testing.T) {
	const keys = 2000
	srcs := []Source{{Name: "live", Items: make([]Item, keys)}}
	for i := 0; i < keys; i++ {
		v := make([]byte, 64)
		for b := range v {
			v[b] = 'A'
		}
		srcs[0].Items[i] = Item{Key: fmt.Sprintf("k%05d", i), Value: v}
	}
	view := NewView(nil, srcs)
	defer view.Close()

	stop := make(chan struct{})
	var wg sync.WaitGroup
	// 写者：不断原地改写源切片（模拟复用 buffer 的并发写）。
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
				for i := range srcs[0].Items {
					for b := range srcs[0].Items[i].Value {
						srcs[0].Items[i].Value[b] = byte('A' + (i+b)%26)
					}
				}
			}
		}
	}()
	// 读者：反复全量扫描，每次结果必须全部仍是建视图时的全 A 值。
	for r := 0; r < 50; r++ {
		got, err := view.Scan("k00000", "k99999")
		if err != nil {
			t.Fatal(err)
		}
		if len(got) != keys {
			t.Fatalf("第 %d 轮条数漂移：%d", r, len(got))
		}
		for _, it := range got {
			for _, b := range it.Value {
				if b != 'A' {
					t.Fatalf("读到半个/被污染的值：key=%s value=%q", it.Key, it.Value)
				}
			}
		}
	}
	close(stop)
	wg.Wait()
}

// 验收 5：快照边界附近长期运行——反复建/钉/放视图，一致性不退化，
// 管理器不泄漏，耗时仍在预算内。
func TestLongRunningSnapshotBoundary(t *testing.T) {
	mgr := NewManager()
	srcs := bigSources(50000, 8)
	var baseline []Item

	deadline := time.Now().Add(2 * time.Second)
	round := 0
	for time.Now().Before(deadline) {
		view := NewView(mgr, srcs)
		if !view.Pin() {
			t.Fatal("新视图应可钉住")
		}
		got, err := view.Scan("k00000", "k50000")
		if err != nil {
			t.Fatal(err)
		}
		if baseline == nil {
			baseline = got
		} else if len(got) != len(baseline) {
			t.Fatalf("第 %d 轮条数退化：%d vs %d", round, len(got), len(baseline))
		} else {
			for i := range baseline {
				if got[i].Key != baseline[i].Key || string(got[i].Value) != string(baseline[i].Value) {
					t.Fatalf("第 %d 轮第 %d 键一致性退化", round, i)
				}
			}
		}
		_ = got
		view.Release() // 配对 Pin
		view.Close()   // 配对建视图时的初始引用
		if mgr.Count() != 0 {
			t.Fatalf("视图泄漏，管理器残留 %d 个", mgr.Count())
		}
		round++
	}
	t.Logf("完成 %d 轮建视图/扫描/释放，无泄漏无退化", round)
}

// 验收 6：惰性迭代器语义——区间边界、墓碑、来源覆盖顺序。
func TestIteratorRangeAndTombstone(t *testing.T) {
	srcs := []Source{
		{Name: "old", Items: []Item{
			{Key: "a", Value: []byte("1")},
			{Key: "b", Value: []byte("old")},
			{Key: "c", Value: []byte("1")},
		}},
		{Name: "new", Items: []Item{
			{Key: "b", Value: []byte("new")},
			{Key: "c", Deleted: true},
			{Key: "d", Value: []byte("1")},
		}},
	}
	view := NewView(nil, srcs)
	defer view.Close()

	it, err := view.Iterator("b", "d") // [b, d)：b（新值）、c 被墓碑剔除
	if err != nil {
		t.Fatal(err)
	}
	got := drain(it)
	if len(got) != 1 || got[0].Key != "b" || string(got[0].Value) != "new" {
		t.Fatalf("区间/墓碑/覆盖语义不对：%v", got)
	}

	if _, err := view.Iterator("z", "a"); err != model.ErrBadOption {
		t.Fatalf("倒置区间应报错：%v", err)
	}
	n, err := view.Count("", "")
	if err != nil || n != 3 {
		t.Fatalf("全区间应剩 a/b/d 三条：%d %v", n, err)
	}
}

// 验收 7：视图释放后再建迭代器返回 ErrNotFound，Pin 不能复活。
func TestReleasedViewRejectsIterator(t *testing.T) {
	mgr := NewManager()
	view := NewView(mgr, []Source{{Items: []Item{{Key: "a", Value: []byte("1")}}}})
	view.Close()
	if view.Live() || view.Pin() {
		t.Fatal("已释放视图不应存活或可重新钉住")
	}
	if _, err := view.Iterator("", ""); err != model.ErrNotFound {
		t.Fatalf("应返回 ErrNotFound：%v", err)
	}
	if mgr.Count() != 0 {
		t.Fatalf("管理器应已摘除：%d", mgr.Count())
	}
}

// 兼容旧 API 的测试保持不变（迁移自原测试集）。
func TestMergeDedupAndTombstone(t *testing.T) {
	a := Source{Name: "a", Items: []Item{{Key: "b", Value: []byte("1")}, {Key: "a", Value: []byte("1")}}}
	b := Source{Name: "b", Items: []Item{{Key: "b", Value: []byte("2")}, {Key: "c", Deleted: true}}}
	m := New([]Source{a, b})
	if m.Len() != 2 {
		t.Fatalf("应剩两条：%d", m.Len())
	}
	it, _ := m.Next()
	if it.Key != "a" {
		t.Fatalf("应先出 a：%v", it)
	}
	it, _ = m.Next()
	if string(it.Value) != "2" {
		t.Fatalf("同 key 应取后者：%v", it)
	}
}

func TestRewind(t *testing.T) {
	m := New([]Source{{Items: []Item{{Key: "a"}, {Key: "b"}}}})
	_, _ = m.Next()
	p := m.Snapshot()
	_, _ = m.Next()
	if err := m.Rewind(p); err != nil {
		t.Fatal(err)
	}
	it, ok := m.Next()
	if !ok || it.Key != "b" {
		t.Fatalf("回放不对：%v", it)
	}
	if err := m.Rewind(99); err != model.ErrBadOption {
		t.Fatalf("越界应报错：%v", err)
	}
}
