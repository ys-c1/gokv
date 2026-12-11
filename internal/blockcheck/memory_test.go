package blockcheck

import (
	"fmt"
	"runtime"
	"testing"
)

// TestResidentMemoryBound 确认 Store 的常驻结构只随块数增长，不缓存数据块。
func TestResidentMemoryBound(t *testing.T) {
	if testing.Short() {
		t.Skip("跳过大规模常驻内存测试")
	}
	dir := benchDir(t)
	path := dir + "/mem.dat"
	s, err := New(path, Options{SlotSize: 4096, SyncBytes: 4 << 20})
	if err != nil {
		t.Fatal(err)
	}
	const n = 1_000_000
	for i := 0; i < n; i++ {
		if err := s.Put(fmt.Sprintf("key-%08d", i), make([]byte, 96)); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.Flush(); err != nil {
		t.Fatal(err)
	}
	runtime.GC()
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	st := s.Stats()
	t.Logf("写入 %d 条（%d 块）：堆在用 %.1f MiB，常驻块区间 %d 条，键索引 %d 条",
		n, st.Published, float64(ms.HeapAlloc)/(1<<20), st.MetaCount, st.IndexKeys)
	if ms.HeapAlloc > 300<<20 {
		t.Fatalf("常驻堆超过 300MiB：%.1f", float64(ms.HeapAlloc)/(1<<20))
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
}
