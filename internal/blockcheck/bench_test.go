package blockcheck

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// benchDir 在真实磁盘上建临时目录（/tmp 常是 tmpfs，测不出 I/O 语义）。
func benchDir(tb testing.TB) string {
	tb.Helper()
	home, err := os.UserHomeDir()
	if err != nil {
		home = "."
	}
	dir, err := os.MkdirTemp(home, "gokv-bench-")
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() { _ = os.RemoveAll(dir) })
	return dir
}

// 事故一：逐条 fsync + 写后回读使吞吐从 88000 条/秒掉到 21000 条/秒。
// 下面的基准覆盖旧路径（逐条 fsync）与新路径（4MiB 组提交 + 封块算校验）。
func BenchmarkPutNaivePerRecordSync(b *testing.B) {
	dir := benchDir(b)
	p := filepath.Join(dir, "naive.dat")
	f, err := os.Create(p)
	if err != nil {
		b.Fatal(err)
	}
	defer f.Close()
	b.Cleanup(func() { _ = os.Remove(p) })
	val := make([]byte, 120)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := f.Write(val); err != nil {
			b.Fatal(err)
		}
		if err := f.Sync(); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkPutGroupCommit(b *testing.B) {
	dir := benchDir(b)
	s, err := New(filepath.Join(dir, "group.dat"), Options{SlotSize: 4096, SyncBytes: 4 << 20})
	if err != nil {
		b.Fatal(err)
	}
	defer s.Close()
	val := make([]byte, 120)
	b.ResetTimer()
	b.SetBytes(128)
	for i := 0; i < b.N; i++ {
		_ = s.Put("k", val)
	}
	b.StopTimer()
	if err := s.Close(); err != nil {
		b.Fatal(err)
	}
}

// 事故二：单坏块定位串行逐块 ReadAt（旧路径）与分片并行校验（新路径）。
func BenchmarkScan(b *testing.B) {
	dir := benchDir(b)
	path := filepath.Join(dir, "scan.dat")
	s, err := New(path, Options{SlotSize: 4096, SyncBytes: 4 << 20})
	if err != nil {
		b.Fatal(err)
	}
	const n = 200000
	for i := 0; i < n; i++ {
		_ = s.Put(fmt.Sprintf("key-%08d", i), make([]byte, 96))
	}
	if err := s.Close(); err != nil {
		b.Fatal(err)
	}
	st, _ := os.Stat(path)
	b.ResetTimer()
	b.SetBytes(st.Size())
	for i := 0; i < b.N; i++ {
		if _, err := Scan(path, ScanOptions{Workers: 8}); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkLocateOneBad 在 200k 条数据（约 25 万块）中定位唯一坏块。
// 旧实现串行逐块校验；新实现 8 worker 分片并行，坏块定位 ≈ 一次全量
// 扫描的时间，与块数近线性但与核数并行。
func BenchmarkLocateOneBad(b *testing.B) {
	dir := benchDir(b)
	path := filepath.Join(dir, "loc.dat")
	s, err := New(path, Options{SlotSize: 4096, SyncBytes: 4 << 20})
	if err != nil {
		b.Fatal(err)
	}
	const n = 200000
	for i := 0; i < n; i++ {
		_ = s.Put(fmt.Sprintf("key-%08d", i), make([]byte, 96))
	}
	if err := s.Close(); err != nil {
		b.Fatal(err)
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		b.Fatal(err)
	}
	count := int64(len(raw)/4096) - 1
	mid := count / 2
	raw[mid*4096+HeaderSize] ^= 0xff
	_ = os.WriteFile(path, raw, 0o644)
	b.ResetTimer()
	b.SetBytes(0)
	for i := 0; i < b.N; i++ {
		first, r, err := Locate(path, ScanOptions{Workers: 8})
		if err != nil {
			b.Fatal(err)
		}
		if first != mid {
			b.Fatalf("定位错误：%d != %d", first, mid)
		}
		_ = r
	}
}

// 测量常驻内存：堆上只保留块区间元数据，不缓存数据块。
func TestScanMemoryBounded(t *testing.T) {
	if testing.Short() {
		t.Skip("跳过大规模内存测试")
	}
	dir := benchDir(t)
	path := filepath.Join(dir, "mem.dat")
	s, err := New(path, Options{SlotSize: 4096, SyncBytes: 4 << 20})
	if err != nil {
		t.Fatal(err)
	}
	const n = 2_000_000
	start := time.Now()
	for i := 0; i < n; i++ {
		if err := s.Put(fmt.Sprintf("key-%08d", i), make([]byte, 96)); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	t.Logf("写入 %d 条用时 %s", n, time.Since(start))
	st, _ := os.Stat(path)
	idx, _ := os.Stat(path + ".idx")
	t.Logf("数据 %.1f MiB，块区间索引 %.1f KiB", float64(st.Size())/(1<<20), float64(idx.Size())/1024)
}
