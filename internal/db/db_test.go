package db

import (
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	"gokv/internal/model"
)

func putN(t *testing.T, d *DB, prefix string, n int, valSize int) {
	t.Helper()
	val := make([]byte, valSize)
	for i := 0; i < n; i++ {
		if err := d.Put(fmt.Sprintf("%s%08d", prefix, i), val); err != nil {
			t.Fatalf("Put 失败: %v", err)
		}
	}
}

func dirSize(t *testing.T, dir string) int64 {
	t.Helper()
	var total int64
	ents, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range ents {
		fi, err := e.Info()
		if err != nil {
			t.Fatal(err)
		}
		total += fi.Size()
	}
	return total
}

// 崩溃（强杀）后已确认的写不得丢失：模拟方式是写入后不显式 Close，
// 直接在同一目录上重新 Open（等价于进程被杀后重启，因为每次写都已 fsync）。
func TestCrashRecoveryNoLostKeys(t *testing.T) {
	dir := t.TempDir()
	opts := Options{MemtableBytes: 1 << 20, SyncWrites: true}
	for round := 0; round < 3; round++ {
		d, err := Open(dir, opts)
		if err != nil {
			t.Fatalf("第 %d 轮 Open: %v", round, err)
		}
		putN(t, d, fmt.Sprintf("r%d-", round), 100, 64)
		// 不 Close，模拟强杀。
	}
	d, err := Open(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	for round := 0; round < 3; round++ {
		for i := 0; i < 100; i++ {
			k := fmt.Sprintf("r%d-%08d", round, i)
			if _, err := d.Get(k); err != nil {
				t.Fatalf("键 %s 写过又消失: %v", k, err)
			}
		}
	}
}

// 同一键多次覆写后，重启前后读到的历史值必须一致（永远是最新值）。
func TestConsistentValueAcrossRestarts(t *testing.T) {
	dir := t.TempDir()
	opts := Options{MemtableBytes: 1 << 20, SyncWrites: true}

	d, _ := Open(dir, opts)
	_ = d.Put("k", []byte("v1"))
	_ = d.Close()

	d, _ = Open(dir, opts)
	_ = d.Put("k", []byte("v2"))
	putN(t, d, "pad-", 3000, 512) // 触发落盘，让 v2 与 v1 分处不同 SSTable
	_ = d.Put("k", []byte("v3"))
	_ = d.Close()

	for i := 0; i < 3; i++ {
		d, _ = Open(dir, opts)
		v, err := d.Get("k")
		if err != nil || string(v) != "v3" {
			t.Fatalf("第 %d 次重启读到历史值: %q %v", i, v, err)
		}
		_ = d.Close()
	}
}

// 连续 3 次重启后计数稳定。
func TestCountStableAcrossRestarts(t *testing.T) {
	dir := t.TempDir()
	opts := Options{MemtableBytes: 1 << 20, SyncWrites: true}

	d, _ := Open(dir, opts)
	putN(t, d, "k", 5000, 32)
	for i := 0; i < 500; i++ {
		if err := d.Delete(fmt.Sprintf("k%08d", i)); err != nil {
			t.Fatal(err)
		}
	}
	want, err := d.Count()
	if err != nil {
		t.Fatal(err)
	}
	if want != 4500 {
		t.Fatalf("计数应为 4500，实为 %d", want)
	}
	_ = d.Close()

	for i := 0; i < 3; i++ {
		d, err := Open(dir, opts)
		if err != nil {
			t.Fatal(err)
		}
		got, err := d.Count()
		if err != nil {
			t.Fatal(err)
		}
		if got != want {
			t.Fatalf("第 %d 次重启计数漂移: %d != %d", i, got, want)
		}
		_ = d.Close()
	}
}

// 墓碑跨落盘、重启、压缩后依然有效，键不得复活。
func TestTombstoneAcrossFlushAndCompact(t *testing.T) {
	dir := t.TempDir()
	opts := Options{MemtableBytes: 1 << 20, SyncWrites: true}

	d, _ := Open(dir, opts)
	_ = d.Put("dead", []byte("1"))
	putN(t, d, "f1-", 3000, 512) // 触发落盘，dead 进入 SSTable
	if err := d.Delete("dead"); err != nil {
		t.Fatal(err)
	}
	putN(t, d, "f2-", 3000, 512) // 再次落盘，墓碑进入另一个 SSTable
	if _, err := d.Get("dead"); err != model.ErrNotFound {
		t.Fatalf("删除后应不存在: %v", err)
	}
	_ = d.Close()

	d, _ = Open(dir, opts)
	if _, err := d.Get("dead"); err != model.ErrNotFound {
		t.Fatalf("重启后墓碑失效，键复活")
	}
	if err := d.Compact(); err != nil {
		t.Fatal(err)
	}
	_ = d.Close()

	d, _ = Open(dir, opts)
	defer d.Close()
	if _, err := d.Get("dead"); err != model.ErrNotFound {
		t.Fatalf("压缩重启后键复活")
	}
}

// 冷启动不超过 3 秒：数据量约 100MB，且上次是被强杀（留有 WAL 待重放）。
func TestColdStartUnder3Seconds(t *testing.T) {
	dir := t.TempDir()
	opts := Options{MemtableBytes: 16 << 20, SyncWrites: false}

	d, err := Open(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	putN(t, d, "k", 100000, 1024) // ~110MB，多次落盘 + 一段 WAL 尾部
	// 不 Close，模拟强杀。

	start := time.Now()
	d2, err := Open(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	openDur := time.Since(start)
	defer d2.Close()
	if openDur > 3*time.Second {
		t.Fatalf("冷启动 %.2fs 超过 3s 上限", openDur.Seconds())
	}
	t.Logf("冷启动耗时 %v", openDur)

	// 抽查重启后数据正确。
	for _, i := range []int{0, 12345, 99999} {
		k := fmt.Sprintf("k%08d", i)
		v, err := d2.Get(k)
		if err != nil || len(v) != 1024 {
			t.Fatalf("重启后读 %s 不对: %v", k, err)
		}
	}
}

// 常驻内存不超过 300MB：写入约 128MB 数据的过程中与压缩后分别检查。
func TestResidentMemoryUnder300MB(t *testing.T) {
	dir := t.TempDir()
	opts := Options{MemtableBytes: 16 << 20, SyncWrites: false}
	d, err := Open(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()

	check := func(stage string) {
		runtime.GC()
		var ms runtime.MemStats
		runtime.ReadMemStats(&ms)
		if ms.HeapAlloc > 300<<20 {
			t.Fatalf("%s：常驻内存 %dMB 超过 300MB", stage, ms.HeapAlloc>>20)
		}
		t.Logf("%s：HeapAlloc=%dMB", stage, ms.HeapAlloc>>20)
	}

	putN(t, d, "k", 16384, 8192) // ~134MB 用户数据
	check("写入 128MB 后")
	if err := d.Compact(); err != nil {
		t.Fatal(err)
	}
	check("全量压缩后")
}

// 落盘后 WAL 必须被截断：日志体积有界，不会涨到 8GB。
func TestWALTruncatedAfterFlush(t *testing.T) {
	dir := t.TempDir()
	opts := Options{MemtableBytes: 1 << 20, SyncWrites: false}
	d, err := Open(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()

	putN(t, d, "k", 20000, 512) // ~13MB，触发约 10 次落盘

	ents, _ := os.ReadDir(dir)
	walFiles, walBytes := 0, int64(0)
	for _, e := range ents {
		if filepath.Ext(e.Name()) == ".wal" {
			fi, _ := e.Info()
			walFiles++
			walBytes += fi.Size()
		}
	}
	if walFiles > 1 {
		t.Fatalf("残留 %d 个 WAL 文件，未截断", walFiles)
	}
	if walBytes > int64(opts.MemtableBytes)*2 {
		t.Fatalf("WAL 体积 %d 超过两倍落盘阈值，未截断", walBytes)
	}
}

// 反复覆写同一批键，磁盘占用必须有界（压缩清理历史版本）。
func TestDiskBoundedUnderOverwrites(t *testing.T) {
	dir := t.TempDir()
	// 阈值调小到一批键装不下，覆写才会反复触发落盘与压缩。
	opts := Options{MemtableBytes: 128 << 10, SyncWrites: false, CompactThreshold: 4}
	d, err := Open(dir, opts)
	if err != nil {
		t.Fatal(err)
	}

	val := make([]byte, 256)
	for round := 0; round < 30; round++ {
		for i := 0; i < 2000; i++ {
			if err := d.Put(fmt.Sprintf("k%06d", i), val); err != nil {
				t.Fatal(err)
			}
		}
	}
	if err := d.Compact(); err != nil {
		t.Fatal(err)
	}
	tables, _, _ := d.Stats()
	if tables != 1 {
		t.Fatalf("全量压缩后应只剩 1 张表，实为 %d", tables)
	}
	// 存活数据约 0.5MB，总磁盘不得明显放大。
	if sz := dirSize(t, dir); sz > 8<<20 {
		t.Fatalf("磁盘占用 %d 字节失控（存活数据仅约 0.5MB）", sz)
	}
	_ = d.Close()

	// 重启后磁盘占用保持稳定。
	d2, err := Open(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer d2.Close()
	if sz := dirSize(t, dir); sz > 8<<20 {
		t.Fatalf("重启后磁盘占用 %d 字节失控", sz)
	}
}

// 撕裂的 WAL 尾部（崩溃时写了一半的记录）应被截断，有效前缀完整恢复。
func TestTornWALTailRecovered(t *testing.T) {
	dir := t.TempDir()
	opts := Options{MemtableBytes: 1 << 20, SyncWrites: true}

	d, _ := Open(dir, opts)
	putN(t, d, "k", 100, 32)
	// 模拟强杀：不 Close，直接找到 WAL 文件追加半个坏记录。
	ents, _ := os.ReadDir(dir)
	var walPath string
	for _, e := range ents {
		if filepath.Ext(e.Name()) == ".wal" {
			walPath = filepath.Join(dir, e.Name())
		}
	}
	f, err := os.OpenFile(walPath, os.O_WRONLY|os.O_APPEND, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write([]byte{0xde, 0xad, 0xbe}); err != nil { // 半个头
		t.Fatal(err)
	}
	_ = f.Close()

	d2, err := Open(dir, opts)
	if err != nil {
		t.Fatalf("撕裂尾部应被容忍: %v", err)
	}
	defer d2.Close()
	n, err := d2.Count()
	if err != nil {
		t.Fatal(err)
	}
	if n != 100 {
		t.Fatalf("有效前缀应完整恢复为 100 条，实为 %d", n)
	}
	// 恢复后新写追加在有效终点之后，不得覆盖。
	if err := d2.Put("after", []byte("x")); err != nil {
		t.Fatal(err)
	}
	_ = d2.Close()
	d3, err := Open(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer d3.Close()
	if _, err := d3.Get("after"); err != nil {
		t.Fatalf("恢复后的新写丢失: %v", err)
	}
}
