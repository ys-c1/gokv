package engine

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"gokv/internal/model"
)

func testOptions(dir string) Options {
	o := DefaultOptions(dir)
	o.Background = false
	o.SyncWrites = true
	o.MemtableBytes = 1 << 20
	return o
}

func TestPutGetDelete(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(dir, testOptions(dir))
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Put("k1", []byte("v1")); err != nil {
		t.Fatal(err)
	}
	if v, err := db.Get("k1"); err != nil || string(v) != "v1" {
		t.Fatalf("读 k1 = %q, %v", v, err)
	}
	if err := db.Delete("k1"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Get("k1"); !errors.Is(err, model.ErrNotFound) {
		t.Fatalf("删除后应 ErrNotFound， got %v", err)
	}
	if err := db.Put("", []byte("x")); !errors.Is(err, model.ErrBadOption) {
		t.Fatalf("空键应 ErrBadOption， got %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	// 重复 Close 不应 panic（closeOnce）。
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestReopenPersistsAndSeqMonotonic(t *testing.T) {
	dir := t.TempDir()

	db, err := Open(dir, testOptions(dir))
	if err != nil {
		t.Fatal(err)
	}
	for n := 0; n < 1000; n++ {
		if err := db.Put(KeyOf(n), CanonicalValue(n, 64)); err != nil {
			t.Fatal(err)
		}
	}
	// 覆盖其中一个键为新值（序号必须单调，重开后新值不能被旧序号记录压过）。
	if err := db.Put(KeyOf(42), []byte("NEW-VALUE-AFTER-RESTART")); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	db2, err := Open(dir, testOptions(dir))
	if err != nil {
		t.Fatal(err)
	}
	for n := 0; n < 1000; n++ {
		v, gerr := db2.Get(KeyOf(n))
		if gerr != nil {
			t.Fatalf("重开后读 %s: %v", KeyOf(n), gerr)
		}
		if n == 42 {
			if string(v) != "NEW-VALUE-AFTER-RESTART" {
				t.Fatalf("覆盖值丢失/回退：%q", v)
			}
			continue
		}
		if !CheckValue(n, v, 64) {
			t.Fatalf("重开后值校验失败 n=%d", n)
		}
	}
	// 重开后再写一次并再次重开，验证序号基线来自 SST 最大序号。
	if err := db2.Put(KeyOf(42), []byte("NEW-VALUE-SECOND-RESTART")); err != nil {
		t.Fatal(err)
	}
	if err := db2.Close(); err != nil {
		t.Fatal(err)
	}
	db3, err := Open(dir, testOptions(dir))
	if err != nil {
		t.Fatal(err)
	}
	defer db3.Close()
	if v, err := db3.Get(KeyOf(42)); err != nil || string(v) != "NEW-VALUE-SECOND-RESTART" {
		t.Fatalf("二次重开后最新值错误：%q %v", v, err)
	}
}

func TestFlushCompactionAndFullReadback(t *testing.T) {
	dir := t.TempDir()
	o := testOptions(dir)
	o.SyncWrites = false
	o.MemtableBytes = 64 << 10
	o.LevelBaseBytes = 64 << 10
	o.L0Trigger = 1
	o.SwitchGap = 100 * time.Millisecond

	db, err := Open(dir, o)
	if err != nil {
		t.Fatal(err)
	}
	const total = 4000
	for batch := 0; batch < 4; batch++ {
		for i := 0; i < total/4; i++ {
			n := batch*(total/4) + i
			if err := db.Put(KeyOf(n), CanonicalValue(n, 64)); err != nil {
				t.Fatal(err)
			}
		}
		if err := db.Flush(); err != nil {
			t.Fatalf("batch %d flush: %v", batch, err)
		}
		for k := 0; k < 30; k++ {
			ok, cerr := db.CompactOnceForced()
			if cerr != nil {
				t.Fatal(cerr)
			}
			if !ok {
				break
			}
		}
	}
	if err := db.Drain(context.Background(), 30*time.Second); err != nil {
		t.Fatal(err)
	}
	m := db.Metrics()
	t.Logf("整理后 levels=%+v compactions=%d compactBytes=%d", m.Levels, m.Compactions, m.CompactBytes)
	if m.Compactions == 0 {
		t.Fatal("小数据级联应至少发生一次整理")
	}
	for n := 0; n < total; n++ {
		v, gerr := db.Get(KeyOf(n))
		if gerr != nil {
			t.Fatalf("整理后读 %s: %v", KeyOf(n), gerr)
		}
		if !CheckValue(n, v, 64) {
			t.Fatalf("整理后值不一致 n=%d", n)
		}
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	// 重开全量核对。
	db2, err := Open(dir, o)
	if err != nil {
		t.Fatal(err)
	}
	defer db2.Close()
	for n := 0; n < total; n++ {
		v, gerr := db2.Get(KeyOf(n))
		if gerr != nil {
			t.Fatalf("重开读 %s: %v", KeyOf(n), gerr)
		}
		if !CheckValue(n, v, 64) {
			t.Fatalf("重开整理后值不一致 n=%d", n)
		}
	}
}

func TestLockPreventsTwoOpeners(t *testing.T) {
	dir := t.TempDir()
	db1, err := Open(dir, testOptions(dir))
	if err != nil {
		t.Fatal(err)
	}
	defer db1.Close()
	if _, err := Open(dir, testOptions(dir)); err == nil {
		t.Fatal("同一目录第二个 Open 应因 LOCK 失败")
	}
}

func TestScanRange(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(dir, testOptions(dir))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for i := 0; i < 100; i++ {
		if err := db.Put(KeyOf(i), []byte("v")); err != nil {
			t.Fatal(err)
		}
	}
	entries, err := db.Scan(KeyOf(10), KeyOf(20)) // [k0000010, k0000020)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 10 {
		t.Fatalf("区间扫描应得 10 条， got %d", len(entries))
	}
	if entries[0].Key != KeyOf(10) || entries[9].Key != KeyOf(19) {
		t.Fatalf("扫描边界错误：%s..%s", entries[0].Key, entries[9].Key)
	}
}

func TestDataDirLayout(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(dir, testOptions(dir))
	if err != nil {
		t.Fatal(err)
	}
	db.Put("x", []byte("y"))
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	// MANIFEST 与 LOCK 必须存在。
	if _, err := os.Stat(filepath.Join(dir, "MANIFEST")); err != nil {
		t.Fatalf("MANIFEST 缺失: %v", err)
	}
	if _, err := os.Stat(filepath.Join(dir, "LOCK")); err != nil {
		t.Fatalf("LOCK 缺失: %v", err)
	}
}
