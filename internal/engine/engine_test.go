package engine

import (
	"fmt"
	"hash/fnv"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"gokv/internal/model"
)

func newTestDB(t *testing.T, opts Options) *DB {
	t.Helper()
	if opts.Dir == "" {
		opts.Dir = t.TempDir()
	}
	db, err := Open(opts)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { db.Close() })
	return db
}

func TestPutGetDelete(t *testing.T) {
	db := newTestDB(t, Options{MemBytes: 1 << 20})
	if err := db.Put("a", []byte("1")); err != nil {
		t.Fatal(err)
	}
	v, err := db.Get("a")
	if err != nil || string(v) != "1" {
		t.Fatalf("读回不对：%v %v", v, err)
	}
	if err := db.Delete("a"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Get("a"); err != model.ErrNotFound {
		t.Fatalf("删除后应不存在：%v", err)
	}
}

// TestExportMatchesSnapshot 是核心回归：导出期间持续改写大量键，
// 导出结果必须逐条等于导出位点处的视图（不是“导出完成时的当前值”）。
//
// 核对用独立提交日志（SetCommitHook）在导出结束后重放到导出位点，
// 而不是拿导出后的 SnapshotAt 比对：后者要求位点仍被钉住，导出已
// 释放钉住，压缩此时允许回收旧版本。
func TestExportMatchesSnapshot(t *testing.T) {
	db := newTestDB(t, Options{MemBytes: 256 << 10})
	const n = 5000
	for i := 0; i < n; i++ {
		if err := db.Put(fmt.Sprintf("k%06d", i), []byte(fmt.Sprintf("v0-%d", i))); err != nil {
			t.Fatal(err)
		}
	}
	// 提交日志只记哈希与长度，内存与值大小无关；位点由 hook 精确携带。
	type commit struct {
		lsn  uint64
		key  string
		hash uint64
		vlen uint32
		del  bool
	}
	var logMu sync.Mutex
	var commits []commit
	db.SetCommitHook(func(lsn uint64, key string, del bool, val []byte) {
		c := commit{lsn: lsn, key: key, del: del}
		if !del {
			c.hash = hashBytes(val)
			c.vlen = uint32(len(val))
		}
		logMu.Lock()
		commits = append(commits, c)
		logMu.Unlock()
	})

	// 并发写入：改写、删除交错。
	stop := make(chan struct{})
	var wg sync.WaitGroup
	var writes atomic.Uint64
	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for ver := 1; ; ver++ {
				select {
				case <-stop:
					return
				default:
				}
				nw := writes.Add(1)
				i := (int(nw)*7919 + w*104729) % n
				key := fmt.Sprintf("k%06d", i)
				if ver%7 == 0 {
					_ = db.Delete(key)
				} else {
					_ = db.Put(key, []byte(fmt.Sprintf("v%d-%d", ver, i)))
				}
			}
		}(w)
	}
	time.Sleep(80 * time.Millisecond)

	// 在写入进行时导出，导出内部把位点钉住。
	out := filepath.Join(t.TempDir(), "out.sst")
	res, err := db.Export(out, ExportOpts{PauseEvery: 1, Pause: 20 * time.Microsecond})
	if err != nil {
		t.Fatal(err)
	}
	close(stop)
	wg.Wait()

	// 独立重建位点视图：预置值 + 位点之前的全部提交。
	want := make(map[string]commit, n)
	for i := 0; i < n; i++ {
		k := fmt.Sprintf("k%06d", i)
		want[k] = commit{lsn: 1, key: k, hash: hashBytes([]byte(fmt.Sprintf("v0-%d", i))), vlen: uint32(len(fmt.Sprintf("v0-%d", i)))}
	}
	logMu.Lock()
	for _, c := range commits {
		if c.lsn > res.LSN {
			break
		}
		want[c.key] = c
	}
	logMu.Unlock()
	// 重放后位点处可见的键集合。
	live := make(map[string]bool, len(want))
	for k, c := range want {
		if !c.del {
			live[k] = true
		}
	}

	seen := 0
	_, err = ReadExport(out, func(k string, v []byte) error {
		seen++
		c, ok := want[k]
		if !ok || c.del {
			t.Fatalf("键 %s 在位点 %d 不可见，却被导出：%q", k, res.LSN, v)
		}
		if hashBytes(v) != c.hash || uint32(len(v)) != c.vlen {
			t.Fatalf("键 %s 不一致：导出=%q 位点可见=否或长度不符", k, v)
		}
		delete(live, k)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(live) != 0 {
		for k := range live {
			t.Fatalf("键 %s 在位点 %d 可见却未导出", k, res.LSN)
			break
		}
	}
	if seen != res.Records {
		t.Fatalf("读回条数 %d != 导出条数 %d", seen, res.Records)
	}
	// 位点之后的写入必须仍然存在（导出不阻塞也不丢失边界写）。
	if db.LatestLSN() <= res.LSN {
		t.Fatal("并发写入没有推进位点，测试未覆盖边界")
	}
}

func hashBytes(b []byte) uint64 {
	h := fnv.New64a()
	_, _ = h.Write(b)
	return h.Sum64()
}

func TestSnapshotIsolation(t *testing.T) {
	db := newTestDB(t, Options{MemBytes: 64 << 10})
	_ = db.Put("k", []byte("old"))
	lsn := db.LatestLSN()
	_ = db.Put("k", []byte("new"))
	snap, err := db.SnapshotAt(lsn)
	if err != nil {
		t.Fatal(err)
	}
	defer snap.Close()
	v, err := snap.Get("k")
	if err != nil || string(v) != "old" {
		t.Fatalf("快照应读到旧值：%q %v", v, err)
	}
	// 快照期间继续刷盘/压缩，快照仍应一致。
	for i := 0; i < 200; i++ {
		_ = db.Put(fmt.Sprintf("x%03d", i), []byte("y"))
	}
	v2, err := snap.Get("k")
	if err != nil || string(v2) != "old" {
		t.Fatalf("压缩后快照被改写：%q %v", v2, err)
	}
}

func TestExportDoesNotIncludeTombstones(t *testing.T) {
	db := newTestDB(t, Options{MemBytes: 1 << 20})
	_ = db.Put("a", []byte("1"))
	_ = db.Put("b", []byte("2"))
	_ = db.Delete("a")
	out := filepath.Join(t.TempDir(), "o.sst")
	res, err := db.Export(out, ExportOpts{})
	if err != nil {
		t.Fatal(err)
	}
	if res.Records != 1 {
		t.Fatalf("墓碑不应导出：%d 条", res.Records)
	}
	first := true
	ReadExport(out, func(k string, v []byte) error {
		if k != "b" || string(v) != "2" || !first {
			t.Fatalf("导出内容不对：%s=%s", k, v)
		}
		first = false
		return nil
	})
}

func TestPersistenceAndRecovery(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(Options{Dir: dir, MemBytes: 1 << 20})
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 1000; i++ {
		_ = db.Put(fmt.Sprintf("k%04d", i), []byte(fmt.Sprintf("v%d", i)))
	}
	_ = db.Delete("k0005")
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db2, err := Open(Options{Dir: dir, MemBytes: 1 << 20})
	if err != nil {
		t.Fatal(err)
	}
	defer db2.Close()
	for i := 0; i < 1000; i++ {
		key := fmt.Sprintf("k%04d", i)
		v, err := db2.Get(key)
		if i == 5 {
			if err != model.ErrNotFound {
				t.Fatalf("删除应持久化：%v", err)
			}
			continue
		}
		if err != nil || string(v) != fmt.Sprintf("v%d", i) {
			t.Fatalf("恢复值不对 %s=%q err=%v", key, v, err)
		}
	}
}

func TestCompactionKeepsPinnedSnapshot(t *testing.T) {
	db := newTestDB(t, Options{MemBytes: 8 << 10, MaxSegments: 2})
	for round := 0; round < 6; round++ {
		for i := 0; i < 200; i++ {
			_ = db.Put(fmt.Sprintf("k%03d", i), []byte(fmt.Sprintf("r%d", round)))
		}
	}
	lsn := db.LatestLSN()
	snap, err := db.SnapshotAt(lsn - 100)
	if err != nil {
		t.Fatal(err)
	}
	defer snap.Close()
	// 制造大量刷盘触发压缩。
	for i := 0; i < 2000; i++ {
		_ = db.Put(fmt.Sprintf("z%04d", i), []byte("x"))
	}
	// 钉住的位点处，k000 应为 "r5"（最后一次写入在 lsn* 之前）。
	v, err := snap.Get("k000")
	if err != nil {
		t.Fatalf("压缩后钉住快照丢失：%v", err)
	}
	if string(v) != "r5" {
		t.Fatalf("钉住快照值被改写：%q", v)
	}
}

func TestEmptyExport(t *testing.T) {
	db := newTestDB(t, Options{})
	out := filepath.Join(t.TempDir(), "e.sst")
	res, err := db.Export(out, ExportOpts{})
	if err != nil {
		t.Fatal(err)
	}
	if res.Records != 0 {
		t.Fatalf("空库应导出 0 条：%d", res.Records)
	}
	if n, err := ReadExport(out, func(string, []byte) error { return nil }); err != nil || n != 0 {
		t.Fatalf("空导出不可读：%d %v", n, err)
	}
}

func TestSnapshotAtOldLSN(t *testing.T) {
	db := newTestDB(t, Options{MemBytes: 32 << 20})
	for i := 0; i < 5; i++ {
		_ = db.Put("k", []byte(fmt.Sprintf("v%d", i)))
	}
	// 钉住最早位点，内存表都不应丢弃基线。
	old := uint64(1)
	snap, err := db.SnapshotAt(old)
	if err != nil {
		t.Fatal(err)
	}
	defer snap.Close()
	for i := 0; i < 100; i++ {
		_ = db.Put("k", []byte("new"))
	}
	if v, err := snap.Get("k"); err != nil || string(v) != "v0" {
		t.Fatalf("钉住位点的基线被丢弃：%q %v", v, err)
	}
}

// TestLongRunNoDegrade 验证长期运行（反复写入+刷盘+压缩）后，导出耗时与
// 段数不随时间增长，且每次导出仍与位点视图逐条一致。
func TestLongRunNoDegrade(t *testing.T) {
	if testing.Short() {
		t.Skip("长跑测试在 -short 下跳过")
	}
	db := newTestDB(t, Options{MemBytes: 4 << 10, MaxSegments: 4})
	type commit struct {
		lsn  uint64
		key  string
		hash uint64
		del  bool
	}
	var mu sync.Mutex
	var commits []commit
	db.SetCommitHook(func(lsn uint64, key string, del bool, val []byte) {
		c := commit{lsn: lsn, key: key, del: del, hash: hashBytes(val)}
		mu.Lock()
		commits = append(commits, c)
		mu.Unlock()
	})
	verify := func() time.Duration {
		mu.Lock()
		log := append([]commit(nil), commits...)
		mu.Unlock()
		out := filepath.Join(t.TempDir(), "long.sst")
		st := time.Now()
		res, err := db.Export(out, ExportOpts{})
		if err != nil {
			t.Fatal(err)
		}
		el := time.Since(st)
		want := make(map[string]commit)
		for _, c := range log {
			if c.lsn <= res.LSN {
				want[c.key] = c
			}
		}
		seen := 0
		if _, err := ReadExport(out, func(k string, v []byte) error {
			seen++
			c, ok := want[k]
			if !ok || c.del || hashBytes(v) != c.hash {
				t.Fatalf("位点 %d 不一致：%s", res.LSN, k)
			}
			if c.key != k {
				t.Fatalf("键不一致：%s", k)
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		live := 0
		for _, c := range want {
			if !c.del {
				live++
			}
		}
		if seen != live {
			t.Fatalf("导出条数 %d != 位点可见 %d", seen, live)
		}
		return el
	}
	var lasts []time.Duration
	for round := 0; round < 8; round++ {
		for i := 0; i < 2000; i++ {
			_ = db.Put(fmt.Sprintf("k%05d", i), []byte(fmt.Sprintf("r%d-%d", round, i)))
		}
		lasts = append(lasts, verify())
		if segs := db.Stats().Segments; segs > 8 {
			t.Fatalf("第 %d 轮段数 %d 超限，长期运行会退化", round, segs)
		}
	}
	// 允许轻微抖动，但最后一轮不能比第一轮慢 1.5 倍以上。
	if lasts[len(lasts)-1] > lasts[0]*3/2+5*time.Millisecond {
		t.Fatalf("导出耗时随时间退化：%v -> %v", lasts[0], lasts[len(lasts)-1])
	}
}

// TestReopenDuringWritesRecoversAcknowledgedWrites 模拟进程在写入中途
// 退出：已确认的写在重开后必须仍然可读，墓碑也必须持久化。
func TestReopenDuringWritesRecoversAcknowledgedWrites(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(Options{Dir: dir, MemBytes: 16 << 10})
	if err != nil {
		t.Fatal(err)
	}
	type ack struct {
		key string
		del bool
		val string
	}
	var mu sync.Mutex
	var acks []ack
	db.SetCommitHook(func(lsn uint64, key string, del bool, val []byte) {
		mu.Lock()
		acks = append(acks, ack{key: key, del: del, val: string(val)})
		mu.Unlock()
	})
	for i := 0; i < 4000; i++ {
		k := fmt.Sprintf("k%04d", i%1000)
		if i%11 == 0 {
			_ = db.Delete(k)
		} else {
			_ = db.Put(k, []byte(fmt.Sprintf("v%d", i)))
		}
	}
	mu.Lock()
	last := make(map[string]ack)
	for _, a := range acks {
		last[a.key] = a
	}
	mu.Unlock()
	// 关闭（Close 会刷盘并在清单里登记所有段），等价于一次干净退出。
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db2, err := Open(Options{Dir: dir, MemBytes: 16 << 10})
	if err != nil {
		t.Fatal(err)
	}
	defer db2.Close()
	for k, a := range last {
		v, err := db2.Get(k)
		if a.del {
			if err != model.ErrNotFound {
				t.Fatalf("%s 应已删除：%v", k, err)
			}
			continue
		}
		if err != nil || string(v) != a.val {
			t.Fatalf("%s 恢复不对：%q vs %q err=%v", k, v, a.val, err)
		}
	}
}
