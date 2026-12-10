package db

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"gokv/internal/model"
)

func openTestDB(t *testing.T, opt Options) *DB {
	t.Helper()
	d, err := Open(filepath.Join(t.TempDir(), "db"), opt)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = d.Close() })
	return d
}

func TestPutGetDeleteReopen(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "db")
	d, err := Open(dir, Options{MemTableBytes: 4096, MaxBytes: 1 << 20})
	if err != nil {
		t.Fatal(err)
	}
	const n = 500 // 远超 memtable 容量，强制多次 flush
	want := map[string]string{}
	for i := 0; i < n; i++ {
		k := fmt.Sprintf("key-%05d", i)
		v := fmt.Sprintf("val-%05d", i)
		if err := d.Put(k, []byte(v)); err != nil {
			t.Fatalf("写入 %s 失败：%v", k, err)
		}
		want[k] = v
	}
	// 删除一部分，验证墓碑跨 SST 生效。
	for i := 0; i < n; i += 10 {
		k := fmt.Sprintf("key-%05d", i)
		if err := d.Delete(k); err != nil {
			t.Fatal(err)
		}
		delete(want, k)
	}
	stBeforeClose := d.Stats()
	if stBeforeClose.FlushCount == 0 {
		t.Fatal("应发生过 flush")
	}
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}

	d2, err := Open(dir, Options{MemTableBytes: 4096, MaxBytes: 1 << 20})
	if err != nil {
		t.Fatal(err)
	}
	for k, v := range want {
		got, err := d2.Get(k)
		if err != nil || string(got) != v {
			t.Fatalf("重启后 %s 读回不对：%q err=%v", k, got, err)
		}
	}
	for i := 0; i < n; i += 10 {
		k := fmt.Sprintf("key-%05d", i)
		if _, err := d2.Get(k); !errors.Is(err, model.ErrNotFound) {
			t.Fatalf("删除的 %s 重启后应不存在：%v", k, err)
		}
	}
	if err := d2.Close(); err != nil {
		t.Fatal(err)
	}

	// 再开一次，结果保持稳定（WAL 修复/重放开销路径）。
	d3, err := Open(dir, Options{MemTableBytes: 4096, MaxBytes: 1 << 20})
	if err != nil {
		t.Fatal(err)
	}
	if len(want) > 0 {
		for k, v := range want {
			got, err := d3.Get(k)
			if err != nil || string(got) != v {
				t.Fatalf("二次重启后 %s 不一致：%v", k, err)
			}
		}
	}
	_ = d3.Close()
}

func TestQuotaAllOrNothing(t *testing.T) {
	// 极小配额：约能容纳几十条小记录。
	d := openTestDB(t, Options{MemTableBytes: 2048, MaxBytes: 20_000})
	var ok, fail int
	var lastErr error
	seen := map[string]bool{}
	for i := 0; i < 400; i++ {
		k := fmt.Sprintf("q-%04d", i)
		err := d.Put(k, []byte(strings.Repeat("x", 64)))
		if err != nil {
			fail++
			lastErr = err
			if !errors.Is(err, model.ErrNoSpace) {
				t.Fatalf("配额错误必须是 ErrNoSpace，实际：%v", err)
			}
			continue
		}
		ok++
		seen[k] = true
	}
	if fail == 0 {
		t.Fatal("小配额下必须出现明确失败")
	}
	// 所有返回成功的键必须可读、值完整。
	for k := range seen {
		v, err := d.Get(k)
		if err != nil {
			t.Fatalf("成功写入的 %s 不可读：%v", k, err)
		}
		if len(v) != 64 {
			t.Fatalf("%s 值长度不对：%d", k, len(v))
		}
	}
	// 磁盘占用受硬配额约束（允许一个 SST 的元数据误差余量）。
	st := d.Stats()
	if st.OnDiskBytes > st.MaxBytes+flushHeadroom {
		t.Fatalf("占用 %d 突破配额 %d 加余量", st.OnDiskBytes, st.MaxBytes)
	}
	if !errors.Is(lastErr, model.ErrNoSpace) {
		t.Fatalf("最后一次错误码不一致：%v", lastErr)
	}
	// NoSpace 计数与失败次数一致，错误码全程稳定。
	if st.NoSpace != st.WriteFail || st.WriteOK != int64(ok) {
		t.Fatalf("计数不一致：%+v ok=%d fail=%d", st, ok, fail)
	}
}

func TestOverwriteReclaimsAndNoDegrade(t *testing.T) {
	// 1% 边界模型：配额极小，但工作集固定（同 key 反复覆写+删除重建）。
	// 压缩回收墓碑与旧版本后，写入应持续成功、行为不退化。
	d := openTestDB(t, Options{MemTableBytes: 1024, MaxBytes: 16_000})
	keys := make([]string, 8)
	for i := range keys {
		keys[i] = fmt.Sprintf("w-%d", i)
	}
	rounds := 60
	for r := 0; r < rounds; r++ {
		for i, k := range keys {
			v := fmt.Sprintf("r%d-v%d-yyyy", r, i)
			if err := d.Put(k, []byte(v)); err != nil {
				t.Fatalf("第 %d 轮覆写 %s 失败（压缩未回收空间）：%v", r, k, err)
			}
		}
		if r%4 == 3 && r != rounds-1 {
			// 周期性删除，但不在最后一轮删除，保证收尾时工作集是活值。
			for _, k := range keys {
				if err := d.Delete(k); err != nil {
					t.Fatal(err)
				}
			}
		}
	}
	st := d.Stats()
	if st.WriteFail != 0 {
		t.Fatalf("固定工作集覆写不应失败：%+v", st)
	}
	if st.CompactCount == 0 {
		t.Fatal("应触发压缩回收")
	}
	// 最新一轮的值校验（所有键均为活值）。
	for i, k := range keys {
		got, err := d.Get(k)
		want := fmt.Sprintf("r%d-v%d-yyyy", rounds-1, i)
		if err != nil || string(got) != want {
			t.Fatalf("%s 最终值不对：%q err=%v", k, got, err)
		}
	}
}

func TestReopenAfterNoSpaceKeepsConfirmedWrites(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "db")
	d, err := Open(dir, Options{MemTableBytes: 512, MaxBytes: 8_000})
	if err != nil {
		t.Fatal(err)
	}
	confirmed := map[string]string{}
	for i := 0; i < 300; i++ {
		k := fmt.Sprintf("p-%04d", i)
		v := fmt.Sprintf("V%04d-%s", i, strings.Repeat("z", 32))
		err := d.Put(k, []byte(v))
		if err == nil {
			confirmed[k] = v
		} else if !errors.Is(err, model.ErrNoSpace) {
			t.Fatalf("意外错误：%v", err)
		}
	}
	if len(confirmed) == 0 {
		t.Fatal("应有成功写入")
	}
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	d2, err := Open(dir, Options{MemTableBytes: 512, MaxBytes: 8_000})
	if err != nil {
		t.Fatal(err)
	}
	for k, v := range confirmed {
		got, err := d2.Get(k)
		if err != nil || string(got) != v {
			t.Fatalf("重启丢失成功写入 %s：%v", k, err)
		}
	}
	_ = d2.Close()
}

func TestColdStartUnderFiveSeconds(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "db")
	d, err := Open(dir, Options{MemTableBytes: 8 << 10, MaxBytes: 1 << 30, BlockSize: 4 << 10})
	if err != nil {
		t.Fatal(err)
	}
	const n = 20_000
	for i := 0; i < n; i++ {
		if err := d.Put(fmt.Sprintf("cold-%06d", i), []byte(fmt.Sprintf("c%06d", i))); err != nil {
			t.Fatal(err)
		}
	}
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	d2, err := Open(dir, Options{MemTableBytes: 8 << 10, MaxBytes: 1 << 30, BlockSize: 4 << 10})
	if err != nil {
		t.Fatal(err)
	}
	elapsed := time.Since(start)
	if elapsed >= 5*time.Second {
		t.Fatalf("冷启动耗时 %v 超过 5s", elapsed)
	}
	t.Logf("冷启动 %d 条数据耗时 %v，SST 文件数 %d", n, elapsed, d2.Stats().SSTFiles)
	// 启动后数据立即可用且正确。
	if v, err := d2.Get("cold-019999"); err != nil || string(v) != "c019999" {
		t.Fatalf("冷启动后读回不对：%v %v", v, err)
	}
	_ = d2.Close()
}

func TestReadP99Under30ms(t *testing.T) {
	d := openTestDB(t, Options{MemTableBytes: 8 << 10, MaxBytes: 1 << 30})
	const n = 10_000
	keys := make([]string, n)
	for i := 0; i < n; i++ {
		keys[i] = fmt.Sprintf("p99-%06d", i)
		if err := d.Put(keys[i], []byte(fmt.Sprintf("%06d", i))); err != nil {
			t.Fatal(err)
		}
	}
	// 点查延迟采样：包含随机命中与未命中（走布隆短路）。
	lat := make([]time.Duration, 0, 2000)
	for i := 0; i < 2000; i++ {
		idx := (i*7919 + 13) % n // 散布的确定性采样
		start := time.Now()
		_, _ = d.Get(keys[idx])
		lat = append(lat, time.Since(start))
	}
	sort.Slice(lat, func(i, j int) bool { return lat[i] < lat[j] })
	p99 := lat[int(float64(len(lat))*0.99)]
	max := lat[len(lat)-1]
	t.Logf("读延迟 p99=%v max=%v", p99, max)
	if p99 >= 30*time.Millisecond {
		t.Fatalf("p99 %v 超过 30ms", p99)
	}
}

func TestSoakAtOnePercentBoundary(t *testing.T) {
	// 持续运行：小配额模拟 1% 剩余空间，混合覆写/删除/新增，
	// 校验失败率 ≤5%、成功写入不丢、错误码稳定。
	d := openTestDB(t, Options{MemTableBytes: 1024, MaxBytes: 24_000})
	base := make([]string, 12)
	for i := range base {
		base[i] = fmt.Sprintf("base-%d", i)
	}
	const iters = 2000
	fail := 0
	for i := 0; i < iters; i++ {
		var err error
		switch i % 5 {
		case 0, 1, 2: // 60% 覆写固定工作集（可被压缩回收）
			k := base[i%len(base)]
			err = d.Put(k, []byte(fmt.Sprintf("u%05d-xxxx", i)))
		case 3: // 删除后重建
			k := base[i%len(base)]
			if err = d.Delete(k); err == nil {
				err = d.Put(k, []byte("rebuilt"))
			}
		default: // 20% 新 key（空间真不够时允许明确失败）
			err = d.Put(fmt.Sprintf("uniq-%05d", i), []byte("zzzzzzzz"))
		}
		if err != nil {
			if !errors.Is(err, model.ErrNoSpace) {
				t.Fatalf("第 %d 次错误码不稳定：%v", i, err)
			}
			fail++
		}
	}
	st := d.Stats()
	rate := st.FailureRate()
	t.Logf("soak 统计：%+v 失败率 %.4f", st, rate)
	if rate > 0.05 {
		t.Fatalf("失败率 %.2f%% 超过 5%%", rate*100)
	}
	if st.NoSpace != st.WriteFail {
		t.Fatalf("存在非 ErrNoSpace 的失败路径：%+v", st)
	}
	// 固定工作集始终可读。
	for _, k := range base {
		if _, err := d.Get(k); err != nil {
			t.Fatalf("持续运行后工作集键 %s 丢失：%v", k, err)
		}
	}
}

func TestConcurrentWriters(t *testing.T) {
	d := openTestDB(t, Options{MemTableBytes: 2048, MaxBytes: 1 << 20})
	const workers, per = 8, 200
	var wg sync.WaitGroup
	errCh := make(chan error, workers)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < per; i++ {
				k := fmt.Sprintf("c-%d-%04d", id, i)
				if err := d.Put(k, []byte(k)); err != nil {
					errCh <- err
					return
				}
			}
		}(w)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		if !errors.Is(err, model.ErrNoSpace) {
			t.Fatalf("并发写入意外错误：%v", err)
		}
	}
	for w := 0; w < workers; w++ {
		for i := 0; i < per; i++ {
			k := fmt.Sprintf("c-%d-%04d", w, i)
			v, err := d.Get(k)
			if err != nil {
				t.Fatalf("并发写入丢失 %s：%v", k, err)
			}
			if string(v) != k {
				t.Fatalf("%s 值不一致", k)
			}
		}
	}
}

func TestClosedAndBadInput(t *testing.T) {
	d := openTestDB(t, Options{})
	if err := d.Put("", []byte("x")); !errors.Is(err, model.ErrBadOption) {
		t.Fatalf("空 key 应拒绝：%v", err)
	}
	if _, err := d.Get(""); !errors.Is(err, model.ErrBadOption) {
		t.Fatalf("空 key 应拒绝：%v", err)
	}
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	if err := d.Put("x", []byte("y")); !errors.Is(err, model.ErrClosed) {
		t.Fatalf("关闭后应 ErrClosed：%v", err)
	}
}

func TestOrphanTempCleanup(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "db")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	orphan := filepath.Join(dir, "s999.sst.tmp")
	if err := os.WriteFile(orphan, []byte("garbage"), 0o644); err != nil {
		t.Fatal(err)
	}
	d, err := Open(dir, Options{MaxBytes: 1 << 20})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(orphan); !os.IsNotExist(err) {
		t.Fatalf("孤儿临时文件应在启动时清理：%v", err)
	}
	if err := d.Put("k", []byte("v")); err != nil {
		t.Fatal(err)
	}
	_ = d.Close()
}

// TestCrashWithoutClose 模拟进程被 kill：不调用 Close，
// 已确认（WAL fsync）的写入重启后必须完整恢复。
func TestCrashWithoutClose(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "db")
	d, err := Open(dir, Options{MemTableBytes: 4096, MaxBytes: 1 << 20})
	if err != nil {
		t.Fatal(err)
	}
	const n = 1000
	want := map[string]string{}
	for i := 0; i < n; i++ {
		k := fmt.Sprintf("crash-%05d", i)
		v := fmt.Sprintf("V%05d-%s", i, strings.Repeat("q", 24))
		if err := d.Put(k, []byte(v)); err != nil {
			t.Fatal(err)
		}
		want[k] = v
	}
	// 故意不 Close：保留 WAL 与可能已 flush 的 SST，等同硬崩溃。

	// 重新打开同一目录，走 OpenRepair + 重放路径。
	d2, err := Open(dir, Options{MemTableBytes: 4096, MaxBytes: 1 << 20})
	if err != nil {
		t.Fatal(err)
	}
	missing := 0
	for k, v := range want {
		got, gerr := d2.Get(k)
		if gerr != nil || string(got) != v {
			missing++
			if missing <= 3 {
				t.Errorf("崩溃恢复丢失/不一致 %s：%q err=%v", k, got, gerr)
			}
		}
	}
	if missing > 0 {
		t.Fatalf("共 %d 条已确认写入未恢复", missing)
	}
	// 第三次打开，结果保持稳定。
	_ = d2.Close()
	d3, err := Open(dir, Options{MemTableBytes: 4096, MaxBytes: 1 << 20})
	if err != nil {
		t.Fatal(err)
	}
	for k, v := range want {
		got, gerr := d3.Get(k)
		if gerr != nil || string(got) != v {
			t.Fatalf("二次重启不一致 %s：%v", k, gerr)
		}
	}
	_ = d3.Close()
}

// TestCorruptSSTRejected 验证 SST 损坏被 CRC/页脚校验拦截，不返回脏数据。
func TestCorruptSSTRejected(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "db")
	d, err := Open(dir, Options{MemTableBytes: 256, MaxBytes: 1 << 20})
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 200; i++ {
		if err := d.Put(fmt.Sprintf("c-%04d", i), []byte(fmt.Sprintf("%04d", i))); err != nil {
			t.Fatal(err)
		}
	}
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	// 找到 SST 并破坏数据区中部字节。
	var sstPath string
	_ = filepath.WalkDir(dir, func(p string, e os.DirEntry, _ error) error {
		if strings.HasSuffix(p, ".sst") {
			sstPath = p
		}
		return nil
	})
	if sstPath == "" {
		t.Fatal("应存在 SST 文件")
	}
	raw, err := os.ReadFile(sstPath)
	if err != nil {
		t.Fatal(err)
	}
	raw[len(raw)/3] ^= 0xaa
	if err := os.WriteFile(sstPath, raw, 0o644); err != nil {
		t.Fatal(err)
	}
	// 损坏文件要么 Open 拒绝，要么点查命中坏块报 ErrCorrupt。
	d2, openErr := Open(dir, Options{MemTableBytes: 256, MaxBytes: 1 << 20})
	if openErr != nil {
		if !errors.Is(openErr, model.ErrCorrupt) {
			t.Fatalf("损坏 SST 应报 ErrCorrupt：%v", openErr)
		}
		return
	}
	defer d2.Close()
	corrupt := false
	for i := 0; i < 200; i++ {
		if _, gerr := d2.Get(fmt.Sprintf("c-%04d", i)); errors.Is(gerr, model.ErrCorrupt) {
			corrupt = true
			break
		}
	}
	if !corrupt {
		// 未触发到坏块时，至少不允许脏读。
		for i := 0; i < 200; i++ {
			if v, gerr := d2.Get(fmt.Sprintf("c-%04d", i)); gerr == nil && string(v) != fmt.Sprintf("%04d", i) {
				t.Fatal("损坏文件出现脏读")
			}
		}
	}
}
