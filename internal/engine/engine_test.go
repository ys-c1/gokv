package engine

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"math/rand"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"gokv/internal/model"
	"gokv/internal/wal"
)

func testOptions(dir string) *Options {
	o := DefaultOptions(dir)
	o.MemtableBytes = 1 << 20
	o.BlockCacheBytes = 1 << 20
	o.L0Trigger = 3
	o.LevelBaseBytes = 4 << 20
	o.CommitInterval = time.Millisecond
	return o
}

func TestPutGetDeleteAndRestart(t *testing.T) {
	dir := t.TempDir()
	st, err := Open(dir, testOptions(dir))
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 100; i++ {
		k := fmt.Sprintf("k%04d", i)
		if err := st.Put(k, []byte(fmt.Sprintf("v%04d", i))); err != nil {
			t.Fatal(err)
		}
	}
	if err := st.Delete("k0050"); err != nil {
		t.Fatal(err)
	}
	if v, err := st.Get("k0001"); err != nil || string(v) != "v0001" {
		t.Fatalf("读回错误：%q %v", v, err)
	}
	if _, err := st.Get("k0050"); err != model.ErrNotFound {
		t.Fatalf("墓碑应遮蔽旧值：%v", err)
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}

	st2, err := Open(dir, testOptions(dir))
	if err != nil {
		t.Fatal(err)
	}
	defer st2.Close()
	for i := 0; i < 100; i++ {
		k := fmt.Sprintf("k%04d", i)
		v, err := st2.Get(k)
		if i == 50 {
			if err != model.ErrNotFound {
				t.Fatalf("重启后墓碑仍应生效：%v", err)
			}
			continue
		}
		if err != nil || string(v) != fmt.Sprintf("v%04d", i) {
			t.Fatalf("重启后数据丢失/错误 k=%s: %q %v", k, v, err)
		}
	}
	// 重启后继续写。
	if err := st2.Put("k0100", []byte("new")); err != nil {
		t.Fatal(err)
	}
	if v, err := st2.Get("k0100"); err != nil || string(v) != "new" {
		t.Fatalf("重启后写入失败：%v %v", v, err)
	}
}

// TestRestartDiskReadParity 验证重启前后同一批查询的引擎磁盘读次数同口径、
// 数量级一致（稀疏索引+布隆+有界缓存下，每查询至多约 1~2 次块读）。
func TestRestartDiskReadParity(t *testing.T) {
	dir := t.TempDir()
	buildOpts := testOptions(dir)
	buildOpts.MemtableBytes = 64 << 10 // 小内存表迫使写入过程中轮换刷盘
	build, err := Open(dir, buildOpts)
	if err != nil {
		t.Fatal(err)
	}
	const n = 4000
	val := bytes.Repeat([]byte("x"), 80)
	for i := 0; i < n; i++ {
		if err := build.Put(fmt.Sprintf("p%06d", i), val); err != nil {
			t.Fatal(err)
		}
	}
	if err := build.Close(); err != nil { // Close 把活跃表也刷盘
		t.Fatal(err)
	}

	batch := make([]string, 5000)
	rng := rand.New(rand.NewSource(42))
	for i := range batch {
		if rng.Intn(10) == 0 {
			batch[i] = fmt.Sprintf("p%06d", n+rng.Intn(n)) // 缺失键
		} else {
			batch[i] = fmt.Sprintf("p%06d", rng.Intn(n))
		}
	}
	runBatch := func(s *Store) (reads int64, bad int) {
		s.ResetCounters()
		for _, k := range batch {
			v, err := s.Get(k)
			if err == nil {
				if !bytes.Equal(v, val) {
					bad++
				}
			} else if err != model.ErrNotFound {
				bad++
			}
		}
		return s.IO().Snapshot().Reads, bad
	}

	readOpts := testOptions(dir)
	readOpts.BlockCacheBytes = 128 << 10 // 很小的缓存，迫使大部分块读盘
	readOpts.ReadOnly = true

	pre, err := Open(dir, readOpts)
	if err != nil {
		t.Fatal(err)
	}
	preReads, bad := runBatch(pre)
	if bad != 0 {
		t.Fatalf("pre 批次读校验错误 %d", bad)
	}
	if preReads > int64(len(batch))*3 {
		t.Fatalf("重启前每查询磁盘读过高：%d / %d", preReads, len(batch))
	}
	if err := pre.Close(); err != nil {
		t.Fatal(err)
	}

	post, err := Open(dir, readOpts)
	if err != nil {
		t.Fatal(err)
	}
	defer post.Close()
	postReads, bad := runBatch(post)
	if bad != 0 {
		t.Fatalf("post 批次读校验错误 %d", bad)
	}
	t.Logf("disk reads pre=%d post=%d (queries=%d)", preReads, postReads, len(batch))
	if postReads > int64(len(batch))*3 {
		t.Fatalf("重启后每查询磁盘读过高：%d", postReads)
	}
	ratio := float64(postReads) / float64(max64(preReads, 1))
	if ratio > 1.5 || ratio < 0.5 {
		t.Fatalf("重启前后磁盘读次数差异过大：pre=%d post=%d ratio=%.2f", preReads, postReads, ratio)
	}
}

func max64(a, b int64) int64 {
	if a > b {
		return a
	}
	return b
}

// TestConcurrentReadWrite 并发读写不得返回错值或非 NotFound 错误，
// 关闭重开后所有键等于各属主最后写入。
func TestConcurrentReadWrite(t *testing.T) {
	dir := t.TempDir()
	o := testOptions(dir)
	st, err := Open(dir, o)
	if err != nil {
		t.Fatal(err)
	}
	const K, W = 120, 6
	kpw := K / W
	for gki := 0; gki < K; gki++ {
		owner := gki / kpw
		if err := st.Put(cKey(gki), cVal(int64(owner), int64(gki), 0)); err != nil {
			t.Fatal(err)
		}
	}

	var wg sync.WaitGroup
	var bad, unexp atomic.Int64
	stop := make(chan struct{})
	go func() { time.Sleep(2 * time.Second); close(stop) }()
	final := make([][]byte, K)

	for wid := 0; wid < W; wid++ {
		wg.Add(1)
		go func(wid int) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(int64(wid + 7)))
			seqs := make([]int64, kpw)
			for {
				select {
				case <-stop:
					return
				default:
				}
				j := rng.Intn(kpw)
				gki := wid*kpw + j
				seqs[j]++
				v := cVal(int64(wid), int64(gki), seqs[j])
				if err := st.Put(cKey(gki), v); err != nil {
					t.Errorf("put: %v", err)
					return
				}
				final[gki] = append([]byte(nil), v...)
			}
		}(wid)
	}
	for rid := 0; rid < 8; rid++ {
		wg.Add(1)
		go func(rid int) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(int64(rid + 99)))
			for {
				select {
				case <-stop:
					return
				default:
				}
				gki := rng.Intn(K)
				v, err := st.Get(cKey(gki))
				if err != nil {
					if err != model.ErrNotFound {
						unexp.Add(1)
					}
					continue
				}
				w, k, _, ok := parseCV(v)
				if !ok || int(k) != gki || int(w) != gki/kpw {
					bad.Add(1)
				}
			}
		}(rid)
	}
	wg.Wait()
	if bad.Load() != 0 || unexp.Load() != 0 {
		t.Fatalf("并发校验失败 bad=%d unexpected=%d", bad.Load(), unexp.Load())
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
	st2, err := Open(dir, o)
	if err != nil {
		t.Fatal(err)
	}
	defer st2.Close()
	for gki := 0; gki < K; gki++ {
		v, err := st2.Get(cKey(gki))
		if err != nil {
			t.Fatalf("重启后读 %s: %v", cKey(gki), err)
		}
		if !bytes.Equal(v, final[gki]) {
			t.Fatalf("键 %d 重启后值不一致", gki)
		}
	}
}

// TestCompactionBoundsAndScan 写入触发多次刷盘与压缩后，数据完整、
// 层数/文件数受控，Scan 正确。
func TestCompactionBoundsAndScan(t *testing.T) {
	dir := t.TempDir()
	o := testOptions(dir)
	o.MemtableBytes = 4 << 10 // 极小内存表，确保 3000 次写入产生多次轮换/刷盘/压缩
	o.L0Trigger = 2
	st, err := Open(dir, o)
	if err != nil {
		t.Fatal(err)
	}
	const n = 3000
	for i := 0; i < n; i++ {
		if err := st.Put(fmt.Sprintf("z%06d", i), []byte(fmt.Sprintf("val-%d", i))); err != nil {
			t.Fatal(err)
		}
	}
	for i := 0; i < 200; i++ {
		if err := st.Delete(fmt.Sprintf("z%06d", i*10)); err != nil { // 每 10 个删一个
			t.Fatal(err)
		}
	}

	// 等待压缩发生且文件集合收敛。
	deadline := time.Now().Add(15 * time.Second)
	var compactions int64
	for time.Now().Before(deadline) {
		compactions = st.Metrics().Compactions
		m := st.Metrics()
		if compactions > 0 && m.ImmTables == 0 && m.Levels[0].Files == 0 {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if compactions == 0 {
		t.Fatal("后台压缩未发生")
	}
	m := st.Metrics()
	t.Logf("compactions=%d levels=%+v files=%d", compactions, m.Levels, m.SSTFiles)
	if m.SSTFiles > 20 {
		t.Fatalf("压缩后文件数仍过多：%d", m.SSTFiles)
	}
	for i := 0; i < n; i++ {
		k := fmt.Sprintf("z%06d", i)
		_, err := st.Get(k)
		if i%10 == 0 && i < 2000 {
			if err != model.ErrNotFound {
				t.Fatalf("被删键 %s 应不存在: %v", k, err)
			}
			continue
		}
		if err != nil {
			t.Fatalf("键 %s 丢失: %v", k, err)
		}
	}
	scan, err := st.Scan("z000100", "z000200")
	if err != nil {
		t.Fatal(err)
	}
	if len(scan) == 0 {
		t.Fatal("Scan 结果为空")
	}
	for i := 1; i < len(scan); i++ {
		if scan[i-1].Key >= scan[i].Key {
			t.Fatal("Scan 未按序")
		}
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
}

// TestTornWALRecovery 模拟强杀留下的 WAL 尾部半帧：有效帧可恢复，坏尾被跳过。
func TestTornWALRecovery(t *testing.T) {
	dir := t.TempDir()
	o := testOptions(dir)
	walPath := filepath.Join(dir, "WAL-000001.log")
	w, err := wal.Create(walPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Append(encodeFrame(opPut, "a", []byte("1"))); err != nil {
		t.Fatal(err)
	}
	if err := w.Append(encodeFrame(opDelete, "b", nil)); err != nil {
		t.Fatal(err)
	}
	if err := w.Sync(); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	// 追加一个声明超长、只写了半个头的撕裂帧。
	f, err := os.OpenFile(walPath, os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	torn := []byte{1, 0, 0, 0, 0xff, 0xff, 0, 0} // len=255 + crc 位置
	if _, err := f.Write(torn); err != nil {
		t.Fatal(err)
	}
	_ = f.Sync()
	_ = f.Close()

	st, err := Open(dir, o)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	if v, err := st.Get("a"); err != nil || string(v) != "1" {
		t.Fatalf("WAL 有效帧未恢复: %q %v", v, err)
	}
	if _, err := st.Get("b"); err != model.ErrNotFound {
		t.Fatalf("WAL 墓碑未恢复: %v", err)
	}
}

// 以下是并发测试用的自校验值（与 cmd/kvbench 同构，独立实现以免依赖 main 包）。
func cKey(gki int) string { return fmt.Sprintf("c%04d", gki) }

func cVal(w, k, s int64) []byte {
	v := make([]byte, 64)
	h := fmt.Appendf(nil, "GOKV-CONCUR w=%02d k=%04d s=%08d", w, k, s)
	copy(v, h)
	binary.LittleEndian.PutUint32(v[60:64], crc32.ChecksumIEEE(v[:60]))
	return v
}

func parseCV(v []byte) (w, k, s int64, ok bool) {
	if len(v) != 64 {
		return 0, 0, 0, false
	}
	if binary.LittleEndian.Uint32(v[60:64]) != crc32.ChecksumIEEE(v[:60]) {
		return 0, 0, 0, false
	}
	if _, err := fmt.Sscanf(string(v[:60]), "GOKV-CONCUR w=%02d k=%04d s=%08d", &w, &k, &s); err != nil {
		return 0, 0, 0, false
	}
	return w, k, s, true
}
