package blockcheck

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"gokv/internal/model"
)

func openStore(t *testing.T, opt Options, n int) *Store {
	t.Helper()
	dir := t.TempDir()
	s, err := New(filepath.Join(dir, "blocks.dat"), opt)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < n; i++ {
		if err := s.Put(fmt.Sprintf("k%05d", i), []byte(fmt.Sprintf("v%d", i))); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.Flush(); err != nil {
		t.Fatal(err)
	}
	return s
}

func corruptByte(t *testing.T, path string, off int64) {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if off < 0 || off >= int64(len(raw)) {
		t.Fatalf("越界偏移 %d / %d", off, len(raw))
	}
	raw[off] ^= 0xff
	if err := os.WriteFile(path, raw, 0o644); err != nil {
		t.Fatal(err)
	}
}

func TestRoundTripAndRead(t *testing.T) {
	opt := Options{SlotSize: 4096, SyncBytes: 16 << 10}
	s := openStore(t, opt, 5000)
	defer s.Close()
	for i := 0; i < 5000; i += 37 {
		v, err := s.Get(fmt.Sprintf("k%05d", i))
		if err != nil {
			t.Fatalf("读 k%05d：%v", i, err)
		}
		if string(v) != fmt.Sprintf("v%d", i) {
			t.Fatalf("值不符：%q", v)
		}
	}
	if _, err := s.Get("missing"); !errors.Is(err, model.ErrNotFound) {
		t.Fatalf("缺失键应返回 ErrNotFound：%v", err)
	}
}

func TestCorruptBlockReturnsErrorNotWrongValue(t *testing.T) {
	opt := Options{SlotSize: 4096, SyncBytes: 16 << 10, MaxBlocks: 1 << 20}
	dir := t.TempDir()
	path := filepath.Join(dir, "blocks.dat")
	s, err := New(path, opt)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 8000; i++ {
		_ = s.Put(fmt.Sprintf("k%05d", i), []byte(fmt.Sprintf("v%d", i)))
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}

	// 破坏第 1 块的载荷（块号 1 的偏移 = 1*4096，槽位 0 是元信息）。
	corruptByte(t, path, int64(1*4096+HeaderSize+1))
	// 重开前删除索引：可复现“索引缺失时从数据重建”的路径。
	_ = os.Remove(path + ".idx")

	s2, err := Open(path, opt)
	if err != nil {
		t.Fatal(err)
	}
	defer s2.Close()

	// 重建索引：重新打开后索引为空，Get 走回扫，仍必须命中坏块并明确报错。
	found := false
	for i := 0; i < 8000; i += 3 {
		_, err := s2.Get(fmt.Sprintf("k%05d", i))
		if err == nil {
			continue
		}
		var ce *CorruptError
		if !errors.As(err, &ce) || !errors.Is(err, model.ErrCorrupt) {
			t.Fatalf("应以 CorruptError 报损坏：%v", err)
		}
		if ce.Kind != FaultPayloadCRC {
			t.Fatalf("坏块类别应为载荷 CRC：%v", ce.Kind)
		}
		found = true
	}
	if !found {
		t.Fatal("应至少有一块报损坏")
	}
	// Scan 也必须定位到它。
	r, err := Scan(path, ScanOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if r.Healthy() || r.FirstBad != 1 {
		t.Fatalf("应定位到块 1：%+v", r)
	}
}

func TestBoundaryBlocks(t *testing.T) {
	cases := []struct {
		name string
		pos  int
	}{
		{"首块", 0},
		{"末块", -1},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			opt := Options{SlotSize: 4096, SyncBytes: 16 << 10}
			dir := t.TempDir()
			path := filepath.Join(dir, "blocks.dat")
			s, err := New(path, opt)
			if err != nil {
				t.Fatal(err)
			}
			for i := 0; i < 3000; i++ {
				_ = s.Put(fmt.Sprintf("k%05d", i), []byte(fmt.Sprintf("v%d", i)))
			}
			if err := s.Close(); err != nil {
				t.Fatal(err)
			}
			count := s.Stats().Published
			blk := tc.pos
			if blk < 0 {
				blk = int(count) - 1
			}
			corruptByte(t, path, int64((1+blk)*4096+HeaderSize))
			r, err := Scan(path, ScanOptions{})
			if err != nil {
				t.Fatal(err)
			}
			if r.Healthy() || r.FirstBad != int64(blk+1) {
				t.Fatalf("边界块定位失败：%+v", r)
			}
			if blk == 0 {
				// 首块坏时，后面的块仍必须全部校验且健康。
				if r.Bad != 1 {
					t.Fatalf("只应坏一块：%d", r.Bad)
				}
			}
		})
	}
}

func TestEmptyFile(t *testing.T) {
	opt := Options{SlotSize: 4096}
	dir := t.TempDir()
	path := filepath.Join(dir, "empty.dat")
	s, err := New(path, opt)
	if err != nil {
		t.Fatal(err)
	}
	r, err := Scan(path, ScanOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if !r.Healthy() || r.Slots != 0 || r.FirstBad != -1 {
		t.Fatalf("空文件应健康：%+v", r)
	}
	if _, err := s.Get("any"); !errors.Is(err, model.ErrNotFound) {
		t.Fatalf("空存储读应 NotFound：%v", err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	// 真正零字节文件：元信息缺失，应明确报损坏而非 panic。
	if err := os.WriteFile(filepath.Join(dir, "zero.dat"), nil, 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := Scan(filepath.Join(dir, "zero.dat"), ScanOptions{}); err == nil {
		t.Fatal("零字节文件应报错误")
	}
}

func TestTruncatedFile(t *testing.T) {
	opt := Options{SlotSize: 4096, SyncBytes: 16 << 10}
	dir := t.TempDir()
	path := filepath.Join(dir, "trunc.dat")
	s, err := New(path, opt)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 4000; i++ {
		_ = s.Put(fmt.Sprintf("k%05d", i), []byte("v"))
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	count := s.Stats().Published
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	// 截到最后一个块的载荷中部：块头完整、载荷缺尾。
	last := count * int64(opt.SlotSize)
	plen := int64(uint32(raw[last+12]) | uint32(raw[last+13])<<8 | uint32(raw[last+14])<<16 | uint32(raw[last+15])<<24)
	if plen < 2 {
		t.Fatalf("末块载荷过小：%d", plen)
	}
	if err := os.Truncate(path, last+HeaderSize+plen/2); err != nil {
		t.Fatal(err)
	}
	r, err := Scan(path, ScanOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if r.Healthy() {
		t.Fatalf("截断文件应报坏块：%+v", r)
	}
	var hasShort bool
	for _, f := range r.Faults {
		if f.Kind == FaultShortRead || f.Kind == FaultBlockID {
			hasShort = true
		}
	}
	if !hasShort {
		t.Fatalf("应报短读：%+v", r.Faults)
	}
}

func TestConcurrentReadWriteConsistency(t *testing.T) {
	opt := Options{SlotSize: 4096, SyncBytes: 64 << 10, SyncInterval: 1 << 20}
	dir := t.TempDir()
	s, err := New(filepath.Join(dir, "cc.dat"), opt)
	if err != nil {
		t.Fatal(err)
	}
	const keys = 2000
	for i := 0; i < keys; i++ {
		_ = s.Put(fmt.Sprintf("k%05d", i), []byte(fmt.Sprintf("v0-%d", i)))
	}
	if err := s.Flush(); err != nil {
		t.Fatal(err)
	}

	stop := make(chan struct{})
	var wg sync.WaitGroup
	var readErr error
	// 并发读：已发布的键读到的值必须是 v0 版本，不得看到半写数据。
	for r := 0; r < 6; r++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < keys; i++ {
				v, err := s.Get(fmt.Sprintf("k%05d", i))
				if err != nil {
					readErr = err
					return
				}
				if want := fmt.Sprintf("v0-%d", i); string(v) != want {
					readErr = fmt.Errorf("k%05d 读到 %q，期望 %q", i, v, want)
					return
				}
			}
		}()
	}
	// 并发写新键（不会覆盖已发布键），触发组提交与块发布。
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 4000; i++ {
			_ = s.Put(fmt.Sprintf("n%05d", i), []byte(fmt.Sprintf("v1-%d", i)))
			if i%200 == 0 {
				_ = s.Flush()
			}
		}
		close(stop)
	}()
	wg.Wait()
	<-stop
	if readErr != nil {
		t.Fatal(readErr)
	}
	// 全部落盘后，新键也必须完整。
	if err := s.Flush(); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 4000; i += 113 {
		v, err := s.Get(fmt.Sprintf("n%05d", i))
		if err != nil || string(v) != fmt.Sprintf("v1-%d", i) {
			t.Fatalf("新键读失败：%v %q", err, v)
		}
	}
	r, err := s.Scan(ScanOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if !r.Healthy() {
		t.Fatalf("并发写完应全部健康：%+v", r)
	}
	_ = s.Close()
}

func TestIndexFallback(t *testing.T) {
	opt := Options{SlotSize: 4096, MaxBlocks: 8, SyncBytes: 16 << 10}
	s := openStore(t, opt, 20000)
	defer s.Close()
	st := s.Stats()
	if st.MetaCount > 8 {
		t.Fatalf("区间条目应被上限约束：%d", st.MetaCount)
	}
	for i := 0; i < 20000; i += 97 {
		if _, err := s.Get(fmt.Sprintf("k%05d", i)); err != nil {
			t.Fatalf("降级索引后仍应读得到：%v", err)
		}
	}
}

func TestOpenRebuildsMissingIndex(t *testing.T) {
	opt := Options{SlotSize: 4096, SyncBytes: 16 << 10}
	dir := t.TempDir()
	path := filepath.Join(dir, "r.dat")
	s, err := New(path, opt)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 6000; i++ {
		_ = s.Put(fmt.Sprintf("k%05d", i), []byte(fmt.Sprintf("v%d", i)))
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(path + ".idx"); err != nil {
		t.Fatal(err)
	}
	s2, err := Open(path, opt)
	if err != nil {
		t.Fatal(err)
	}
	defer s2.Close()
	if s2.Stats().MetaCount == 0 {
		t.Fatal("打开时应从数据文件重建块区间")
	}
	for i := 0; i < 6000; i += 53 {
		v, err := s2.Get(fmt.Sprintf("k%05d", i))
		if err != nil || string(v) != fmt.Sprintf("v%d", i) {
			t.Fatalf("重建后读失败：%v %q", err, v)
		}
	}
}

func TestCorruptFaultKinds(t *testing.T) {
	opt := Options{SlotSize: 4096, SyncBytes: 16 << 10}
	dir := t.TempDir()
	path := filepath.Join(dir, "k.dat")
	s, err := New(path, opt)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2000; i++ {
		_ = s.Put(fmt.Sprintf("k%05d", i), []byte("v"))
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		name string
		pos  int
	}{
		{"载荷", HeaderSize + 2},
		{"头部", 1},
		{"魔数", 0},
		{"块号", 4},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			corruptByte(t, path, int64(opt.SlotSize+tc.pos))
			r, err := Scan(path, ScanOptions{Workers: 2})
			if err != nil {
				t.Fatal(err)
			}
			if r.Healthy() || r.FirstBad != 1 {
				t.Fatalf("应定位块 1：%+v", r)
			}
			corruptByte(t, path, int64(opt.SlotSize+tc.pos))
			r2, err := Scan(path, ScanOptions{})
			if err != nil {
				t.Fatal(err)
			}
			if !r2.Healthy() {
				t.Fatalf("恢复后应健康：%+v", r2)
			}
		})
	}
}

func TestCorruptErrorIsSentinel(t *testing.T) {
	path := filepath.Join(t.TempDir(), "m.dat")
	s, err := New(path, Options{SlotSize: 4096})
	if err != nil {
		t.Fatal(err)
	}
	_ = s.Put("a", []byte("1"))
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, make([]byte, 4096), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := Open(path, Options{SlotSize: 4096}); !errors.Is(err, model.ErrCorrupt) {
		t.Fatalf("元信息损坏应映射到 ErrCorrupt：%v", err)
	}
	r, err := Scan(path, ScanOptions{})
	if err != nil {
		t.Fatalf("Scan 应返回结果而非 I/O 错误：%v", err)
	}
	if r.Healthy() {
		t.Fatal("零元信息文件不应健康")
	}
}

func TestScanParallelFindsAllAndIsSorted(t *testing.T) {
	opt := Options{SlotSize: 4096, SyncBytes: 64 << 10}
	path := filepath.Join(t.TempDir(), "p.dat")
	s, err := New(path, opt)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 30000; i++ {
		_ = s.Put(fmt.Sprintf("k%05d", i), []byte(fmt.Sprintf("v%d", i)))
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	count := s.Stats().Published
	bad := []int64{1, 3, 7, count / 4, count / 2, count - 1}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range bad {
		raw[id*4096+HeaderSize] ^= 0xff
	}
	if err := os.WriteFile(path, raw, 0o644); err != nil {
		t.Fatal(err)
	}
	r, err := Scan(path, ScanOptions{Workers: 8})
	if err != nil {
		t.Fatal(err)
	}
	if r.Bad != int64(len(bad)) || r.FirstBad != bad[0] {
		t.Fatalf("并行扫描漏报/错报：%+v", r)
	}
	got := r.BadIDs()
	for i := range bad {
		if got[i] != bad[i] {
			t.Fatalf("坏块列表应与输入一致且升序：%v", got)
		}
	}
}

func TestConcurrentScannerAndWriterConsistency(t *testing.T) {
	opt := Options{SlotSize: 4096, SyncBytes: 32 << 10, SyncInterval: 1}
	path := filepath.Join(t.TempDir(), "cw.dat")
	s, err := New(path, opt)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2000; i++ {
		_ = s.Put(fmt.Sprintf("k%05d", i), []byte(fmt.Sprintf("v%d", i)))
	}
	if err := s.Flush(); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	var mu sync.Mutex
	var scanErr error
	done := make(chan struct{})
	for k := 0; k < 4; k++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-done:
					return
				default:
				}
				r, err := s.Scan(ScanOptions{Workers: 2})
				if err != nil {
					mu.Lock()
					scanErr = err
					mu.Unlock()
					return
				}
				if r.Bad != 0 {
					mu.Lock()
					scanErr = fmt.Errorf("并发扫描发现坏块：%+v", r.Faults)
					mu.Unlock()
					return
				}
			}
		}()
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 4000; i++ {
			_ = s.Put(fmt.Sprintf("n%05d", i), []byte("v"))
			if i%500 == 0 {
				_ = s.Flush()
			}
		}
		close(done)
	}()
	wg.Wait()
	if scanErr != nil {
		t.Fatal(scanErr)
	}
	_ = s.Close()
}

func TestReadWrongBlockID(t *testing.T) {
	opt := Options{SlotSize: 4096}
	path := filepath.Join(t.TempDir(), "w.dat")
	s, err := New(path, opt)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 100; i++ {
		_ = s.Put(fmt.Sprintf("k%05d", i), []byte("v"))
	}
	if err := s.Flush(); err != nil {
		t.Fatal(err)
	}
	count := s.Stats().Published
	if _, err := s.ReadBlock(0); !errors.Is(err, model.ErrCorrupt) {
		t.Fatalf("块 0 应报损坏：%v", err)
	}
	if _, err := s.ReadBlock(count + 10); !errors.Is(err, model.ErrCorrupt) {
		t.Fatalf("未发布块号应报损坏：%v", err)
	}
	_ = s.Close()
}
