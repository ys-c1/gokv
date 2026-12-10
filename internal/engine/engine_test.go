package engine

import (
	"context"
	"fmt"
	"math/rand"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"gokv/internal/model"
)

func openTestDB(t *testing.T, opts *Options) *DB {
	t.Helper()
	dir := t.TempDir()
	if opts == nil {
		opts = &Options{}
	}
	opts.Dir = dir
	db, err := Open(dir, *opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func TestPutGetDeleteAndReopen(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(dir, Options{MemtableBytes: 1 << 20})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Put("a", []byte("1")); err != nil {
		t.Fatal(err)
	}
	if err := db.Put("b", []byte("2")); err != nil {
		t.Fatal(err)
	}
	if v, err := db.Get("a"); err != nil || string(v) != "1" {
		t.Fatalf("Get a = %q %v", v, err)
	}
	if err := db.Delete("a"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Get("a"); !isNotFound(err) {
		t.Fatalf("删除后应 NotFound，got %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	db2, err := Open(dir, Options{MemtableBytes: 1 << 20})
	if err != nil {
		t.Fatalf("重开: %v", err)
	}
	defer db2.Close()
	if _, err := db2.Get("a"); !isNotFound(err) {
		t.Fatalf("重开后墓碑应生效: %v", err)
	}
	if v, err := db2.Get("b"); err != nil || string(v) != "2" {
		t.Fatalf("重开后 b = %q %v", v, err)
	}
}

func TestFlushCompactionMergeAndTombstones(t *testing.T) {
	db := openTestDB(t, &Options{MemtableBytes: 1 << 20, MaxOutputBytes: 1 << 20})
	ctx := context.Background()

	// 第一轮：k0..k99 写入并 flush。
	first := make([]model.Entry, 0, 100)
	for i := 0; i < 100; i++ {
		first = append(first, model.Entry{Key: fmt.Sprintf("k%03d", i), Value: []byte(fmt.Sprintf("v1-%03d", i))})
	}
	if err := db.LoadBatch(first); err != nil {
		t.Fatal(err)
	}
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
	// 第二轮：更新偶数键，删除奇数键，再 flush（形成重叠 L0）。
	var second []model.Entry
	for i := 0; i < 100; i++ {
		k := fmt.Sprintf("k%03d", i)
		if i%2 == 0 {
			second = append(second, model.Entry{Key: k, Value: []byte(fmt.Sprintf("v2-%03d", i))})
		} else {
			second = append(second, model.Entry{Key: k, Deleted: true})
		}
	}
	if err := db.LoadBatch(second); err != nil {
		t.Fatal(err)
	}
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
	if n := db.versionL0Count(); n != 2 {
		t.Fatalf("应有 2 个 L0，got %d", n)
	}

	rep, err := db.CompactOnce(ctx)
	if err != nil {
		t.Fatalf("CompactOnce: %v", err)
	}
	if rep.Noop || rep.Promoted {
		t.Fatalf("应发生真实归并: %+v", rep)
	}
	if rep.RecordsOut != 50 {
		t.Fatalf("归并后应剩 50 个偶数键，got %d (in=%d)", rep.RecordsOut, rep.RecordsIn)
	}

	for i := 0; i < 100; i++ {
		k := fmt.Sprintf("k%03d", i)
		v, err := db.Get(k)
		if i%2 == 1 {
			if !isNotFound(err) {
				t.Fatalf("%s 应被墓碑清理: %v", k, err)
			}
			continue
		}
		if err != nil || string(v) != fmt.Sprintf("v2-%03d", i) {
			t.Fatalf("%s = %q %v", k, v, err)
		}
	}
	if fs, err := db.Fsck(); err != nil || fs.FilesChecked != 1 {
		t.Fatalf("Fsck = %+v %v", fs, err)
	}

	// 再整理一次应无操作（幂等，不重复写）。
	rep2, err := db.CompactOnce(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if !rep2.Noop {
		t.Fatalf("稳定后应 Noop: %+v", rep2)
	}

	// 重开后状态一致。
	dir := db.dir
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db2, err := Open(dir, Options{MemtableBytes: 1 << 20})
	if err != nil {
		t.Fatal(err)
	}
	defer db2.Close()
	for i := 0; i < 100; i++ {
		k := fmt.Sprintf("k%03d", i)
		v, err := db2.Get(k)
		if i%2 == 1 {
			if !isNotFound(err) {
				t.Fatalf("重开后 %s 应不存在: %v", k, err)
			}
		} else if err != nil || string(v) != fmt.Sprintf("v2-%03d", i) {
			t.Fatalf("重开后 %s = %q %v", k, v, err)
		}
	}
	dump, err := db2.Dump()
	if err != nil {
		t.Fatal(err)
	}
	live := 0
	for _, r := range dump {
		if !r.Deleted {
			live++
		}
	}
	if live != 50 {
		t.Fatalf("Dump 存活键应为 50，got %d", live)
	}
}

func TestPromotionDisjointRange(t *testing.T) {
	db := openTestDB(t, &Options{MemtableBytes: 1 << 20})
	// 历史键 k* 落一个 L0 并整理成 L1。
	if err := db.LoadBatch([]model.Entry{{Key: "k001", Value: []byte("a")}, {Key: "k002", Value: []byte("b")}}); err != nil {
		t.Fatal(err)
	}
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
	if _, err := db.CompactOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	// 新的 w* 区间 L0 与 L1 不重叠：应走提升，零重写。
	before := db.Metrics().CompactBytesWritten
	if err := db.LoadBatch([]model.Entry{{Key: "w001", Value: []byte("c")}}); err != nil {
		t.Fatal(err)
	}
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
	rep, err := db.CompactOnce(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if !rep.Promoted {
		t.Fatalf("不相交区间应提升: %+v", rep)
	}
	if got := db.Metrics().CompactBytesWritten - before; got != 0 {
		t.Fatalf("提升不应产生整理写字节，got %d", got)
	}
	if v, err := db.Get("w001"); err != nil || string(v) != "c" {
		t.Fatalf("提升后读 w001: %q %v", v, err)
	}
}

func TestConcurrentReadsWrites(t *testing.T) {
	db := openTestDB(t, &Options{MemtableBytes: 1 << 20, CompactRateBytesPerSec: 64 << 20})
	if err := db.LoadBatch(func() []model.Entry {
		var es []model.Entry
		for i := 0; i < 2000; i++ {
			es = append(es, model.Entry{Key: fmt.Sprintf("k%06d", i), Value: make([]byte, 256)})
		}
		return es
	}()); err != nil {
		t.Fatal(err)
	}
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var wg sync.WaitGroup
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < 2000; i++ {
				k := fmt.Sprintf("k%06d", (g*500+i)%2000)
				if _, err := db.Get(k); err != nil {
					t.Errorf("Get %s: %v", k, err)
					return
				}
			}
		}(g)
	}
	for g := 0; g < 2; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < 500; i++ {
				k := fmt.Sprintf("w%02d-%06d", g, i)
				if err := db.Put(k, []byte("x")); err != nil {
					t.Errorf("Put %s: %v", k, err)
					return
				}
			}
		}(g)
	}
	if _, err := db.CompactOnce(ctx); err != nil {
		t.Fatal(err)
	}
	wg.Wait()
}

func isNotFound(err error) bool { return err == model.ErrNotFound }

// TestConcurrentFlushAndBackgroundCompact 让小 memtable 高频 flush、
// 后台循环高频整理，同时有读协程与顺序写，验证清单提交串行化、COW 版本
// 切换与表缓存生命周期在 -race 下无竞态，且重启后数据完整。
func TestConcurrentFlushAndBackgroundCompact(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(dir, Options{
		MemtableBytes:          32 << 10,
		L0Trigger:              1,
		AutoCompaction:         true,
		CompactInterval:        10 * time.Millisecond,
		CompactRateBytesPerSec: 64 << 20,
	})
	if err != nil {
		t.Fatal(err)
	}

	stop := make(chan struct{})
	var loadWG sync.WaitGroup
	// 两个读协程随机点查。
	for g := 0; g < 2; g++ {
		loadWG.Add(1)
		go func(g int) {
			defer loadWG.Done()
			r := rand.New(rand.NewSource(int64(g + 1)))
			for {
				select {
				case <-stop:
					return
				default:
				}
				_, _ = db.Get(fmt.Sprintf("cf-%06d", r.Intn(3000)))
			}
		}(g)
	}
	// 一个顺序写协程写 1500 个定长键（每个 Put 均 WAL Sync）。
	var written atomic.Int64
	value := strings.Repeat("v", 48)
	writerDone := make(chan struct{})
	go func() {
		defer close(writerDone)
		for i := 0; i < 1500; i++ {
			key := fmt.Sprintf("cf-%06d", i)
			if err := db.Put(key, []byte(value)); err != nil {
				t.Errorf("Put %s: %v", key, err)
				return
			}
			written.Add(1)
		}
	}()
	select {
	case <-writerDone:
	case <-time.After(60 * time.Second):
		t.Fatal("写入超时")
	}
	// 再让后台整理跑一小段，消化最后的 L0。
	time.Sleep(300 * time.Millisecond)
	close(stop)
	loadWG.Wait()

	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if le := db.LastCompactError(); le != nil {
		t.Fatalf("后台整理出现错误: %v", le)
	}

	db2, err := Open(dir, Options{MemtableBytes: 1 << 20})
	if err != nil {
		t.Fatal(err)
	}
	defer db2.Close()
	if fs, err := db2.Fsck(); err != nil {
		t.Fatalf("重开 Fsck: %v", err)
	} else {
		t.Logf("并发场景 fsck: %+v", fs)
	}
	n := int(written.Load())
	for i := 0; i < n; i++ {
		got, err := db2.Get(fmt.Sprintf("cf-%06d", i))
		if err != nil {
			t.Fatalf("重开读 cf-%06d: %v", i, err)
		}
		if string(got) != value {
			t.Fatalf("cf-%06d 值不一致（len=%d）", i, len(got))
		}
	}
}
