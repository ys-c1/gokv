package engine

import (
	"fmt"
	"sync"
	"testing"
	"time"
)

// TestConcurrentReadWriteCompaction 在 -race 下跑并发读/写/删与后台整理，
// 验证版本换装、表关闭与块缓存路径无数据竞争、无 panic、无错误。
func TestConcurrentReadWriteCompaction(t *testing.T) {
	if testing.Short() {
		t.Skip("short 模式跳过并发压力")
	}
	dir := t.TempDir()
	o := DefaultOptions(dir)
	o.MemtableBytes = 256 << 10
	o.LevelBaseBytes = 256 << 10
	o.L0Trigger = 2
	o.CompactInterval = 20 * time.Millisecond
	o.SwitchGap = 100 * time.Millisecond
	o.BlockCacheBytes = 8 << 20
	o.SyncWrites = false
	o.Background = true

	db, err := Open(dir, o)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	const keys = 8000
	for n := 0; n < keys; n++ {
		if err := db.Put(KeyOf(n), CanonicalValue(n, 64)); err != nil {
			t.Fatal(err)
		}
	}

	var wg sync.WaitGroup
	stop := make(chan struct{})
	bad := make(chan string, 16)

	// 8 个读者持续校验标准值（删除周期内可能 NotFound，属正常）。
	for r := 0; r < 8; r++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			rng := splitMix64(uint64(id+1) * 0x9e3779b9)
			for {
				select {
				case <-stop:
					return
				default:
				}
				rng = splitMix64(rng)
				n := int(rng % keys)
				v, gerr := db.Get(KeyOf(n))
				if gerr == nil && !CheckValue(n, v, 64) {
					select {
					case bad <- fmt.Sprintf("读者 %d 读到错误值 n=%d", id, n):
					default:
					}
					return
				}
			}
		}(r)
	}

	// 4 个写者反复覆盖标准值。
	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			rng := splitMix64(uint64(id+1)*0xbf58476d + 1)
			for {
				select {
				case <-stop:
					return
				default:
				}
				rng = splitMix64(rng)
				n := int(rng % keys)
				if werr := db.Put(KeyOf(n), CanonicalValue(n, 64)); werr != nil {
					select {
					case bad <- fmt.Sprintf("写者 %d: %v", id, werr):
					default:
					}
					return
				}
			}
		}(w)
	}

	// 1 个协程周期性删除/重建前 200 个键，制造墓碑与旧版本竞争。
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
			}
			for n := 0; n < 200; n++ {
				_ = db.Delete(KeyOf(n))
			}
			time.Sleep(20 * time.Millisecond)
			for n := 0; n < 200; n++ {
				_ = db.Put(KeyOf(n), CanonicalValue(n, 64))
			}
			time.Sleep(20 * time.Millisecond)
		}
	}()

	time.Sleep(6 * time.Second)
	close(stop)
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("并发 goroutine 未在超时内退出")
	}
	close(bad)
	for msg := range bad {
		t.Error(msg)
	}

	if err := db.Drain(nil, 30*time.Second); err != nil {
		t.Fatal(err)
	}
	m := db.Metrics()
	t.Logf("并发压力完成：reads=%d readErrors=%d compactions=%d switches=%d",
		m.Reads, m.ReadErrors, m.Compactions, m.SelectSwitches)
	if m.ReadErrors != 0 {
		t.Fatalf("读错误计数 %d", m.ReadErrors)
	}
}
