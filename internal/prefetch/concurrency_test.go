package prefetch

import (
	"bytes"
	"sync"
	"sync/atomic"
	"testing"
)

// TestConcurrentReadCounters 用 16 个 goroutine 并发读同一引擎，
// 交叉重叠的访问会制造重复候选与在途去重。结束后核对：
// 无错误、计数恒等式成立、Observer 独立计数与 Stats 完全一致。
// 配合 `go test -race` 运行。
func TestConcurrentReadCounters(t *testing.T) {
	trace, measured := burstTrace(20_000, 0.05, 3, 7, 50_000)
	t.Logf("并发负载实测顺序度=%.4f", measured)

	src := newSynthSource(4096, 0)
	obs := &atomicObserver{}
	e, err := New(Config{
		Source:      src,
		BudgetBytes: 64 << 20,
		Async:       true,
		Workers:     8,
		Observer:    obs.on,
	})
	if err != nil {
		t.Fatal(err)
	}

	const workers = 16
	const perWorker = 2000
	var errCount atomic.Int64
	var wg sync.WaitGroup
	for g := 0; g < workers; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < perWorker; i++ {
				// 所有 worker 沿同一条序列、带不同偏移推进，
				// 制造对相同块的并发访问与预取竞争。
				id := trace[(g+i)%len(trace)]
				if _, err := e.Read(id); err != nil {
					errCount.Add(1)
					return
				}
			}
		}(g)
	}
	wg.Wait()
	e.Drain()

	if n := errCount.Load(); n != 0 {
		t.Fatalf("并发读出现 %d 个错误", n)
	}
	st := e.Stats()
	if st.Reads != workers*perWorker {
		t.Fatalf("Reads 计数错误：%d，期望 %d", st.Reads, workers*perWorker)
	}
	if !st.InvariantOK() {
		t.Fatalf("并发后计数恒等式不成立：%+v", st)
	}
	if obs.issued.Load() != st.PrefetchIssued ||
		obs.used.Load() != st.PrefetchUsed ||
		obs.wasted.Load() != st.PrefetchWasted ||
		obs.demand.Load() != st.Reads {
		t.Fatalf("并发下 Observer 与 Stats 计数不一致：obs=%+v stats=%+v", obs, st)
	}
	t.Logf("并发计数正确：reads=%d issued=%d used=%d wasted=%d unused=%d U=%.3f",
		st.Reads, st.PrefetchIssued, st.PrefetchUsed, st.PrefetchWasted,
		st.UnusedResidentBlocks, st.Utilization)
	if err := e.Close(); err != nil {
		t.Fatal(err)
	}
}

// TestConcurrentReadWriteConsistency 并发读 + 写穿透/失效：
// 任何一次读都必须拿到完整、内容自洽的块；收尾后引擎读到的内容
// 必须与设备当前内容逐字节一致（写后读到的是新数据）。
func TestConcurrentReadWriteConsistency(t *testing.T) {
	dev := newMemDevice(64, 4096, 123)
	e, err := New(Config{
		Source:      dev,
		BudgetBytes: 200 << 20,
		Async:       true,
		Workers:     4,
	})
	if err != nil {
		t.Fatal(err)
	}

	// 初始内容统一为 0x01，便于读者校验“整块同值”。
	initial := bytes.Repeat([]byte{0x01}, 4096)
	for id := int64(0); id < 64; id++ {
		if err := e.Write(id, initial); err != nil {
			t.Fatal(err)
		}
	}

	var errCount atomic.Int64
	var wg sync.WaitGroup

	// 2 个写者：反复把块写成带版本号的统一填充。
	for w := 0; w < 2; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			var ver byte = byte(w * 10)
			for i := 0; i < 120; i++ {
				id := int64((w*7 + i*3) % 64)
				payload := bytes.Repeat([]byte{ver}, 4096)
				if err := e.Write(id, payload); err != nil {
					errCount.Add(1)
					return
				}
				ver++
			}
		}(w)
	}

	// 8 个读者：读到的每一块必须长度正确且整块同值（无撕裂/无损坏）。
	for r := 0; r < 8; r++ {
		wg.Add(1)
		go func(r int) {
			defer wg.Done()
			for i := 0; i < 400; i++ {
				id := int64((r*13 + i*5) % 64)
				b, err := e.Read(id)
				if err != nil {
					errCount.Add(1)
					return
				}
				if len(b) != 4096 {
					errCount.Add(1)
					return
				}
				for _, c := range b {
					if c != b[0] {
						errCount.Add(1)
						return
					}
				}
			}
		}(r)
	}
	wg.Wait()
	e.Drain()

	if n := errCount.Load(); n != 0 {
		t.Fatalf("并发读写期间出现 %d 个一致性/错误事件", n)
	}

	// 收尾一致性扫描：引擎（缓存或重读）必须等于设备当前内容。
	for id := int64(0); id < 64; id++ {
		got, err := e.Read(id)
		if err != nil {
			t.Fatalf("收尾 Read(%d): %v", id, err)
		}
		want, err := dev.directRead(id)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(got, want) {
			t.Fatalf("块 %d 写后读不一致", id)
		}
	}
	if !e.Stats().InvariantOK() {
		t.Fatalf("读写并发后计数恒等式不成立：%+v", e.Stats())
	}
	if err := e.Close(); err != nil {
		t.Fatal(err)
	}
}
