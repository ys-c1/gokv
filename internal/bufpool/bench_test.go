// Package bufpool 的基准：200 个 goroutine 持续取还 64KiB 块，
// 观察复用率、分配次数与单次取块耗时。
//
// 运行：go test -bench=. -benchmem ./internal/bufpool/
package bufpool

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
)

// BenchmarkBufPool 固定 200 个 goroutine 跑满 b.N 次取还，
// 每次持有缓冲做一小段写读（模拟读路径），预算取 400MiB。
func BenchmarkBufPool(b *testing.B) {
	p, err := New(Config{BlockSize: blockBytes, MaxBytes: memBudget, Waiters: concurrency})
	if err != nil {
		b.Fatal(err)
	}
	defer p.Close()

	const workers = concurrency
	var ops atomic.Int64
	var wg sync.WaitGroup
	wg.Add(workers)
	for i := 0; i < workers; i++ {
		go func() {
			defer wg.Done()
			ctx := context.Background()
			for ops.Add(1) <= int64(b.N) {
				buf, err := p.Get(ctx)
				if err != nil {
					continue
				}
				buf[0] = 1
				_ = buf[0]
				_ = p.Put(buf)
			}
		}()
	}
	wg.Wait()

	st := p.Stats()
	b.ReportMetric(st.ReuseRate, "reuse")
	b.ReportMetric(float64(st.Allocs), "allocs")
	b.ReportMetric(float64(st.Waits), "waits")
}
