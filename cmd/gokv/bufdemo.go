package main

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"gokv/internal/bufpool"
)

// bufDemo 复现题面场景：200 并发、400MB 预算、64KiB 块，
// 每轮写入后读回校验，输出申请失败数、复用率、常驻内存与取块 p99。
func bufDemo() error {
	const (
		workers = 200
		rounds  = 400
		bs      = 64 << 10
		budget  = int64(400) << 20
	)
	p, err := bufpool.New(bufpool.Config{
		BlockSize: bs,
		MaxBytes:  budget,
		Waiters:   workers,
	})
	if err != nil {
		return err
	}
	defer p.Close()

	ctx := context.Background()
	var fails, mismatches int64
	lat := make([]time.Duration, workers*rounds)
	var idx int64
	var wg sync.WaitGroup
	wg.Add(workers)
	for g := 0; g < workers; g++ {
		go func(g int) {
			defer wg.Done()
			payload := make([]byte, 256)
			for r := 0; r < rounds; r++ {
				start := time.Now()
				b, err := p.Get(ctx)
				slot := int(atomic.AddInt64(&idx, 1)) - 1
				lat[slot] = time.Since(start)
				if err != nil {
					atomic.AddInt64(&fails, 1)
					continue
				}
				for i := range payload {
					payload[i] = byte(g*31 + r*7 + i)
				}
				copy(b, payload)
				for i := range payload {
					if b[i] != payload[i] {
						atomic.AddInt64(&mismatches, 1)
						break
					}
				}
				if err := p.Put(b); err != nil {
					atomic.AddInt64(&fails, 1)
				}
			}
		}(g)
	}
	wg.Wait()

	st := p.Stats()
	var p99 time.Duration
	var seen []time.Duration
	for _, d := range lat {
		if d > 0 {
			seen = append(seen, d)
		}
	}
	if len(seen) > 0 {
		for i := 1; i < len(seen); i++ {
			for j := i; j > 0 && seen[j] < seen[j-1]; j-- {
				seen[j], seen[j-1] = seen[j-1], seen[j]
			}
		}
		p99 = seen[len(seen)*99/100]
	}

	fmt.Printf("并发=%d 轮次=%d\n", workers, rounds)
	fmt.Printf("申请失败=%d 读回不一致=%d\n", fails, mismatches)
	fmt.Printf("复用率=%.4f 分配次数=%d 等待次数=%d\n", st.ReuseRate, st.Allocs, st.Waits)
	fmt.Printf("常驻=%.1fMiB / 上限 %.0fMiB 在用=%d 空闲=%d\n",
		float64(st.Resident)/(1<<20), float64(st.MaxBytes)/(1<<20), st.InUse, st.Free)
	fmt.Printf("取块 p99=%v\n", p99)
	return nil
}
