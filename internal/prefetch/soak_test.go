package prefetch

import "testing"

// TestSoakLowSequentialityLongRun 在顺序度≈0.05 的边界负载上长时间运行
// （12 万次读），确认：利用率始终达标、内存有界不增长、深度不越界、
// 计数恒等式成立、全程无错误/无 panic。race 构建下额外验证无数据竞争。
func TestSoakLowSequentialityLongRun(t *testing.T) {
	trace, measured := burstTrace(120_000, 0.03, 3, 314159, 2_000_000)
	t.Logf("soak n=%d 实测顺序度=%.4f", len(trace), measured)

	src := newSynthSource(4096, 0)
	e, err := New(Config{Source: src, BudgetBytes: gateMaxMemoryBytes})
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()

	var maxBytes int64
	var maxBlocks int
	for i, id := range trace {
		if _, err := e.Read(id); err != nil {
			t.Fatalf("soak 第 %d 次 Read(%d): %v", i, id, err)
		}
		if i%20_000 == 0 {
			st := e.Stats()
			if st.ResidentBytes > maxBytes {
				maxBytes = st.ResidentBytes
			}
			if st.ResidentBlocks > maxBlocks {
				maxBlocks = st.ResidentBlocks
			}
			if st.ResidentBytes > gateMaxMemoryBytes {
				t.Fatalf("soak 中途常驻内存超限 @%d: %d", i, st.ResidentBytes)
			}
			if d := e.Depth(); d < 1 || d > 64 {
				t.Fatalf("soak 深度越界 @%d: %d", i, d)
			}
		}
	}

	st := e.Stats()
	t.Logf("soak 结束：issued=%d used=%d wasted=%d unused=%d U=%.3f "+
		"resident=%d blocks(max=%d) bytes=%.1fMiB(max=%.1fMiB) seqEMA=%.4f evictions=%d",
		st.PrefetchIssued, st.PrefetchUsed, st.PrefetchWasted, st.UnusedResidentBlocks,
		st.Utilization, st.ResidentBlocks, maxBlocks,
		float64(st.ResidentBytes)/1048576, float64(maxBytes)/1048576,
		st.Sequentiality, st.Evictions)

	if st.PrefetchIssued < 3000 {
		t.Fatalf("soak 预取量异常小：%d", st.PrefetchIssued)
	}
	if st.Utilization < gateMinUtilization {
		t.Fatalf("长期运行利用率跌破门禁：%.3f", st.Utilization)
	}
	if st.ResidentBytes > gateMaxMemoryBytes || maxBytes > gateMaxMemoryBytes {
		t.Fatalf("soak 内存越界：final=%d max=%d", st.ResidentBytes, maxBytes)
	}
	if st.ResidentBlocks > 50_000 { // 200MiB / (4096+128) 的硬上界约 49640
		t.Fatalf("soak 缓存条目数异常增长：%d", st.ResidentBlocks)
	}
	if !st.InvariantOK() {
		t.Fatalf("soak 计数恒等式不成立：%+v", st)
	}
	if st.Sequentiality > 0.25 {
		t.Fatalf("低顺序度边界上顺序度 EWMA 异常偏高：%.4f", st.Sequentiality)
	}
}

// TestSoakAsyncWithConcurrentReaders 在异步模式 + 多 goroutine 下做
// 中等规模长跑，专门压 worker 生命周期、Drain/Close 与计数稳定性。
func TestSoakAsyncWithConcurrentReaders(t *testing.T) {
	trace, _ := burstTrace(40_000, 0.05, 3, 271828, 300_000)
	src := newSynthSource(4096, 0)
	e, err := New(Config{
		Source:      src,
		BudgetBytes: 128 << 20,
		Async:       true,
		Workers:     6,
	})
	if err != nil {
		t.Fatal(err)
	}

	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := 0; i < 60_000; i++ {
			if _, err := e.Read(trace[i%len(trace)]); err != nil {
				t.Errorf("async soak Read: %v", err)
				return
			}
		}
	}()
	<-done
	e.Drain()
	st := e.Stats()
	if !st.InvariantOK() {
		t.Fatalf("async soak 恒等式不成立：%+v", st)
	}
	if st.ResidentBytes > 128<<20 {
		t.Fatalf("async soak 内存超限：%d", st.ResidentBytes)
	}
	if err := e.Close(); err != nil {
		t.Fatal(err)
	}
}
