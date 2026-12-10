package main

import (
	"errors"
	"fmt"
	"math/rand"
	"time"

	gokv "gokv"
	"gokv/internal/model"
)

func cmdRead(args []string) error {
	fs := parseFlags("read", args)
	dir := fs.String("dir", defaultDataDir, "数据目录")
	phase := fs.String("phase", "pre", "阶段标签：pre|post")
	keys := fs.Int("keys", 500000, "数据集键数量（与 build 一致）")
	vlen := fs.Int("vallen", 96, "值字节数（与 build 一致）")
	queries := fs.Int("queries", 100000, "正式测量查询数")
	warmup := fs.Int("warmup", 20000, "预热查询数（不计入指标，但暖化缓存）")
	seed := fs.Int64("seed", 28795, "查询序列种子（pre/post 必须相同）")
	windowQ := fs.Int("window", 10000, "每个统计窗口的查询数")
	rateQPS := fs.Int("rate", 0, "固定请求速率 QPS（0=不限速；>0 时按该速率发请求，使单位时间磁盘读对比不受调度抖动影响）")
	cacheMB := fs.Int64("cache-mb", 96, "块缓存字节预算 MB")
	memMB := fs.Int("mem-mb", 32, "内存表上限 MB")
	memLimitMB := fs.Int64("memlimit-mb", 384, "Go 软内存上限 MB")
	out := fs.String("out", "", "结果 JSON 输出路径")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *queries <= 0 || *windowQ <= 0 {
		return fmt.Errorf("queries/window 必须为正")
	}
	setMemoryLimitMB(*memLimitMB)

	rssPeakPtr, stopRSS := startRSSSampler(20 * time.Millisecond)
	defer stopRSS()

	opts := gokv.DefaultOptions(*dir)
	opts.BlockCacheBytes = *cacheMB << 20
	opts.MemtableBytes = *memMB << 20
	opts.ReadOnly = true // 纯读阶段静止数据集，排除后台压缩的 I/O 干扰
	st, err := gokv.OpenWithOptions(*dir, opts)
	if err != nil {
		return err
	}
	openMetrics := st.Metrics()
	procIOStart := readProcIO()
	rng := rand.New(rand.NewSource(*seed))
	nextIndex := func() int {
		if rng.Intn(10) == 0 {
			// 10% 查询不存在的键（索引落在 [keys, 2*keys)）。
			return *keys + rng.Intn(*keys)
		}
		return rng.Intn(*keys)
	}

	// 预热：与正式批次使用同一发生器的前 warmup 个序列。
	for i := 0; i < *warmup; i++ {
		idx := nextIndex()
		_, _ = st.Get(keyFor(idx))
	}
	// 清零计数：正式窗口只统计测量批次；缓存已被预热成相同状态。
	st.ResetCounters()

	winCount := (*queries + *windowQ - 1) / *windowQ
	wins := make([]Window, 0, winCount)
	winLat := make([][]int64, winCount)
	winStart := make([]time.Time, winCount)
	winIOStart := make([]int64, winCount)
	for i := range winLat {
		winLat[i] = make([]int64, 0, *windowQ)
	}

	var allLat []int64
	allLat = make([]int64, 0, *queries)
	var found, notFound, badValues, otherErrors int64
	var firstErr string

	// 可选固定速率：让 pre/post 的单位时间请求负载一致，
	// 此时“单位时间磁盘读次数”之比等于每查询读次数之比，不受调度抖动影响。
	var paceC <-chan time.Time
	var paceTicker *time.Ticker
	if *rateQPS > 0 {
		interval := time.Second / time.Duration(*rateQPS)
		if interval < time.Microsecond {
			interval = time.Microsecond
		}
		paceTicker = time.NewTicker(interval)
		defer paceTicker.Stop()
		paceC = paceTicker.C
	}

	runStart := time.Now()
	for qi := 0; qi < *queries; qi++ {
		if paceC != nil {
			<-paceC
		}
		wi := qi / *windowQ
		if qi%*windowQ == 0 {
			winStart[wi] = time.Now()
			winIOStart[wi] = st.IO().Snapshot().Reads
		}
		idx := nextIndex()
		key := keyFor(idx)
		t0 := time.Now()
		v, gerr := st.Get(key)
		d := time.Since(t0)
		ns := d.Nanoseconds()
		allLat = append(allLat, ns)
		winLat[wi] = append(winLat[wi], ns)

		switch {
		case gerr == nil:
			found++
			if idx < *keys {
				want := valueFor(idx, *vlen)
				if len(v) != len(want) || !bytesEqual(v, want) {
					badValues++
				}
			}
		case errors.Is(gerr, model.ErrNotFound):
			notFound++
		default:
			otherErrors++
			if firstErr == "" {
				firstErr = gerr.Error()
			}
		}

		if qi%*windowQ == *windowQ-1 || qi == *queries-1 {
			m := st.Metrics()
			// 窗口内的读次数用累计差分（Reads 为全局累计）。
			readsNow := m.IO.Reads
			wq := len(winLat[wi])
			p := percentiles(winLat[wi])
			w := Window{
				Index:       wi,
				Queries:     wq,
				ElapsedMS:   float64(time.Since(winStart[wi]).Microseconds()) / 1000,
				P99NS:       p.P99,
				DiskReads:   readsNow - winIOStart[wi],
				CacheHits:   m.IO.CacheHits, // 累计值，报告里以总量为准
				CacheMisses: m.IO.CacheMisses,
				BloomSkips:  m.IO.BloomSkips,
				NotFound:    0,
				BadValues:   0,
			}
			w.ReadsPerQuery = float64(w.DiskReads) / float64(w.Queries)
			wins = append(wins, w)
		}
	}
	elapsed := time.Since(runStart)
	finalMetrics := st.Metrics()
	procIOEnd := readProcIO()
	rssHWM := readRSSHWMKB()
	rssPeakVal := rssPeakPtr.Load()
	stopRSS()

	if err := st.Close(); err != nil {
		return err
	}

	// 用最终累计计数重算每个窗口的磁盘读差分（上面的窗口采样在
	// 多窗口场景下 CacheHits 等是累计值；磁盘读差分已在循环内取）。
	p := percentiles(allLat)
	res := PhaseResult{
		Kind:      "read-phase",
		Phase:     *phase,
		Dir:       *dir,
		Seed:      *seed,
		RateQPS:   *rateQPS,
		Keys:      *keys,
		ValueLen:  *vlen,
		Warmup:    *warmup,
		Queries:   *queries,
		CacheMB:   *cacheMB,
		MemMB:     *memMB,
		ElapsedMS: float64(elapsed.Microseconds()) / 1000,
		QPS:       float64(*queries) / elapsed.Seconds(),
		Latency:   p,
		Windows:   wins,
		IO:        finalMetrics.IO,
		Cache:     finalMetrics.Cache,
		Levels:    finalMetrics.Levels,
		RSSPeakKB: rssPeakVal,
		RSSHWMKB:  rssHWM,
		ProcIO: ProcIO{
			Syscr:     procIOEnd.Syscr - procIOStart.Syscr,
			ReadBytes: procIOEnd.ReadBytes - procIOStart.ReadBytes,
			Rchar:     procIOEnd.Rchar - procIOStart.Rchar,
		},
		Found:       found,
		NotFound:    notFound,
		BadValues:   badValues,
		OtherErrors: otherErrors,
		FirstErr:    firstErr,
	}
	_ = openMetrics

	fmt.Printf("[read:%s] q=%d warm=%d elapsed=%.2fs qps=%.0f p99=%.3fms p999=%.3fms max=%.3fms\n",
		*phase, *queries, *warmup, res.ElapsedMS/1000, res.QPS,
		float64(p.P99)/1e6, float64(p.P999)/1e6, float64(p.Max)/1e6)
	fmt.Printf("[read:%s] disk_reads=%d (%.4f/query) read_bytes=%.2fMB cache hit/miss=%d/%d bloom_skips=%d\n",
		*phase, finalMetrics.IO.Reads, float64(finalMetrics.IO.Reads)/float64(*queries),
		float64(finalMetrics.IO.ReadBytes)/(1<<20),
		finalMetrics.IO.CacheHits, finalMetrics.IO.CacheMisses, finalMetrics.IO.BloomSkips)
	fmt.Printf("[read:%s] rss peak=%dKB hwm=%dKB (limit 409600KB) found=%d notfound=%d bad=%d otherErr=%d\n",
		*phase, rssPeakVal, rssHWM, found, notFound, badValues, otherErrors)
	for _, w := range wins {
		fmt.Printf("  win#%02d q=%5d p99=%7.3fms diskReads=%5d reads/q=%.3f\n",
			w.Index, w.Queries, float64(w.P99NS)/1e6, w.DiskReads, w.ReadsPerQuery)
	}

	if *out != "" {
		return writeJSON(*out, res)
	}
	return nil
}

func bytesEqual(a, b []byte) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}
