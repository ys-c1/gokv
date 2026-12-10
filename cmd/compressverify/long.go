package main

import (
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"runtime/debug"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"gokv/internal/compress"
)

// windowResult 是一个采样窗口的汇总。
type windowResult struct {
	Index       int     `json:"index"`
	WallMS      float64 `json:"wall_ms"`
	Writes      int64   `json:"writes"`
	AvgUS       float64 `json:"avg_us"`
	P50US       float64 `json:"p50_us"`
	P95US       float64 `json:"p95_us"`
	P99US       float64 `json:"p99_us"`
	MaxUS       float64 `json:"max_us"`
	Occupancy   float64 `json:"occupancy"`
	RSSMB       float64 `json:"rss_mb"`
	SealNsDelta int64   `json:"seal_ns_delta"`
}

type windowAcc struct {
	mu     sync.Mutex
	start  time.Time
	lat    durationStats
	writes int64
	seal0  int64
}

func newWindow(seal0 int64) *windowAcc {
	return &windowAcc{start: time.Now(), seal0: seal0}
}

func (w *windowAcc) record(d time.Duration) {
	w.mu.Lock()
	w.lat.record(d)
	w.writes++
	w.mu.Unlock()
}

// finalize 汇总窗口（调用时窗口已不再被写入）。occupancy 按压缩 worker
// 车道数归一：SealNs 是所有 worker 密封墙钟之和。
func finalizeWindow(idx int, w *windowAcc, sealNow int64, lanes int) windowResult {
	w.mu.Lock()
	p := w.lat.calc()
	writes := w.writes
	start := w.start
	w.mu.Unlock()
	wall := time.Since(start)
	sealDelta := sealNow - w.seal0
	occ := 0.0
	if wall > 0 && lanes > 0 {
		occ = float64(sealDelta) / float64(wall.Nanoseconds()) / float64(lanes)
	}
	return windowResult{
		Index:       idx,
		WallMS:      float64(wall.Milliseconds()),
		Writes:      writes,
		AvgUS:       nsToUs(p.Avg),
		P50US:       nsToUs(p.P50),
		P95US:       nsToUs(p.P95),
		P99US:       nsToUs(p.P99),
		MaxUS:       nsToUs(p.Max),
		Occupancy:   occ,
		RSSMB:       bytesToMB(currentRSSBytes()),
		SealNsDelta: sealDelta,
	}
}

// runLong 在 100% 高熵（不可压缩）负载下持续运行，验证 Auto 直通路径
// 在边界上长期不退化：每窗口 p99/占用/RSS 硬门、RSS 与延迟前后漂移门、
// 结束后全量回读 0 不一致、计数精确。
func runLong(args []string) int {
	fs := flag.NewFlagSet("long", flag.ContinueOnError)
	seconds := fs.Int("seconds", 40, "长稳时长（秒）")
	windowSec := fs.Int("window", 5, "采样窗口（秒）")
	writers := fs.Int("writers", 2, "并发写者数")
	rateMBps := fs.Float64("rate-mbps", 24, "总目标逻辑写入速率（MiB/s），用于限速")
	valueBytes := fs.Int("value-bytes", longValueBytes, "每条高熵记录的值字节数")
	compressWorkers := fs.Int("compress-workers", 4, "后台压缩 worker 数")
	dir := fs.String("dir", "reports/compress/run", "产物目录")
	out := fs.String("out", "reports/compress/long.json", "JSON 报告路径")
	memLimitMB := fs.Int("mem-limit-mb", 448, "Go 软内存上限")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if *windowSec <= 0 || *seconds < *windowSec {
		fmt.Fprintln(os.Stderr, "window 必须为正且 seconds >= window")
		return 2
	}
	if err := os.MkdirAll(*dir, 0o755); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 2
	}
	runtimeSetMemoryLimit := func(mb int) { debug.SetMemoryLimit(int64(mb) << 20) }
	runtimeSetMemoryLimit(*memLimitMB)

	rep := newReport("long-incompressible-boundary", map[string]any{
		"seconds":          *seconds,
		"window_sec":       *windowSec,
		"writers":          *writers,
		"compress_workers": *compressWorkers,
		"rate_mibps":       *rateMBps,
		"value_bytes":      *valueBytes,
		"workload":         "100% splitmix high-entropy records (kind=random)",
		"policy":           "auto-lz4-probe-raw-fallback",
		"rss_gate_mb":      512,
		"p99_gate_us":      25,
		"occup_gate":       0.60,
		"rss_drift":        0.15,
	})

	path := filepath.Join(*dir, "long-boundary.dat")
	sink, err := compress.NewFileSink(path)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 2
	}
	p := compress.NewPipeline(compress.Options{
		BlockTarget: 4096,
		Shards:      8,
		Workers:     *compressWorkers,
		Policy:      compress.PolicyAuto,
		Sink:        sink,
	})

	// 每个写者的限速间隔：总速率按写者均分，单条逻辑字节 ≈ 键 12 + 值长。
	recBytes := float64(12 + *valueBytes)
	perWriterBps := *rateMBps * (1 << 20) / float64(*writers)
	pace := time.Duration(recBytes / perWriterBps * float64(time.Second))
	if pace < time.Microsecond {
		pace = time.Microsecond
	}
	fmt.Printf("long: duration=%ds window=%ds writers=%d pace=%s/record target=%.1fMiB/s\n",
		*seconds, *windowSec, *writers, pace, *rateMBps)

	var seqCounter uint64
	var writeErrors int64
	stop := make(chan struct{})
	var writeWg sync.WaitGroup
	cur := newWindow(p.Metrics().Snapshot().SealNs)
	var winMu sync.Mutex
	var windows []windowResult

	deadline := time.Now().Add(time.Duration(*seconds) * time.Second)
	windowDur := time.Duration(*windowSec) * time.Second

	for w := 0; w < *writers; w++ {
		writeWg.Add(1)
		go func(wid int) {
			defer writeWg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				seq := atomic.AddUint64(&seqCounter, 1)
				k := randomKey(seq)
				v := sealedValueSized(uint16(wid), seq, kindRandom, *valueBytes)
				t0 := time.Now()
				if werr := p.Write(k, v); werr != nil {
					atomic.AddInt64(&writeErrors, 1)
					fmt.Fprintf(os.Stderr, "long write w=%d seq=%d: %v\n", wid, seq, werr)
					return
				}
				d := time.Since(t0)
				winMu.Lock()
				cur.record(d)
				winMu.Unlock()
				time.Sleep(pace)
			}
		}(w)
	}

	// 主协程按窗口边界轮换；最后一个窗口覆盖到 deadline，停止写者后汇总。
	start := time.Now()
	wi := 0
	for {
		boundary := start.Add(time.Duration(wi+1) * windowDur)
		end := boundary
		if end.After(deadline) {
			end = deadline
		}
		time.Sleep(time.Until(end))
		if !boundary.Before(deadline) {
			break
		}
		winMu.Lock()
		w := cur
		cur = newWindow(p.Metrics().Snapshot().SealNs)
		winMu.Unlock()
		windows = append(windows, finalizeWindow(wi, w, p.Metrics().Snapshot().SealNs, *compressWorkers))
		wi++
	}
	close(stop)
	writeWg.Wait()

	winMu.Lock()
	last := cur
	winMu.Unlock()
	windows = append(windows, finalizeWindow(wi, last, p.Metrics().Snapshot().SealNs, *compressWorkers))

	if err := p.Close(); err != nil {
		fmt.Fprintln(os.Stderr, "long close:", err)
		return 2
	}
	finalSnap := p.Metrics().Snapshot()
	fileSizeBytes, _ := fileSize(path)
	peakRSS := peakRSSBytes()

	fmt.Printf("long: records=%d errors=%d blocks=%d none=%d fallback=%d lz4=%d file=%.1fMB peakRSS=%.1fMB windows=%d\n",
		seqCounter, writeErrors, finalSnap.Blocks, finalSnap.CodecNone, finalSnap.FallbackRaw, finalSnap.CodecLZ4,
		bytesToMB(fileSizeBytes), bytesToMB(peakRSS), len(windows))
	for _, wres := range windows {
		fmt.Printf("  win%02d wall=%5.1fs writes=%7d p99=%6.2fus occ=%.3f rss=%6.1fMB max=%6.1fus\n",
			wres.Index, wres.WallMS/1000, wres.Writes, wres.P99US, wres.Occupancy, wres.RSSMB, wres.MaxUS)
	}

	// 终态全量回读：每条高熵记录都必须能重算比对。
	reader, err := compress.OpenContainer(path)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 2
	}
	var scanned, mismatches, checksumBad int64
	_, scannedRecords, scanErr := reader.ForEachRecord(func(key, value []byte) error {
		scanned++
		pr, ok := parseSealedSized(value, *valueBytes)
		if !ok || pr.Kind != kindRandom {
			checksumBad++
			return nil
		}
		if string(key) != string(randomKey(pr.Seq)) ||
			!bytesEqual(value, sealedValueSized(pr.Writer, pr.Seq, kindRandom, *valueBytes)) {
			mismatches++
		}
		return nil
	})
	reader.Close()
	if scanErr != nil {
		fmt.Fprintln(os.Stderr, "long 回读失败:", scanErr)
		return 2
	}

	// ---- 窗口级硬门 ----
	allWindowsOK := true
	for _, wres := range windows {
		// 样本太少的尾窗不参与延迟门（限速停止瞬间），但仍记录。
		meaningful := wres.Writes >= 1000
		p99OK := !meaningful || wres.P99US <= 25
		occOK := wres.Occupancy <= 0.60
		rssOK := wres.RSSMB > 0 && wres.RSSMB <= 512
		if meaningful && (!p99OK || !occOK || !rssOK) {
			allWindowsOK = false
		}
		rep.addf(fmt.Sprintf("window_%02d_p99_latency", wres.Index),
			"高熵边界每窗口单条 p99 ≤ 25μs", "p99 <= 25 us", "us", wres.P99US,
			meaningful, p99OK,
			fmt.Sprintf("writes=%d avg=%.2fus max=%.1fus", wres.Writes, wres.AvgUS, wres.MaxUS))
		rep.addf(fmt.Sprintf("window_%02d_occupancy", wres.Index),
			"高熵边界每窗口压缩占用 ≤ 60%", "occ <= 0.60", "ratio", wres.Occupancy,
			true, occOK, fmt.Sprintf("seal=%dns / wall=%.0fms", wres.SealNsDelta, wres.WallMS))
		rep.addf(fmt.Sprintf("window_%02d_rss", wres.Index),
			"每窗口当前 RSS ≤ 512MB", "rss <= 512 MB", "MB", wres.RSSMB,
			true, rssOK, fmt.Sprintf("窗口采样 VmRSS=%.1fMB", wres.RSSMB))
	}

	// ---- 漂移门：前后段 RSS 中位数与平均延迟对比 ----
	rssDrift := 0.0
	latDrift := 0.0
	if len(windows) >= 4 {
		first := windows[:len(windows)/3]
		last := windows[len(windows)-len(windows)/3:]
		rssDrift = medianFloat(collectRSS(last))/medianFloat(collectRSS(first)) - 1
		firstAvg := meanFloat(collectAvg(first))
		lastAvg := meanFloat(collectAvg(last))
		if firstAvg > 0 {
			latDrift = lastAvg/firstAvg - 1
		}
	}
	rssDriftPass := rssDrift <= 0.15
	latDriftPass := latDrift <= 0.5 // 后段平均延迟相对前段恶化不超过 50%（长期不退化）
	rep.addf("long_rss_drift",
		"长期运行 RSS 前后段中位数漂移 ≤ +15%（无泄漏/不退化）",
		"last/first - 1 <= 0.15", "ratio", rssDrift,
		true, rssDriftPass,
		"按窗口 RSS 中位数比较")
	rep.addf("long_latency_drift",
		"长期运行后段平均延迟相对前段恶化 ≤ 50%",
		"lastAvg/firstAvg - 1 <= 0.5", "ratio", latDrift,
		true, latDriftPass,
		"按窗口 avg us 比较")

	rep.addf("long_peak_rss_mb",
		"长稳进程峰值 RSS ≤ 512MB", "Maxrss <= 512 MB", "MB", bytesToMB(peakRSS),
		true, peakRSS > 0 && peakRSS <= 512<<20,
		fmt.Sprintf("rusage Maxrss=%.1fMB；文件=%.1fMB（落盘不驻留）", bytesToMB(peakRSS), bytesToMB(fileSizeBytes)))

	rep.addf("long_incompressible_passthrough",
		"极低可压缩性边界全部走直通，不硬压、不膨胀",
		"CodecNone == Blocks 且 FallbackRaw == Blocks", "blocks", float64(finalSnap.CodecNone),
		true, finalSnap.CodecNone == finalSnap.Blocks && finalSnap.FallbackRaw == finalSnap.Blocks && finalSnap.CodecLZ4 == 0,
		fmt.Sprintf("blocks=%d none=%d fallback=%d lz4=%d", finalSnap.Blocks, finalSnap.CodecNone, finalSnap.FallbackRaw, finalSnap.CodecLZ4))

	rep.addf("long_counter_exact",
		"长稳并发写入计数精确、无错误",
		"Writes == 总序号 且 Errors == 0", "count", float64(finalSnap.Writes),
		true, finalSnap.Writes == int64(seqCounter) && finalSnap.Errors == 0 && writeErrors == 0,
		fmt.Sprintf("原子 Writes=%d 序号=%d pipelineErrors=%d workerErrors=%d",
			finalSnap.Writes, seqCounter, finalSnap.Errors, writeErrors))

	rep.addf("long_read_consistency",
		"长稳结束后全量回读高熵记录，内容与生成时逐字节一致",
		"mismatch = 0", "count", float64(mismatches+checksumBad),
		true, mismatches == 0 && checksumBad == 0 && int64(scannedRecords) == int64(seqCounter),
		fmt.Sprintf("扫描块/记录=%d/%d（序号=%d）不一致=%d 校验坏=%d 容器解码错误=%v",
			scanned, scannedRecords, seqCounter, mismatches, checksumBad, scanErr))

	rep.Extra = map[string]any{
		"windows":         windows,
		"seq_counter":     seqCounter,
		"file_bytes":      fileSizeBytes,
		"peak_rss_mb":     bytesToMB(peakRSS),
		"rss_drift":       rssDrift,
		"latency_drift":   latDrift,
		"all_windows_ok":  allWindowsOK,
		"scanned_records": scannedRecords,
		"mismatches":      mismatches,
	}

	rep.printChecks()
	if err := rep.write(*out); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 2
	}
	fmt.Printf("long 报告已写入 %s (pass=%v)\n", *out, rep.Pass)
	if !rep.Pass {
		return 1
	}
	return 0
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

func collectRSS(ws []windowResult) []float64 {
	out := make([]float64, 0, len(ws))
	for _, w := range ws {
		out = append(out, w.RSSMB)
	}
	return out
}

func collectAvg(ws []windowResult) []float64 {
	out := make([]float64, 0, len(ws))
	for _, w := range ws {
		out = append(out, w.AvgUS)
	}
	return out
}

func medianFloat(xs []float64) float64 {
	if len(xs) == 0 {
		return 0
	}
	s := append([]float64(nil), xs...)
	sort.Float64s(s)
	return s[len(s)/2]
}

func meanFloat(xs []float64) float64 {
	if len(xs) == 0 {
		return 0
	}
	var sum float64
	for _, x := range xs {
		sum += x
	}
	return sum / float64(len(xs))
}
