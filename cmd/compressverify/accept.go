package main

import (
	"bytes"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"sync"
	"sync/atomic"
	"time"

	"gokv/internal/compress"
)

// runAccept 跑修复版管线的全部题面硬门：
// 单条 p99≤25μs、压缩阶段占用≤60%、压缩率≥1.8x、磁盘/逻辑≤2x、
// 回读逐字节一致、并发计数精确且并发读 0 坏包、峰值 RSS≤512MB。
func runAccept(args []string) int {
	fs := flag.NewFlagSet("accept", flag.ContinueOnError)
	records := fs.Int("records", 300000, "主负载记录条数（结构化可压缩）")
	concurWriters := fs.Int("concur-writers", 16, "并发写 goroutine 数")
	concurPerWriter := fs.Int("concur-per-writer", 5000, "每个并发写者的记录数")
	dir := fs.String("dir", "reports/compress/run", "产物目录")
	out := fs.String("out", "reports/compress/accept.json", "JSON 报告路径")
	memLimitMB := fs.Int("mem-limit-mb", 448, "Go 软内存上限（给 512MB RSS 门留余量）")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if err := os.MkdirAll(*dir, 0o755); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 2
	}
	debug.SetMemoryLimit(int64(*memLimitMB) << 20)

	rep := newReport("accept-sla", map[string]any{
		"records":           *records,
		"concur_writers":    *concurWriters,
		"concur_per_writer": *concurPerWriter,
		"block_target":      4096,
		"shards":            8,
		"policy":            "auto-lz4-probe-raw-fallback",
		"value_size":        valueSize,
		"mem_limit_mb":      *memLimitMB,
		"latency_gate_us":   25,
		"occupancy_gate":    0.60,
		"ratio_gate_x":      1.8,
		"disk_gate_x":       2.0,
		"rss_gate_mb":       512,
	})

	processStartCPU := cpuTimeSeconds()
	wallStart := time.Now()

	// ============ Phase A：主负载：延迟 + 占用 + 压缩记账 + 落盘 ============
	onPath := filepath.Join(*dir, "accept-on.dat")
	onSink, err := compress.NewFileSink(onPath)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 2
	}
	p := compress.NewPipeline(compress.Options{
		BlockTarget: 4096,
		Shards:      8,
		Policy:      compress.PolicyAuto,
		Sink:        onSink,
	})

	lat := &durationStats{}
	runT0 := time.Now()
	for i := 0; i < *records; i++ {
		k := mainKey(uint64(i))
		v := sealedValue(0, uint64(i), kindStructured)
		t0 := time.Now()
		if werr := p.Write(k, v); werr != nil {
			fmt.Fprintf(os.Stderr, "主负载 write %d 失败: %v\n", i, werr)
			return 2
		}
		lat.record(time.Since(t0))
	}
	runElapsed := time.Since(runT0)
	if err := p.Close(); err != nil {
		fmt.Fprintln(os.Stderr, "close on pipeline:", err)
		return 2
	}
	pp := lat.calc()
	snap := p.Metrics().Snapshot()
	onSize, _ := fileSize(onPath)

	// 异步 worker 池：SealNs 是所有 worker 密封墙钟之和，按 worker 车道数
	// 与前台运行墙钟归一得到压缩阶段平均占用率。
	workers := p.Workers()
	lanes := float64(workers)
	occupancy := float64(snap.SealNs) / float64(runElapsed.Nanoseconds()) / lanes
	sealNsPerRecord := float64(snap.SealNs) / float64(*records)
	ratioWire := float64(snap.LogicalBytes) / float64(snap.CompressedBytes)
	ratioFile := float64(snap.LogicalBytes) / float64(onSize)
	diskPerLogical := float64(onSize) / float64(snap.LogicalBytes)

	fmt.Printf("accept-A: %d writes in %s (%.0f rec/s)\n", *records, runElapsed, float64(*records)/runElapsed.Seconds())
	fmt.Printf("accept-A: write(foreground) avg=%.3fus p50=%.3f p95=%.3f p99=%.3f p999=%.3f max=%.2f\n",
		nsToUs(pp.Avg), nsToUs(pp.P50), nsToUs(pp.P95), nsToUs(pp.P99), nsToUs(pp.P999), nsToUs(pp.Max))
	fmt.Printf("accept-A: seal/record=%.0fns laneOcc=%.3f ratioWire=%.3fx ratioFile=%.3fx disk/logical=%.3f blocks=%d lz4=%d none=%d fallback=%d workers=%d\n",
		sealNsPerRecord, occupancy, ratioWire, ratioFile, diskPerLogical, snap.Blocks, snap.CodecLZ4, snap.CodecNone, snap.FallbackRaw, workers)

	// ============ Phase B：同一负载关闭压缩的对照文件 ============
	offPath := filepath.Join(*dir, "accept-off.dat")
	offSink, err := compress.NewFileSink(offPath)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 2
	}
	po := compress.NewPipeline(compress.Options{
		BlockTarget: 4096,
		Shards:      8,
		Policy:      compress.PolicyNone,
		Sink:        offSink,
	})
	for i := 0; i < *records; i++ {
		if werr := po.Write(mainKey(uint64(i)), sealedValue(0, uint64(i), kindStructured)); werr != nil {
			fmt.Fprintln(os.Stderr, "raw 对照写入失败:", werr)
			return 2
		}
	}
	if err := po.Close(); err != nil {
		fmt.Fprintln(os.Stderr, "close off pipeline:", err)
		return 2
	}
	offSize, _ := fileSize(offPath)
	offOverOn := float64(offSize) / float64(onSize)
	fmt.Printf("accept-B: off=%dB on=%dB  off/on=%.2fx（关压缩相对块压缩的磁盘倍数）\n", offSize, onSize, offOverOn)

	// 释放对照阶段的 Go 堆，避免峰值 RSS 被两批数据叠加。
	po = nil
	p = nil
	runtime.GC()
	debugFreeOS()

	// ============ Phase C：落盘文件全量回读 + 逐字节一致性 ============
	reader, err := compress.OpenContainer(onPath)
	if err != nil {
		fmt.Fprintln(os.Stderr, "open container:", err)
		return 2
	}
	var mismatches, checksumBad int64
	scannedBlocks, scannedRecords, scanErr := reader.ForEachRecord(func(key, value []byte) error {
		pr, ok := parseSealed(value)
		if !ok {
			checksumBad++
			return nil
		}
		wantKey := string(mainKey(pr.Seq))
		wantVal := sealedValue(pr.Writer, pr.Seq, pr.Kind)
		if string(key) != wantKey || !bytes.Equal(value, wantVal) {
			mismatches++
		}
		return nil
	})
	reader.Close()
	if scanErr != nil {
		fmt.Fprintln(os.Stderr, "回读扫描失败:", scanErr)
		return 2
	}
	fmt.Printf("accept-C: scanned blocks=%d records=%d (metric blocks=%d) mismatch=%d checksumBad=%d\n",
		scannedBlocks, scannedRecords, snap.Blocks, mismatches, checksumBad)

	// ============ Phase D：并发写入 + 并发读 + 计数精确 ============
	cp := compress.NewPipeline(compress.Options{
		BlockTarget:  2048,
		Shards:       16,
		Policy:       compress.PolicyAuto,
		RetainBlocks: true,
	})
	var expectedLogical int64
	var badPackets, validatedReads int64
	stop := make(chan struct{})
	readWg := sync.WaitGroup{}
	for r := 0; r < 8; r++ {
		readWg.Add(1)
		go func(rid int) {
			defer readWg.Done()
			rng := newRNG(uint64(rid) + 777)
			for {
				select {
				case <-stop:
					return
				default:
				}
				frames := cp.SnapshotFrames()
				if len(frames) == 0 {
					continue
				}
				f := frames[rng.intn(len(frames))]
				b, derr := compress.DecodeBlock(f)
				if derr != nil {
					atomic.AddInt64(&badPackets, 1)
					return
				}
				_ = compress.ForEachRecord(b.Raw, func(key, value []byte) error {
					atomic.AddInt64(&validatedReads, 1)
					pr, ok := parseSealed(value)
					if !ok {
						atomic.AddInt64(&badPackets, 1)
						return nil
					}
					if string(key) != string(concurrencyKey(int(pr.Writer), int(pr.Seq))) ||
						!bytes.Equal(value, sealedValue(pr.Writer, pr.Seq, pr.Kind)) {
						atomic.AddInt64(&badPackets, 1)
					}
					return nil
				})
			}
		}(r)
	}

	writeWg := sync.WaitGroup{}
	for w := 0; w < *concurWriters; w++ {
		writeWg.Add(1)
		go func(wid int) {
			defer writeWg.Done()
			for i := 0; i < *concurPerWriter; i++ {
				k := concurrencyKey(wid, i)
				v := sealedValue(uint16(wid), uint64(i), kindStructured)
				atomic.AddInt64(&expectedLogical, int64(len(k)+len(v)))
				if werr := cp.Write(k, v); werr != nil {
					fmt.Fprintf(os.Stderr, "并发写 w=%d i=%d: %v\n", wid, i, werr)
					return
				}
			}
		}(w)
	}
	writeWg.Wait()
	close(stop)
	readWg.Wait()
	if err := cp.Close(); err != nil {
		fmt.Fprintln(os.Stderr, "close concur pipeline:", err)
		return 2
	}
	csnap := cp.Metrics().Snapshot()
	wantWrites := int64(*concurWriters * *concurPerWriter)

	var frameSum int64
	var finalRecords, finalMismatch int64
	for _, f := range cp.SnapshotFrames() {
		frameSum += int64(len(f))
		b, derr := compress.DecodeBlock(f)
		if derr != nil {
			fmt.Fprintln(os.Stderr, "最终帧解码失败:", derr)
			return 2
		}
		err := compress.ForEachRecord(b.Raw, func(key, value []byte) error {
			finalRecords++
			pr, ok := parseSealed(value)
			if !ok || string(key) != string(concurrencyKey(int(pr.Writer), int(pr.Seq))) ||
				!bytes.Equal(value, sealedValue(pr.Writer, pr.Seq, pr.Kind)) {
				finalMismatch++
			}
			return nil
		})
		if err != nil {
			fmt.Fprintln(os.Stderr, "最终扫描失败:", err)
			return 2
		}
	}
	fmt.Printf("accept-D: writes=%d want=%d logical=%d/%d compressed=%d frameSum=%d records=%d mismatch=%d badReadPackets=%d validatedReads=%d\n",
		csnap.Writes, wantWrites, csnap.LogicalBytes, expectedLogical, csnap.CompressedBytes, frameSum,
		finalRecords, finalMismatch, badPackets, validatedReads)

	// ============ Phase E：内存与进程 CPU ============
	runtime.GC()
	peakRSS := peakRSSBytes()
	cpuCores := (cpuTimeSeconds() - processStartCPU) / time.Since(wallStart).Seconds()
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	fmt.Printf("accept-E: peakRSS=%.1fMB heapAlloc=%.1fMB sys=%.1fMB processCPU=%.2f cores\n",
		bytesToMB(peakRSS), bytesToMB(int64(ms.HeapAlloc)), bytesToMB(int64(ms.Sys)), cpuCores)

	// ============ 硬门判定 ============
	rep.addf("write_p99_latency_us",
		"压缩开启后单条写入的前台处理耗时 ≤ 25μs（题面终值；压缩已移到后台块级 worker）",
		"p99 <= 25 us", "us", nsToUs(pp.P99),
		true, pp.P99 <= 25*time.Microsecond,
		fmt.Sprintf("前台 Write 样本 %d：avg=%.3f p50=%.3f p95=%.3f p999=%.3f max=%.2f（不含后台块压缩等待）",
			pp.N, nsToUs(pp.Avg), nsToUs(pp.P50), nsToUs(pp.P95), nsToUs(pp.P999), nsToUs(pp.Max)))

	rep.addf("write_avg_latency_us",
		"单条前台平均处理耗时留余量（工程自加严门）",
		"avg <= 10 us", "us", nsToUs(pp.Avg),
		true, pp.Avg <= 10*time.Microsecond,
		"前台只做分帧拷贝、分片锁与队列入队")

	rep.addf("compress_per_record_ns",
		"摊到每条记录的压缩处理成本 ≤ 25μs（旧逐条 gzip 为 58μs 量级）",
		"SealNs/records <= 25000 ns", "ns", sealNsPerRecord,
		true, sealNsPerRecord <= 25_000,
		fmt.Sprintf("块密封总墙钟 %dns / %d 条；%d 个 worker 并行", snap.SealNs, *records, workers))

	rep.addf("compress_stage_occupancy",
		"压缩处理占用 ≤ 60%（题面终值；修复前单条同步路径 92%）",
		"SealNs/(elapsed*workers) <= 0.60", "ratio", occupancy,
		true, occupancy <= 0.60,
		fmt.Sprintf("按 %d 条压缩 worker 车道归一；密封累计 %.1fms / 前台运行 %.1fms；整进程 CPU=%.2f 核（%d 核机器）",
			workers, float64(snap.SealNs)/1e6, runElapsed.Seconds()*1000, cpuCores, runtime.NumCPU()))

	rep.addf("compression_ratio",
		"压缩率不低于 1.8 倍（原始逻辑字节/压缩线帧字节，题面口径）",
		"ratio >= 1.8 x", "x", ratioWire,
		true, ratioWire >= 1.8,
		fmt.Sprintf("logical=%d compressedFrames=%d（按文件口径 %.3fx）；LZ4 块=%d 直通=%d",
			snap.LogicalBytes, snap.CompressedBytes, ratioFile, snap.CodecLZ4, snap.CodecNone))

	rep.addf("disk_usage_vs_logical",
		"磁盘占用不超过原始逻辑数据的 2 倍（题面终值）",
		"fileBytes/logical <= 2.0", "x", diskPerLogical,
		true, diskPerLogical <= 2.0,
		fmt.Sprintf("容器文件=%dB / 逻辑=%dB（%.3fx）", onSize, snap.LogicalBytes, diskPerLogical))

	rep.addf("disk_off_over_compressed",
		"关闭压缩相对块压缩的磁盘倍数（复现题面“关掉压缩涨约 3 倍”的对照）",
		"诊断项，期望 >= 1.8", "x", offOverOn,
		false, offOverOn >= 1.8,
		fmt.Sprintf("accept-off.dat=%dB vs accept-on.dat=%dB", offSize, onSize))

	rep.addf("read_consistency_mismatches",
		"压缩落盘后全量回读，键值与写入逐字节一致",
		"mismatch = 0", "count", float64(mismatches+checksumBad),
		true, mismatches == 0 && checksumBad == 0 && scannedRecords == int(*records),
		fmt.Sprintf("扫描 %d 条记录 / %d 块；内容不一致=%d 校验和坏包=%d",
			scannedRecords, scannedBlocks, mismatches, checksumBad))

	rep.addf("concur_writes_counter_exact",
		"并发写入时写入计数精确（16 写者 × %d）",
		"Writes == %d", "count", float64(csnap.Writes),
		true, csnap.Writes == wantWrites,
		fmt.Sprintf("期望 %d，原子计数=%d", wantWrites, csnap.Writes))

	rep.addf("concur_logical_bytes_counter_exact",
		"并发写入时逻辑字节记账精确",
		"LogicalBytes == sum(key+value)", "bytes", float64(csnap.LogicalBytes),
		true, csnap.LogicalBytes == expectedLogical,
		fmt.Sprintf("记账=%d 独立累加=%d", csnap.LogicalBytes, expectedLogical))

	rep.addf("concur_compressed_bytes_counter_exact",
		"并发写入时压缩字节记账等于实际帧长之和",
		"CompressedBytes == sum(frame len)", "bytes", float64(csnap.CompressedBytes),
		true, csnap.CompressedBytes == frameSum,
		fmt.Sprintf("原子记账=%d 遍历帧求和=%d", csnap.CompressedBytes, frameSum))

	rep.addf("concur_errors_zero",
		"并发写入/密封无错误",
		"Errors = 0", "count", float64(csnap.Errors),
		true, csnap.Errors == 0,
		fmt.Sprintf("pipeline 原子错误计数=%d", csnap.Errors))

	rep.addf("concur_read_packets_consistent",
		"并发读写期间读者解码的每个块/记录都完整一致",
		"badPackets = 0 且最终扫描 mismatch = 0", "count", float64(badPackets+finalMismatch),
		true, badPackets == 0 && finalMismatch == 0 && finalRecords == wantWrites,
		fmt.Sprintf("并发读者校验记录包=%d 坏包=%d；收尾全扫=%d 条 不一致=%d",
			validatedReads, badPackets, finalRecords, finalMismatch))

	rep.addf("peak_rss_mb",
		"验收进程常驻/峰值内存不超过 512MB",
		"Maxrss <= 512 MB", "MB", bytesToMB(peakRSS),
		true, peakRSS > 0 && peakRSS <= 512<<20,
		fmt.Sprintf("rusage Maxrss=%.1fMB；HeapAlloc=%.1fMB；软上限=%dMB",
			bytesToMB(peakRSS), bytesToMB(int64(ms.HeapAlloc)), *memLimitMB))

	rep.Extra = map[string]any{
		"latency": map[string]float64{
			"avg_us": nsToUs(pp.Avg), "p50_us": nsToUs(pp.P50), "p95_us": nsToUs(pp.P95),
			"p99_us": nsToUs(pp.P99), "p999_us": nsToUs(pp.P999), "max_us": nsToUs(pp.Max),
		},
		"occupancy":              occupancy,
		"seal_ns_per_record":     sealNsPerRecord,
		"compress_workers":       workers,
		"cpu_cores_process":      cpuCores,
		"ratio_wire":             ratioWire,
		"ratio_file":             ratioFile,
		"disk_per_logical":       diskPerLogical,
		"off_over_on":            offOverOn,
		"on_file_bytes":          onSize,
		"off_file_bytes":         offSize,
		"logical_bytes":          snap.LogicalBytes,
		"compressed_bytes":       snap.CompressedBytes,
		"blocks":                 snap.Blocks,
		"codec_lz4_blocks":       snap.CodecLZ4,
		"codec_none_blocks":      snap.CodecNone,
		"fallback_raw_blocks":    snap.FallbackRaw,
		"read_records":           scannedRecords,
		"read_blocks":            scannedBlocks,
		"concur_validated_reads": validatedReads,
		"concur_final_records":   finalRecords,
		"peak_rss_mb":            bytesToMB(peakRSS),
		"heap_alloc_mb":          bytesToMB(int64(ms.HeapAlloc)),
	}

	rep.printChecks()
	if err := rep.write(*out); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 2
	}
	fmt.Printf("accept 报告已写入 %s (pass=%v)\n", *out, rep.Pass)
	if !rep.Pass {
		return 1
	}
	return 0
}
