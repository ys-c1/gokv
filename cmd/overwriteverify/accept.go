package main

import (
	"bytes"
	"errors"
	"flag"
	"fmt"
	"os"
	"runtime/debug"
	"sync"
	"sync/atomic"
	"time"

	"gokv/internal/model"
	"gokv/internal/versionkv"
)

// runAccept 对修复后的 Store 执行题面全部硬性要求：
//  1. 200 万键首次加载 + 多轮全量覆盖，保留版本数恒等于键数、记账不漂移；
//  2. 稳态单点读延迟分位数（p99<=3ms，均值<=1ms 的健康基线）；
//  3. 16 写 + 16 读并发覆盖热键，校验每个读到的包完整无撕裂，并发读 p99<=3ms；
//  4. 静止后对全部 200 万键写入最终值并逐键回读，0 不一致；
//  5. 全删后逐键确认 NotFound、记账归零、Reclaim 归还；
//  6. 进程 RSS 高水位（rusage Maxrss）<= 800MB。
func runAccept(args []string) int {
	fs := flag.NewFlagSet("accept", flag.ContinueOnError)
	fs.SetOutput(os.Stderr)
	keys := fs.Int("keys", 2_000_000, "键空间大小（题面 2000000）")
	valueBytes := fs.Int("value-bytes", 64, "单值字节数（>=32，校验和载荷需要）")
	rounds := fs.Int("rounds", 12, "全量覆盖轮数")
	latencyReads := fs.Int("latency-reads", 1_000_000, "稳态延迟测量样本数")
	warmupReads := fs.Int("warmup-reads", 100_000, "延迟测量预热数")
	concurSeconds := fs.Int("concur-seconds", 10, "并发覆盖锤持续秒数")
	writers := fs.Int("writers", 16, "并发写 goroutine 数")
	readers := fs.Int("readers", 16, "并发读 goroutine 数")
	hammerKeys := fs.Int("hammer-keys", 10_000, "并发锤集中的热键数")
	memLimitMB := fs.Int("memory-limit-mb", 700, "Go 软内存上限（模拟 800MB 容器上限下的运行预算，0=不设置）")
	out := fs.String("out", "reports/overwrite/accept.json", "JSON 报告输出路径")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if *keys <= 0 || *valueBytes < 32 || *rounds < 1 || *latencyReads <= 0 {
		fmt.Fprintln(os.Stderr, "非法参数")
		return 2
	}
	if *memLimitMB > 0 {
		// 与生产部署的 GOMEMLIMIT/cgroup 上限对应：给 800MB 硬顶留出运行时余量，
		// 让 GC 在接近预算时主动收敛，而不是等 RSS 触顶被 OOM。
		debug.SetMemoryLimit(int64(*memLimitMB) << 20)
	}

	availMB := versionkv.MemAvailableBytes() / (1 << 20)
	if availMB < 1200 {
		fmt.Fprintf(os.Stderr, "当前整机可用内存仅 %dMB，全量验收建议至少 1200MB；可稍后重跑或用 -keys 缩小规模（但那样不能替代题面规模证据）\n", availMB)
		return 3
	}

	rep := newReport("accept-sla", map[string]any{
		"keys": *keys, "value_bytes": *valueBytes, "overwrite_rounds": *rounds,
		"latency_reads": *latencyReads, "concur_seconds": *concurSeconds,
		"writers": *writers, "readers": *readers, "hammer_keys": *hammerKeys,
		"go_memory_limit_mb": *memLimitMB,
		"sla_rss_mb":         800, "sla_read_p99_ms": 3.0, "sla_read_avg_ms": 1.0,
	})
	s := versionkv.New()

	// ---- 阶段 1：首次加载 200 万键 ----
	loadStart := time.Now()
	for i := 0; i < *keys; i++ {
		if _, err := s.Put(keyAt(i), workloadValue(0, *valueBytes, i)); err != nil {
			fmt.Fprintf(os.Stderr, "加载失败 key=%d: %v\n", i, err)
			return 1
		}
	}
	loadDur := time.Since(loadStart)
	runtimeGC()
	rssAfterLoad := rssMB()
	st := s.Stats()
	fmt.Printf("[accept] 加载 %d 键 耗时=%s RSS=%.1fMB peak=%.1fMB stats=%+v\n",
		*keys, loadDur, rssAfterLoad, peakRSSMB(), st)

	// ---- 阶段 2：多轮全量覆盖（本题核心：内存不得随轮数增长）----
	owStart := time.Now()
	var roundRSS []float64
	for r := 1; r <= *rounds; r++ {
		rs := time.Now()
		for i := 0; i < *keys; i++ {
			if _, err := s.Put(keyAt(i), workloadValue(uint64(r), *valueBytes, i)); err != nil {
				fmt.Fprintf(os.Stderr, "覆盖轮 %d 失败 key=%d: %v\n", r, i, err)
				return 1
			}
		}
		roundRSS = append(roundRSS, rssMB())
		fmt.Printf("[accept] 覆盖轮 %2d/%d 耗时=%s RSS=%.1fMB peak=%.1fMB\n",
			r, *rounds, time.Since(rs), roundRSS[len(roundRSS)-1], peakRSSMB())
	}
	overwriteDur := time.Since(owStart)
	runtimeGC()
	rssAfterOverwrite := rssMB()
	st = s.Stats()

	expectedUserBytes := int64(*keys) * int64(8+*valueBytes) // k%07d 恒为 8 字节
	rep.add(Check{
		Name: "version_count_bounded_by_keys", Requirement: "反复覆盖后保留版本数恒等于键数",
		Threshold: fmt.Sprintf("== %d", *keys), Measured: float64(st.VersionsRetained), Unit: "versions",
		Pass:   st.VersionsRetained == int64(*keys),
		Detail: fmt.Sprintf("keys=%d retained=%d rounds=%d", st.Keys, st.VersionsRetained, *rounds),
	})
	rep.add(Check{
		Name: "accounting_stable_across_overwrites", Requirement: "等长覆盖不产生字节记账漂移",
		Threshold: fmt.Sprintf("== %d bytes (keys*(8+value))", expectedUserBytes),
		Measured:  float64(st.UserBytes), Unit: "bytes",
		Pass:   st.UserBytes == expectedUserBytes && st.Keys == int64(*keys),
		Detail: fmt.Sprintf("UserBytes=%d（首轮口径），%d 轮覆盖后不变", st.UserBytes, *rounds),
	})
	maxRoundRSS := rssAfterOverwrite
	for _, v := range roundRSS {
		if v > maxRoundRSS {
			maxRoundRSS = v
		}
	}
	rssDriftPct := 0.0
	if len(roundRSS) >= 2 && roundRSS[0] > 0 {
		rssDriftPct = (roundRSS[len(roundRSS)-1] - roundRSS[0]) / roundRSS[0] * 100
	}
	rep.add(Check{
		Name: "overwrite_rss_flat", Requirement: "多轮覆盖过程中 RSS 不随轮次持续上涨",
		Threshold: "末轮 RSS 相对首轮漂移 <= +15%", Measured: rssDriftPct, Unit: "%",
		Pass:   rssDriftPct <= 15,
		Detail: fmt.Sprintf("首轮后 RSS=%.1fMB，末轮后 RSS=%.1fMB，轮次峰值=%.1fMB", roundRSS[0], roundRSS[len(roundRSS)-1], maxRoundRSS),
	})

	// ---- 阶段 3：稳态单点读延迟（单读者、无并发写，复现题面读路径）----
	readStats := measureStoreReads(s, *keys, *latencyReads, 20260607, *warmupReads)
	pct := readStats.percentiles()
	fmt.Printf("[accept] 稳态读 N=%d avg=%.4fms p50=%.4f p95=%.4f p99=%.4f p999=%.4f max=%.4fms\n",
		pct.N, ms(pct.Avg), ms(pct.P50), ms(pct.P95), ms(pct.P99), ms(pct.P999), ms(pct.Max))
	rep.add(Check{
		Name: "read_p99_under_3ms", Requirement: "读延迟不超过 3ms",
		Threshold: "p99 <= 3.0", Measured: ms(pct.P99), Unit: "ms", Hard: true,
		Pass: ms(pct.P99) <= 3.0,
		Detail: fmt.Sprintf("avg=%.4f p50=%.4f p95=%.4f p999=%.4f max=%.4f samples=%d",
			ms(pct.Avg), ms(pct.P50), ms(pct.P95), ms(pct.P999), ms(pct.Max), pct.N),
	})
	rep.add(Check{
		Name: "read_avg_under_1ms", Requirement: "恢复题面健康基线（覆盖前约 1ms）",
		Threshold: "avg <= 1.0", Measured: ms(pct.Avg), Unit: "ms", Hard: true,
		Pass:   ms(pct.Avg) <= 1.0,
		Detail: fmt.Sprintf("p99=%.4fms（门槛 3ms）", ms(pct.P99)),
	})

	// ---- 阶段 4：并发覆盖 + 并发读一致性锤 ----
	// 锤前把全部热键预填为合法密封包：这样并发读者在任意时刻读到的都是
	// 通过校验和的包，不会把“锤启动前的上一轮负载”误判为撕裂。
	for k := 0; k < *hammerKeys && k < *keys; k++ {
		if _, err := s.Put(keyAt(k), sealedValue(0, -1, *valueBytes)); err != nil {
			fmt.Fprintf(os.Stderr, "热键预密封失败 k=%d: %v\n", k, err)
			return 1
		}
	}
	hammer := runHammer(s, *hammerKeys, *concurSeconds, *writers, *readers, *valueBytes)
	hw, hwe, hr, hre, hb := hammer.writes.Load(), hammer.writeErrs.Load(), hammer.reads.Load(), hammer.readErrors.Load(), hammer.badReads.Load()
	fmt.Printf("[accept] 并发锤 %ds: writes=%d errors=%d reads=%d bad=%d read_p99=%.4fms\n",
		*concurSeconds, hw, hwe, hr, hb, ms(hammer.lat.percentiles().P99))
	hp := hammer.lat.percentiles()
	rep.add(Check{
		Name: "concurrent_reads_coherent", Requirement: "并发覆盖写入时读到的值一致（无撕裂/无损坏包）",
		Threshold: "bad_reads == 0 且 write_errors == 0", Measured: float64(hb), Unit: "bad_reads", Hard: true,
		Pass: hb == 0 && hwe == 0,
		Detail: fmt.Sprintf("writes=%d write_errors=%d reads=%d read_errors=%d",
			hw, hwe, hr, hre),
	})
	rep.add(Check{
		Name: "concurrent_read_p99_under_3ms", Requirement: "并发覆盖期间读延迟不超过 3ms",
		Threshold: "contended p99 <= 3.0", Measured: ms(hp.P99), Unit: "ms", Hard: true,
		Pass: ms(hp.P99) <= 3.0,
		Detail: fmt.Sprintf("avg=%.4f p95=%.4f p999=%.4f max=%.4f reservoir_samples=%d（总读 %d）",
			ms(hp.Avg), ms(hp.P95), ms(hp.P999), ms(hp.Max), hp.N, hr),
	})
	// 回收并发阶段各读者的临时样本切片，避免测量开销进入后续 RSS 高水位。
	runtimeGC()

	// ---- 阶段 5：静止后全键最终值收敛 + 逐键回读（独立核对，不依赖写入方记忆）----
	sweepStart := time.Now()
	for i := 0; i < *keys; i++ {
		if _, err := s.Put(keyAt(i), finalValue(i, *valueBytes)); err != nil {
			fmt.Fprintf(os.Stderr, "最终 sweep 写入失败 key=%d: %v\n", i, err)
			return 1
		}
	}
	sweepWriteDur := time.Since(sweepStart)
	mismatch := 0
	readErr := 0
	var examples []string
	sweepReadStart := time.Now()
	for i := 0; i < *keys; i++ {
		got, _, err := s.Get(keyAt(i))
		if err != nil {
			readErr++
			if len(examples) < 5 {
				examples = append(examples, fmt.Sprintf("%s: %v", keyAt(i), err))
			}
			continue
		}
		if !bytes.Equal(got, finalValue(i, *valueBytes)) {
			mismatch++
			if len(examples) < 5 {
				examples = append(examples, fmt.Sprintf("%s: len=%d", keyAt(i), len(got)))
			}
		}
	}
	sweepReadDur := time.Since(sweepReadStart)
	fmt.Printf("[accept] 最终收敛 sweep: 写=%s 读回=%s mismatch=%d readErr=%d\n",
		sweepWriteDur, sweepReadDur, mismatch, readErr)
	rep.add(Check{
		Name: "final_full_keyspace_readback", Requirement: "并发覆盖静止后全部 200 万键读到最后写入值",
		Threshold: "mismatch == 0 且 read_error == 0", Measured: float64(mismatch), Unit: "mismatches", Hard: true,
		Pass:   mismatch == 0 && readErr == 0,
		Detail: fmt.Sprintf("keys=%d 回读耗时=%s 样例=%v", *keys, sweepReadDur, examples),
	})

	// ---- 阶段 6：全删 + 逐键确认 + Reclaim ----
	rssBeforeDelete := rssMB()
	delStart := time.Now()
	for i := 0; i < *keys; i++ {
		s.Delete(keyAt(i))
	}
	deleteDur := time.Since(delStart)
	stAfterDel := s.Stats()
	notFound := 0
	otherErr := 0
	for i := 0; i < *keys; i++ {
		_, _, err := s.Get(keyAt(i))
		switch {
		case errors.Is(err, model.ErrNotFound):
			notFound++
		case err != nil:
			otherErr++
		}
	}
	// 关键口径：用 Store 方法做回收，GC 期间 s 及其分片 map 桶仍是活根，
	// 这样 RSS 下降只来自被删键对象的释放，而非整个 Store 被 GC 掉。
	heapBefore, rssBeforeReclaim, heapAfter, rssAfterReclaim := s.ReclaimMemory()
	fmt.Printf("[accept] 删除全部键 耗时=%s notFound=%d otherErr=%d stats=%+v\n",
		deleteDur, notFound, otherErr, stAfterDel)
	fmt.Printf("[accept] Reclaim(Store 存活): HeapAlloc %.1fMB->%.1fMB RSS %.1fMB->%.1fMB\n",
		float64(heapBefore)/(1<<20), float64(heapAfter)/(1<<20),
		float64(rssBeforeReclaim)/(1<<20), float64(rssAfterReclaim)/(1<<20))

	// 回收后 Store 必须仍可正常读写（证明回收没有破坏分片索引/锁，服务可继续）。
	probeKey, probeVal := "__reclaim_probe__", []byte("post-reclaim-alive-0123456789")
	probeSeq, err := s.Put(probeKey, probeVal)
	probeOK := false
	if err == nil {
		got, seq, gerr := s.Get(probeKey)
		probeOK = gerr == nil && bytes.Equal(got, probeVal) && seq == probeSeq
		_ = s.Delete(probeKey)
	}
	fmt.Printf("[accept] 回收后可用性探针: ok=%v seq=%d\n", probeOK, probeSeq)

	rep.add(Check{
		Name: "delete_all_keys_visible", Requirement: "删除后键不可读（逐键核对 200 万）",
		Threshold: fmt.Sprintf("not_found == %d", *keys), Measured: float64(notFound), Unit: "keys", Hard: true,
		Pass:   notFound == *keys && otherErr == 0,
		Detail: fmt.Sprintf("notFound=%d otherError=%d 删除耗时=%s", notFound, otherErr, deleteDur),
	})
	rep.add(Check{
		Name: "delete_accounting_zero", Requirement: "删除后内存记账归零（索引项与值全部移除）",
		Threshold: "Keys==0 且 UserBytes==0", Measured: float64(stAfterDel.UserBytes), Unit: "bytes", Hard: true,
		Pass:   stAfterDel.Keys == 0 && stAfterDel.UserBytes == 0 && stAfterDel.VersionsRetained == 0,
		Detail: fmt.Sprintf("stats=%+v", stAfterDel),
	})
	reclaimDropPct := 0.0
	if rssBeforeDelete > 0 {
		reclaimDropPct = (rssBeforeDelete - float64(rssAfterReclaim)/(1<<20)) / rssBeforeDelete * 100
	}
	rep.add(Check{
		Name: "delete_reclaims_rss", Requirement: "删除键之后占用被回收（对比故障实现的不回收）",
		Threshold: "Store 存活时 Reclaim 后 RSS 较删除前下降 >=10%", Measured: reclaimDropPct, Unit: "%", Hard: true,
		Pass: reclaimDropPct >= 10,
		Detail: fmt.Sprintf("删除前 RSS=%.1fMB；Store 存活回收后 RSS=%.1fMB（GC 前 %.1fMB），HeapAlloc %.1f->%.1fMB；分片空桶仍保留",
			rssBeforeDelete, float64(rssAfterReclaim)/(1<<20), float64(rssBeforeReclaim)/(1<<20),
			float64(heapBefore)/(1<<20), float64(heapAfter)/(1<<20)),
	})
	rep.add(Check{
		Name: "store_usable_after_reclaim", Requirement: "批量删除与回收后服务仍可正常读写",
		Threshold: "probe Put/Get 内容与序号一致", Measured: boolToFloat(probeOK), Unit: "ok", Hard: true,
		Pass:   probeOK,
		Detail: "对回收后的 Store 写入探针键并逐字节读回，随后删除探针",
	})

	// ---- 最终硬顶：进程 RSS 高水位 ----
	peakMB := peakRSSMB()
	rep.add(Check{
		Name: "process_peak_rss_under_800mb", Requirement: "常驻/峰值内存占用不超过 800MB",
		Threshold: "peak RSS (rusage Maxrss) <= 800", Measured: peakMB, Unit: "MB", Hard: true,
		Pass: peakMB <= 800,
		Detail: fmt.Sprintf("当前 RSS=%.1fMB；加载后=%.1fMB 覆盖后=%.1fMB；Go 内存限制=%dMB",
			rssMB(), rssAfterLoad, rssAfterOverwrite, *memLimitMB),
	})

	rep.Extra = map[string]any{
		"load_duration_sec":        loadDur.Seconds(),
		"overwrite_duration_sec":   overwriteDur.Seconds(),
		"sweep_write_duration_sec": sweepWriteDur.Seconds(),
		"sweep_read_duration_sec":  sweepReadDur.Seconds(),
		"delete_duration_sec":      deleteDur.Seconds(),
		"rss_after_load_mb":        rssAfterLoad,
		"rss_after_overwrite_mb":   rssAfterOverwrite,
		"rss_before_delete_mb":     rssBeforeDelete,
		"rss_after_reclaim_mb":     float64(rssAfterReclaim) / (1 << 20),
		"heap_after_reclaim_mb":    float64(heapAfter) / (1 << 20),
		"peak_rss_mb":              peakMB,
		"overwrite_round_rss_mb":   roundRSS,
		"latency": map[string]float64{
			"avg_ms": ms(pct.Avg), "p50_ms": ms(pct.P50), "p95_ms": ms(pct.P95),
			"p99_ms": ms(pct.P99), "p999_ms": ms(pct.P999), "max_ms": ms(pct.Max),
		},
		"concurrent": map[string]any{
			"writes": hw, "write_errors": hwe,
			"reads": hr, "read_errors": hre, "bad_reads": hb,
			"p99_ms": ms(hp.P99), "avg_ms": ms(hp.Avg), "p999_ms": ms(hp.P999),
		},
		"final_readback_mismatches": mismatch,
	}
	rep.printChecks()
	if err := rep.write(*out); err != nil {
		fmt.Fprintf(os.Stderr, "写报告失败: %v\n", err)
		return 1
	}
	fmt.Printf("[accept] 报告已写入 %s (pass=%v)\n", *out, rep.Pass)
	if !rep.Pass {
		return 1
	}
	return 0
}

// hammerResult 汇总并发锤结果。
type hammerResult struct {
	writes     atomic.Int64
	writeErrs  atomic.Int64
	reads      atomic.Int64
	readErrors atomic.Int64
	badReads   atomic.Int64
	lat        *latencyStats
}

// runHammer 在 deadline 内让 nw 个写者持续覆盖热键、nr 个读者持续点查并校验包完整性。
// 返回指针：结果含 atomic 计数器，不可按值拷贝。
func runHammer(s *versionkv.Store, hammerKeys, seconds, nw, nr, valueBytes int) *hammerResult {
	res := &hammerResult{lat: &latencyStats{}}
	var tagSeq atomic.Uint64
	var wg sync.WaitGroup
	deadline := time.Now().Add(time.Duration(seconds) * time.Second)
	readerSamples := make([][]time.Duration, nr)

	stop := atomic.Bool{}
	writer := func(id int) {
		defer wg.Done()
		rng := newRNG(uint64(id+1) * 0x9e3779b97f4a7c15)
		for !stop.Load() && time.Now().Before(deadline) {
			k := rng.index(hammerKeys)
			tag := tagSeq.Add(1)
			val := sealedValue(tag, id, valueBytes)
			if _, err := s.Put(keyAt(k), val); err != nil {
				res.writeErrs.Add(1)
				continue
			}
			res.writes.Add(1)
		}
	}
	reader := func(id int) {
		defer wg.Done()
		rng := newRNG(uint64(id+1) * 0xbf58476d1ce4e5b9)
		rs := newReservoir(120_000, uint64(id+1)*0x94d049bb133111eb)
		for !stop.Load() && time.Now().Before(deadline) {
			k := rng.index(hammerKeys)
			start := time.Now()
			got, _, err := s.Get(keyAt(k))
			rs.add(time.Since(start))
			if err != nil {
				res.readErrors.Add(1)
				continue
			}
			res.reads.Add(1)
			if !verifySealed(got, valueBytes) {
				res.badReads.Add(1)
			}
		}
		readerSamples[id] = rs.s
	}
	for w := 0; w < nw; w++ {
		wg.Add(1)
		go writer(w)
	}
	for r := 0; r < nr; r++ {
		wg.Add(1)
		go reader(r)
	}
	wg.Wait()
	stop.Store(true)
	// 所有读者已退出，单线程合并各自的延迟样本。
	for _, samples := range readerSamples {
		res.lat.samples = append(res.lat.samples, samples...)
	}
	return res
}

// measureStoreReads 在完整键空间上做随机点查（先预热），收集每操延迟。
func measureStoreReads(s *versionkv.Store, keys, count int, seed uint64, warmup int) *latencyStats {
	rng := newRNG(seed)
	for i := 0; i < warmup; i++ {
		_, _, _ = s.Get(keyAt(rng.index(keys)))
	}
	st := &latencyStats{samples: make([]time.Duration, 0, count)}
	for i := 0; i < count; i++ {
		k := keyAt(rng.index(keys))
		start := time.Now()
		_, _, err := s.Get(k)
		st.record(time.Since(start))
		if err != nil {
			// 验收阶段键应全部存在；记录但不中断，由调用方的一致性门兜底。
			fmt.Fprintf(os.Stderr, "measureStoreReads Get %s: %v\n", k, err)
		}
	}
	return st
}

// runtimeGC 是 runtime.GC 的薄封装，便于在报告阶段统一调用。
func runtimeGC() {
	debug.FreeOSMemory()
}
