package main

import (
	"flag"
	"fmt"
	"os"
	"runtime/debug"
	"sort"
	"sync"
	"time"

	"gokv/internal/versionkv"
)

// longSample 是长稳期间一个采样窗口的观测。
type longSample struct {
	ElapsedSec     float64 `json:"elapsed_sec"`
	RSSMB          float64 `json:"rss_mb"`
	PeakRSSMB      float64 `json:"peak_rss_mb"`
	WindowP99MS    float64 `json:"window_read_p99_ms"`
	WindowAvgMS    float64 `json:"window_read_avg_ms"`
	WindowReads    int     `json:"window_reads"`
	WindowNotFound int     `json:"window_not_found"`
}

// runLong 在内存预算附近持续跑“全量覆盖轮 + 周期性删除/重插”，
// 周期采样 RSS 与读延迟分位数，核对上限、延迟门与无漂移。
func runLong(args []string) int {
	fs := flag.NewFlagSet("long", flag.ContinueOnError)
	fs.SetOutput(os.Stderr)
	keys := fs.Int("keys", 2_000_000, "键空间大小")
	valueBytes := fs.Int("value-bytes", 64, "单值字节数")
	durationSec := fs.Int("duration", 90, "长稳持续秒数")
	sampleIntervalSec := fs.Int("sample-interval", 2, "采样间隔秒")
	windowReads := fs.Int("window-reads", 20_000, "每个采样窗口的读样本数")
	churnCycleSec := fs.Int("churn-cycle", 15, "删除/重插周期秒")
	churnFraction := fs.Float64("churn-fraction", 0.10, "每个周期删除并重插的键比例")
	memLimitMB := fs.Int("memory-limit-mb", 700, "Go 软内存上限 MB")
	out := fs.String("out", "reports/overwrite/long.json", "JSON 报告输出路径")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if *keys <= 0 || *valueBytes < 16 || *durationSec < 10 || *sampleIntervalSec <= 0 {
		fmt.Fprintln(os.Stderr, "非法参数")
		return 2
	}
	if *memLimitMB > 0 {
		debug.SetMemoryLimit(int64(*memLimitMB) << 20)
	}
	availMB := versionkv.MemAvailableBytes() / (1 << 20)
	if availMB < 1200 {
		fmt.Fprintf(os.Stderr, "当前整机可用内存仅 %dMB，长稳全量建议至少 1200MB\n", availMB)
		return 3
	}

	rep := newReport("long-stability", map[string]any{
		"keys": *keys, "value_bytes": *valueBytes, "duration_sec": *durationSec,
		"sample_interval_sec": *sampleIntervalSec, "window_reads": *windowReads,
		"churn_cycle_sec": *churnCycleSec, "churn_fraction": *churnFraction,
		"go_memory_limit_mb": *memLimitMB,
		"sla_rss_mb":         800, "sla_read_p99_ms": 3.0,
	})
	s := versionkv.New()
	rl := s.StartReclaimLoop(5 * time.Second)

	// 初始加载。
	loadStart := time.Now()
	for i := 0; i < *keys; i++ {
		if _, err := s.Put(keyAt(i), workloadValue(0, *valueBytes, i)); err != nil {
			fmt.Fprintf(os.Stderr, "加载失败 key=%d: %v\n", i, err)
			return 1
		}
	}
	debug.FreeOSMemory()
	fmt.Printf("[long] 初始加载完成 耗时=%s RSS=%.1fMB\n", time.Since(loadStart), rssMB())

	stopCh := make(chan struct{})
	var churnWg sync.WaitGroup
	churnWg.Add(1)
	go func() {
		defer churnWg.Done()
		round := 1
		lastCycle := time.Now()
		cycleRng := newRNG(0xC0FFEE)
		churnN := int(float64(*keys) * *churnFraction)
		for {
			select {
			case <-stopCh:
				return
			default:
			}
			// 持续全量覆盖一轮：这是“反复覆盖”的主负载。
			for i := 0; i < *keys; i++ {
				if _, err := s.Put(keyAt(i), workloadValue(uint64(round), *valueBytes, i)); err != nil {
					fmt.Fprintf(os.Stderr, "long 覆盖失败 key=%d: %v\n", i, err)
					return
				}
			}
			round++
			// 周期性随机删除一批再立即重插（逐键删+写，缩短键缺席窗口），
			// 同时 exercise 删除回收与重新增长路径。
			if time.Since(lastCycle) >= time.Duration(*churnCycleSec)*time.Second && churnN > 0 {
				for j := 0; j < churnN; j++ {
					k := cycleRng.index(*keys)
					s.Delete(keyAt(k))
					if _, err := s.Put(keyAt(k), workloadValue(uint64(round), *valueBytes, k)); err != nil {
						fmt.Fprintf(os.Stderr, "long churn 重插失败 k=%d: %v\n", k, err)
						return
					}
				}
				lastCycle = time.Now()
				fmt.Printf("[long] churn 周期完成：删除+重插 %d 键，当前 RSS=%.1fMB peak=%.1fMB\n",
					churnN, rssMB(), peakRSSMB())
			}
		}
	}()

	start := time.Now()
	deadline := start.Add(time.Duration(*durationSec) * time.Second)
	var samples []longSample
	ticker := time.NewTicker(time.Duration(*sampleIntervalSec) * time.Second)
	defer ticker.Stop()
	for time.Now().Before(deadline) {
		select {
		case <-ticker.C:
		case <-time.After(time.Until(deadline)):
		}
		if time.Now().After(deadline) {
			break
		}
		ls := measureLongWindow(s, *keys, *windowReads, uint64(len(samples)+1)*104729)
		pct := ls.percentiles()
		sample := longSample{
			ElapsedSec:     time.Since(start).Seconds(),
			RSSMB:          rssMB(),
			PeakRSSMB:      peakRSSMB(),
			WindowP99MS:    ms(pct.P99),
			WindowAvgMS:    ms(pct.Avg),
			WindowReads:    pct.N,
			WindowNotFound: ls.notFound,
		}
		samples = append(samples, sample)
		fmt.Printf("[long] t=%6.1fs RSS=%6.1fMB peak=%6.1fMB window p99=%7.4fms avg=%7.4fms notFound=%d\n",
			sample.ElapsedSec, sample.RSSMB, sample.PeakRSSMB,
			sample.WindowP99MS, sample.WindowAvgMS, sample.WindowNotFound)
	}
	close(stopCh)
	churnWg.Wait()
	rl.Stop()
	debug.FreeOSMemory()
	elapsed := time.Since(start).Seconds()

	// ---- 汇总门 ----
	maxPeakRSS := 0.0
	maxWindowP99 := 0.0
	maxNotFound := 0
	for _, sm := range samples {
		if sm.PeakRSSMB > maxPeakRSS {
			maxPeakRSS = sm.PeakRSSMB
		}
		if sm.WindowP99MS > maxWindowP99 {
			maxWindowP99 = sm.WindowP99MS
		}
		if sm.WindowNotFound > maxNotFound {
			maxNotFound = sm.WindowNotFound
		}
	}
	// 漂移：比较前三分之一与后三分之一采样的 RSS 中位数。
	firstMed, lastMed := rssMedianDrift(samples)
	driftPct := 0.0
	if firstMed > 0 {
		driftPct = (lastMed - firstMed) / firstMed * 100
	}
	rep.add(Check{
		Name: "long_peak_rss_under_800mb", Requirement: "内存上限附近长期运行占用不超过 800MB",
		Threshold: "peak RSS <= 800", Measured: maxPeakRSS, Unit: "MB", Hard: true,
		Pass:   maxPeakRSS <= 800,
		Detail: fmt.Sprintf("采样 %d 个；末采样 RSS=%.1fMB；Go 内存限制=%dMB", len(samples), samples[len(samples)-1].RSSMB, *memLimitMB),
	})
	rep.add(Check{
		Name: "long_window_read_p99_under_3ms", Requirement: "长期运行期间每个采样窗口读 p99 不超过 3ms",
		Threshold: "max window p99 <= 3.0", Measured: maxWindowP99, Unit: "ms", Hard: true,
		Pass:   maxWindowP99 <= 3.0,
		Detail: fmt.Sprintf("共 %d 个窗口，最差窗口 p99=%.4fms", len(samples), maxWindowP99),
	})
	rep.add(Check{
		Name: "long_rss_no_drift", Requirement: "在内存上限附近长期运行不退化（RSS 无单调漂移）",
		Threshold: "后 1/3 RSS 中位数 / 前 1/3 <= 1.15", Measured: driftPct, Unit: "%", Hard: true,
		Pass: driftPct <= 15,
		Detail: fmt.Sprintf("前段中位数=%.1fMB，后段中位数=%.1fMB；窗口内 NotFound 峰值=%d（删除周期的正确语义）",
			firstMed, lastMed, maxNotFound),
	})
	rep.add(Check{
		Name: "long_duration_completed", Requirement: "长稳跑满约定时长",
		Threshold: fmt.Sprintf(">= %.0fs（90%%）", float64(*durationSec)*0.9),
		Measured:  elapsed, Unit: "s", Hard: true,
		Pass:   elapsed >= float64(*durationSec)*0.9,
		Detail: fmt.Sprintf("实际 churn+采样时长=%.1fs", elapsed),
	})

	rep.Extra = map[string]any{
		"elapsed_sec":      elapsed,
		"samples":          samples,
		"first_rss_median": firstMed,
		"last_rss_median":  lastMed,
		"max_not_found":    maxNotFound,
	}
	rep.printChecks()
	if err := rep.write(*out); err != nil {
		fmt.Fprintf(os.Stderr, "写报告失败: %v\n", err)
		return 1
	}
	fmt.Printf("[long] 报告已写入 %s (pass=%v)\n", *out, rep.Pass)
	if !rep.Pass {
		return 1
	}
	return 0
}

// windowLatency 带 NotFound 计数的延迟样本。
type windowLatency struct {
	latencyStats
	notFound int
}

func measureLongWindow(s *versionkv.Store, keys, count int, seed uint64) *windowLatency {
	rng := newRNG(seed)
	w := &windowLatency{latencyStats: latencyStats{samples: make([]time.Duration, 0, count)}}
	for i := 0; i < count; i++ {
		k := keyAt(rng.index(keys))
		start := time.Now()
		_, _, err := s.Get(k)
		w.record(time.Since(start))
		if err != nil {
			w.notFound++
		}
	}
	return w
}

// rssMedianDrift 返回前 1/3 与后 1/3 采样的 RSS 中位数。
func rssMedianDrift(samples []longSample) (first, last float64) {
	n := len(samples)
	if n == 0 {
		return 0, 0
	}
	third := n / 3
	if third < 1 {
		third = 1
	}
	firstVals := make([]float64, 0, third)
	lastVals := make([]float64, 0, third)
	for i := 0; i < third; i++ {
		firstVals = append(firstVals, samples[i].RSSMB)
		lastVals = append(lastVals, samples[n-1-i].RSSMB)
	}
	sort.Float64s(firstVals)
	sort.Float64s(lastVals)
	return medianFloat(firstVals), medianFloat(lastVals)
}

func medianFloat(v []float64) float64 {
	n := len(v)
	if n == 0 {
		return 0
	}
	if n%2 == 1 {
		return v[n/2]
	}
	return (v[n/2-1] + v[n/2]) / 2
}
