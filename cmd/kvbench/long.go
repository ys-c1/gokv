package main

import (
	"errors"
	"fmt"
	"math/rand"
	"time"

	gokv "gokv"
	"gokv/internal/model"
)

// LongWindow 是长跑的时间桶指标。
type LongWindow struct {
	Index         int     `json:"index"`
	StartMS       float64 `json:"start_ms"`
	DurationMS    float64 `json:"duration_ms"`
	Queries       int64   `json:"queries"`
	QPS           float64 `json:"qps"`
	P99NS         int64   `json:"p99_ns"`
	MaxNS         int64   `json:"max_ns"`
	DiskReads     int64   `json:"disk_reads"`
	ReadsPerQuery float64 `json:"disk_reads_per_query"`
	BadValues     int64   `json:"bad_values"`
	OtherErrors   int64   `json:"other_errors"`
}

// LongResult 是长跑结果。
type LongResult struct {
	Kind         string       `json:"kind"`
	Dir          string       `json:"dir"`
	DurationMS   float64      `json:"duration_ms"`
	Keys         int          `json:"keys"`
	ValueLen     int          `json:"value_len"`
	CacheMB      int64        `json:"cache_mb"`
	WindowSec    float64      `json:"window_sec"`
	TotalQueries int64        `json:"total_queries"`
	TotalReads   int64        `json:"total_disk_reads"`
	OverallP99NS int64        `json:"overall_window_p99_max_ns"`
	RSSPeakKB    int64        `json:"rss_peak_kb"`
	RSSHWMKB     int64        `json:"rss_hwm_kb"`
	Windows      []LongWindow `json:"windows"`
	FirstRPQ     float64      `json:"first_rpq"`
	LastRPQ      float64      `json:"last_rpq"`
	Trend        float64      `json:"trend_last_over_first"`
	BadValues    int64        `json:"bad_values"`
	OtherErrors  int64        `json:"other_errors"`
	Pass         bool         `json:"pass"`
}

func cmdLong(args []string) error {
	fs := parseFlags("long", args)
	dir := fs.String("dir", defaultDataDir, "数据目录")
	duration := fs.Duration("duration", 180*time.Second, "长跑时长")
	window := fs.Duration("window", 10*time.Second, "统计窗口")
	keys := fs.Int("keys", 3000000, "数据集键数量")
	vlen := fs.Int("vallen", 128, "值字节数")
	seed := fs.Int64("seed", 28795, "查询种子")
	cacheMB := fs.Int64("cache-mb", 128, "块缓存 MB")
	memLimitMB := fs.Int64("memlimit-mb", 384, "Go 软内存上限 MB")
	out := fs.String("out", "reports/long.json", "结果 JSON")
	if err := fs.Parse(args); err != nil {
		return err
	}
	setMemoryLimitMB(*memLimitMB)

	rssPeakPtr, stopRSS := startRSSSampler(50 * time.Millisecond)
	defer stopRSS()

	opts := gokv.DefaultOptions(*dir)
	opts.BlockCacheBytes = *cacheMB << 20
	opts.ReadOnly = true
	st, err := gokv.OpenWithOptions(*dir, opts)
	if err != nil {
		return err
	}
	st.ResetCounters()

	rng := rand.New(rand.NewSource(*seed + 1))
	nextIndex := func() int {
		if rng.Intn(10) == 0 {
			return *keys + rng.Intn(*keys)
		}
		return rng.Intn(*keys)
	}

	deadline := time.Now().Add(*duration)
	runStart := time.Now()
	var windows []LongWindow
	var totalQ, totalReads, totalBad, totalOther int64
	var maxP99 int64
	wi := 0

	for time.Now().Before(deadline) {
		wStart := time.Now()
		wDeadline := wStart.Add(*window)
		if wDeadline.After(deadline) {
			wDeadline = deadline
		}
		ioStart := st.IO().Snapshot().Reads
		var q, bad, other int64
		var lat []int64
		lat = make([]int64, 0, 1<<20)
		var wMax int64
		for time.Now().Before(wDeadline) {
			idx := nextIndex()
			t0 := time.Now()
			v, gerr := st.Get(keyFor(idx))
			ns := time.Since(t0).Nanoseconds()
			lat = append(lat, ns)
			if ns > wMax {
				wMax = ns
			}
			q++
			switch {
			case gerr == nil:
				if idx < *keys {
					want := valueFor(idx, *vlen)
					if len(v) != len(want) || !bytesEqual(v, want) {
						bad++
					}
				}
			case errors.Is(gerr, model.ErrNotFound):
				// 10% 缺失键，正常。
			default:
				other++
			}
		}
		wElapsed := time.Since(wStart)
		ioEnd := st.IO().Snapshot().Reads
		p := percentiles(lat)
		if p.P99 > maxP99 {
			maxP99 = p.P99
		}
		rpq := float64(ioEnd-ioStart) / float64(q)
		w := LongWindow{
			Index:         wi,
			StartMS:       float64(time.Since(runStart).Milliseconds()),
			DurationMS:    float64(wElapsed.Microseconds()) / 1000,
			Queries:       q,
			QPS:           float64(q) / wElapsed.Seconds(),
			P99NS:         p.P99,
			MaxNS:         wMax,
			DiskReads:     ioEnd - ioStart,
			ReadsPerQuery: rpq,
			BadValues:     bad,
			OtherErrors:   other,
		}
		windows = append(windows, w)
		totalQ += q
		totalReads += w.DiskReads
		totalBad += bad
		totalOther += other
		wi++
		fmt.Printf("[long] win#%02d t=%6.0fs q=%8d qps=%8.0f p99=%7.3fms reads/q=%.4f bad=%d other=%d\n",
			w.Index, w.StartMS/1000, q, w.QPS, float64(p.P99)/1e6, rpq, bad, other)
	}

	rssHWM := readRSSHWMKB()
	rssPeak := rssPeakPtr.Load()
	stopRSS()
	if err := st.Close(); err != nil {
		return err
	}

	firstRPQ := windows[0].ReadsPerQuery
	lastRPQ := windows[len(windows)-1].ReadsPerQuery
	trend := 1.0
	if firstRPQ > 0 {
		trend = lastRPQ / firstRPQ
	} else if lastRPQ == 0 {
		trend = 1
	}
	pass := trend <= 1.3 && maxP99 <= MaxP99NS && rssHWM <= MaxRSSKB && totalBad == 0 && totalOther == 0
	res := LongResult{
		Kind:         "long",
		Dir:          *dir,
		DurationMS:   float64(time.Since(runStart).Microseconds()) / 1000,
		Keys:         *keys,
		ValueLen:     *vlen,
		CacheMB:      *cacheMB,
		WindowSec:    window.Seconds(),
		TotalQueries: totalQ,
		TotalReads:   totalReads,
		OverallP99NS: maxP99,
		RSSPeakKB:    rssPeak,
		RSSHWMKB:     rssHWM,
		Windows:      windows,
		FirstRPQ:     firstRPQ,
		LastRPQ:      lastRPQ,
		Trend:        trend,
		BadValues:    totalBad,
		OtherErrors:  totalOther,
		Pass:         pass,
	}
	fmt.Printf("[long] totalQ=%d totalReads=%d trend=%.3f maxWindowP99=%.3fms rssHWM=%dKB pass=%v\n",
		totalQ, totalReads, trend, float64(maxP99)/1e6, rssHWM, pass)
	if *out != "" {
		if err := writeJSON(*out, res); err != nil {
			return err
		}
	}
	if !pass {
		return fmt.Errorf("长跑门槛未通过 trend=%.3f p99=%.3fms rss=%dKB bad=%d other=%d",
			trend, float64(maxP99)/1e6, rssHWM, totalBad, totalOther)
	}
	return nil
}
