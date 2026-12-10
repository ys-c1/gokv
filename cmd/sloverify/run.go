package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"time"

	"gokv/internal/engine"
)

type runFlags struct {
	preset     string
	keys       int
	seconds    float64
	readers    int
	writers    int
	valueBytes int
	memtableMB int
	cacheMB    int64
	baseMB     int64
	l0Trigger  int
	gapMS      int
	seed       bool
	syncWrites bool
	dir        string
	out        string
	clean      bool
}

func runCmd(args []string) int {
	fs := flag.NewFlagSet("run", flag.ContinueOnError)
	var f runFlags
	fs.StringVar(&f.preset, "preset", "quick", "场景预设：quick|ten|large|soak|custom")
	fs.IntVar(&f.keys, "keys", 0, "键空间大小（覆盖预设）")
	fs.Float64Var(&f.seconds, "seconds", 0, "测量时长秒（覆盖预设）")
	fs.IntVar(&f.readers, "readers", 0, "读者数")
	fs.IntVar(&f.writers, "writers", 0, "写者数")
	fs.IntVar(&f.valueBytes, "value-bytes", 0, "值字节数")
	fs.IntVar(&f.memtableMB, "memtable-mb", 0, "活跃内存表上限 MB")
	fs.Int64Var(&f.cacheMB, "cache-mb", 0, "块缓存预算 MB")
	fs.Int64Var(&f.baseMB, "base-mb", 0, "L1 字节目标 MB（层目标按 4 倍递增）")
	fs.IntVar(&f.l0Trigger, "l0-trigger", 0, "L0 文件触发线")
	fs.IntVar(&f.gapMS, "gap-ms", 0, "选择器换层最小间隔 ms")
	fs.BoolVar(&f.seed, "seed", true, "是否预铺 L1..L7 八层布局（--seed=false 关闭）")
	fs.BoolVar(&f.syncWrites, "sync-writes", false, "每次写 fsync WAL（性能场景默认关；崩溃语义由 Go 崩溃测试覆盖）")
	fs.StringVar(&f.dir, "dir", "", "数据目录（默认 .slo-run/<preset>）")
	fs.StringVar(&f.out, "out", "", "报告 JSON 输出路径（默认 reports/slo/slo-<preset>.json）")
	fs.BoolVar(&f.clean, "clean", true, "运行前删除数据目录")
	if err := fs.Parse(args); err != nil {
		return 2
	}

	// 以预设为底，仅覆盖命令行显式传入的参数。
	p := presets()[f.preset]
	visited := map[string]bool{}
	fs.Visit(func(fl *flag.Flag) { visited[fl.Name] = true })
	if visited["keys"] {
		p.Keys = f.keys
	}
	if visited["seconds"] {
		p.Seconds = f.seconds
	}
	if visited["readers"] {
		p.Readers = f.readers
	}
	if visited["writers"] {
		p.Writers = f.writers
	}
	if visited["value-bytes"] {
		p.ValueBytes = f.valueBytes
	}
	if visited["memtable-mb"] {
		p.MemtableBytes = f.memtableMB << 20
	}
	if visited["cache-mb"] {
		p.CacheBytes = f.cacheMB << 20
	}
	if visited["base-mb"] {
		p.BaseBytes = f.baseMB << 20
	}
	if visited["l0-trigger"] {
		p.L0Trigger = f.l0Trigger
	}
	if visited["gap-ms"] {
		p.SwitchGapMS = f.gapMS
	}
	seed := p.SeedFiles > 0 || f.seed
	if !f.seed && visited["seed"] {
		seed = false
	}

	dir := f.dir
	if dir == "" {
		dir = fmt.Sprintf(".slo-run/%s", f.preset)
	}
	out := f.out
	if out == "" {
		out = fmt.Sprintf("reports/slo/slo-%s.json", f.preset)
	}
	if f.clean {
		if err := os.RemoveAll(dir); err != nil {
			fmt.Fprintln(os.Stderr, "清理数据目录失败:", err)
			return 2
		}
	}

	cfg := engine.WorkloadConfig{
		Dir:               dir,
		Keys:              p.Keys,
		ValueBytes:        p.ValueBytes,
		Readers:           p.Readers,
		Writers:           p.Writers,
		Duration:          time.Duration(p.Seconds * float64(time.Second)),
		MemtableBytes:     p.MemtableBytes,
		BlockCacheBytes:   p.CacheBytes,
		LevelBaseBytes:    p.BaseBytes,
		L0Trigger:         p.L0Trigger,
		SwitchGap:         time.Duration(p.SwitchGapMS) * time.Millisecond,
		Seed:              seed,
		SeedFilesPerLevel: p.SeedFiles,
		SyncWrites:        f.syncWrites,
		DrainTimeout:      90 * time.Second,
	}

	started := time.Now()
	res, err := engine.RunWorkload(cfg)
	if err != nil {
		fmt.Fprintln(os.Stderr, "负载执行失败:", err)
		return 1
	}

	rep := buildReport(f.preset, started, cfg, res)
	rep.Checks = evaluate(rep)
	rep.Pass = rep.Checks.all()
	if !rep.Pass {
		rep.Failures = failureReasons(rep)
	}
	if err := writeJSON(out, rep); err != nil {
		fmt.Fprintln(os.Stderr, "写报告失败:", err)
		return 1
	}
	b, _ := json.MarshalIndent(rep, "", "  ")
	fmt.Println(string(b))
	if rep.Pass {
		fmt.Printf("PASS [%s]: p99=%.3fms (≤12) switch=%.2f/s (≤3) peakRSS=%.1fMB (≤300) values=%d reopen=%v\n",
			f.preset, rep.P99Ms, rep.SwitchPerSec, rep.ResidentPeakMB, rep.ValueErrors, rep.ReopenOK)
		return 0
	}
	for _, m := range rep.Failures {
		fmt.Println("FAIL:", m)
	}
	return 1
}

func buildReport(presetName string, started time.Time, cfg engine.WorkloadConfig, r *engine.WorkloadResult) report {
	levels := make([]levelJSON, 0, len(r.Levels))
	for _, l := range r.Levels {
		levels = append(levels, levelJSON{Level: l.Level, Files: l.Files, Bytes: l.Bytes})
	}
	return report{
		Scenario:                presetName,
		UID:                     "reczz28juCBMr7hy",
		StartedAt:               started.Format(time.RFC3339),
		Host:                    collectHostInfo(),
		DurationSec:             r.Duration.Seconds(),
		Keys:                    r.Keys,
		ValueBytes:              r.ValueBytes,
		Readers:                 r.Readers,
		Writers:                 r.Writers,
		Seeded:                  r.Seeded,
		Reads:                   r.Reads,
		ReadErrors:              r.ReadErrors,
		ValueErrors:             r.ValueErrors,
		WriteOps:                r.WriteOps,
		WriteErrors:             r.WriteErrors,
		P50Ms:                   ms(r.P50),
		P99Ms:                   ms(r.P99),
		P999Ms:                  ms(r.P999),
		MaxMs:                   ms(r.Max),
		SwitchPerSec:            r.SwitchPerS,
		Switches:                r.Switches,
		Decisions:               r.Decisions,
		Depth:                   r.Depth,
		MaxOccupied:             r.MaxOccupied,
		Levels:                  levels,
		ResidentMB:              r.ResidentMB,
		ResidentPeakMB:          r.ResidentPeakMB,
		HeapInuseMB:             r.HeapInuseMB,
		CacheMB:                 float64(r.CacheBytes) / (1 << 20),
		MemtableMB:              float64(r.MemtableBytes) / (1 << 20),
		CompactMB:               float64(r.CompactBytes) / (1 << 20),
		ReopenOK:                r.ReopenOK,
		ReopenChecked:           r.ReopenChecked,
		ReopenBad:               r.ReopenBad,
		FirstBadKey:             r.FirstBadKey,
		FirstWindowP99Ms:        ms(r.FirstWindowP99),
		LastWindowP99Ms:         ms(r.LastWindowP99),
		FirstWindowSwitchPerSec: r.FirstWindowSwPerS,
		LastWindowSwitchPerSec:  r.LastWindowSwPerS,
	}
}

func evaluate(r report) checks {
	c := checks{}
	c.P99 = r.P99Ms <= sloP99MaxMs
	c.Switches = r.SwitchPerSec <= sloSwitchMaxPerS &&
		r.LastWindowSwitchPerSec <= sloSwitchMaxPerS
	c.Memory = r.ResidentPeakMB <= sloMemMaxMB && r.ResidentMB <= sloMemMaxMB &&
		r.HeapInuseMB <= sloMemMaxMB
	c.Values = r.ValueErrors == 0 && r.ReadErrors == 0 && r.WriteErrors == 0 &&
		r.ReopenOK && r.ReopenBad == 0 && r.ReopenChecked == r.Keys
	degradeLimit := r.FirstWindowP99Ms*sloDegradeFactor + sloDegradeAddMs
	c.NoDegrade = r.LastWindowP99Ms <= degradeLimit &&
		r.LastWindowSwitchPerSec <= sloSwitchMaxPerS
	return c
}

func failureReasons(r report) []string {
	var out []string
	if !r.Checks.P99 {
		out = append(out, fmt.Sprintf("读 p99 %.3fms > %.0fms", r.P99Ms, sloP99MaxMs))
	}
	if !r.Checks.Switches {
		out = append(out, fmt.Sprintf("切换 %.2f/s（尾窗 %.2f/s）> %.0f/s",
			r.SwitchPerSec, r.LastWindowSwitchPerSec, sloSwitchMaxPerS))
	}
	if !r.Checks.Memory {
		out = append(out, fmt.Sprintf("内存：峰值 RSS %.1fMB / 当前 %.1fMB / HeapInuse %.1fMB，门限 %.0fMB",
			r.ResidentPeakMB, r.ResidentMB, r.HeapInuseMB, sloMemMaxMB))
	}
	if !r.Checks.Values {
		out = append(out, fmt.Sprintf("一致性：valueErrs=%d readErrs=%d writeErrs=%d reopen=%v bad=%d/%d first=%q",
			r.ValueErrors, r.ReadErrors, r.WriteErrors, r.ReopenOK, r.ReopenBad, r.ReopenChecked, r.FirstBadKey))
	}
	if !r.Checks.NoDegrade {
		out = append(out, fmt.Sprintf("长期退化：首窗 p99 %.3fms → 尾窗 %.3fms（上限 %.2fms），尾窗切换 %.2f/s",
			r.FirstWindowP99Ms, r.LastWindowP99Ms,
			r.FirstWindowP99Ms*sloDegradeFactor+sloDegradeAddMs, r.LastWindowSwitchPerSec))
	}
	return out
}
