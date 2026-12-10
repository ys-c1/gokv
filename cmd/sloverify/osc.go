package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"time"

	"gokv/internal/tier"
)

// oscReport 是「相邻两层文件数接近导致选择器来回切换」的确定性故障复现与
// 修复验证报告。序列与 internal/tier/stable_test.go 的事故场景一致：
// 每 25ms（40 次/秒）两层计数 25/24 翻转一次朴素赢家。
type oscReport struct {
	Scenario           string    `json:"scenario"`
	UID                string    `json:"uid"`
	StartedAt          string    `json:"started_at"`
	CadenceHz          float64   `json:"cadence_hz"`
	DurationSec        float64   `json:"duration_sec"`
	Ticks              int       `json:"ticks"`
	NaiveSwitches      int       `json:"naive_switches"`
	NaiveSwitchPerSec  float64   `json:"naive_switch_per_sec"`
	StableSwitches     int64     `json:"stable_switches"`
	StableDecisions    int64     `json:"stable_decisions"`
	StableSwitchPerSec float64   `json:"stable_switch_per_sec"`
	StableGapMS        float64   `json:"stable_gap_ms"`
	StableMargin       float64   `json:"stable_margin"`
	Checks             oscChecks `json:"checks"`
	Pass               bool      `json:"pass"`
}

type oscChecks struct {
	NaiveReproduces bool `json:"naive_reproduces_ge_30ps"`
	StableUnderSLO  bool `json:"stable_under_3ps"`
}

func runOsc(args []string) int {
	fs := flag.NewFlagSet("osc", flag.ContinueOnError)
	out := fs.String("out", "reports/slo/oscillation.json", "报告输出路径")
	secs := fs.Float64("seconds", sloOscDurationS, "模拟时长（秒）")
	gapMS := fs.Float64("gap-ms", 500, "稳定选择器换层最小间隔（毫秒）")
	margin := fs.Float64("margin", 1.25, "换层迟滞倍数")
	if err := fs.Parse(args); err != nil {
		return 2
	}

	ticks := int(sloOscCadenceHz * *secs)
	step := time.Duration(float64(time.Second) / sloOscCadenceHz)

	// 朴素规则：直接用仓库原有的 tier.Pick（maxFiles=20，两层 25/24 都过线）。
	var candidates []int
	for i := 0; i < ticks; i++ {
		var levels []tier.Level
		if i%2 == 0 {
			levels = []tier.Level{{Files: 0}, {Files: 25}, {Files: 24}}
		} else {
			levels = []tier.Level{{Files: 0}, {Files: 24}, {Files: 25}}
		}
		got, ok := tier.Pick(levels, 20)
		if !ok {
			fmt.Fprintln(os.Stderr, "osc: 朴素选择器无候选")
			return 1
		}
		candidates = append(candidates, got)
	}
	naiveSw := tier.NaiveSwitches(candidates)

	// 稳定选择器：同样的分数翻转（Files/20：1.25 vs 1.20），合成时钟驱动。
	cfg := tier.DefaultStableConfig()
	cfg.MinSwitchGap = time.Duration(*gapMS * float64(time.Millisecond))
	cfg.Margin = *margin
	sel := tier.NewStableSelector(cfg)
	start := time.Unix(0, 0)
	for i := 0; i < ticks; i++ {
		var scores []float64
		if i%2 == 0 {
			scores = []float64{0, 1.25, 1.20, 0, 0, 0, 0, 0}
		} else {
			scores = []float64{0, 1.20, 1.25, 0, 0, 0, 0, 0}
		}
		sel.DecideAt(scores, start.Add(time.Duration(i)*step))
	}
	dec, stableSw := sel.Stats()

	rep := oscReport{
		Scenario:           "selector-oscillation-40hz",
		UID:                "reczz28juCBMr7hy",
		StartedAt:          time.Now().Format(time.RFC3339),
		CadenceHz:          sloOscCadenceHz,
		DurationSec:        *secs,
		Ticks:              ticks,
		NaiveSwitches:      naiveSw,
		NaiveSwitchPerSec:  float64(naiveSw) / *secs,
		StableSwitches:     stableSw,
		StableDecisions:    dec,
		StableSwitchPerSec: float64(stableSw) / *secs,
		StableGapMS:        *gapMS,
		StableMargin:       *margin,
	}
	rep.Checks.NaiveReproduces = rep.NaiveSwitchPerSec >= 30
	rep.Checks.StableUnderSLO = rep.StableSwitchPerSec <= sloSwitchMaxPerS
	rep.Pass = rep.Checks.NaiveReproduces && rep.Checks.StableUnderSLO

	b, _ := json.MarshalIndent(rep, "", "  ")
	fmt.Println(string(b))
	if *out != "" {
		if err := writeJSON(*out, rep); err != nil {
			fmt.Fprintln(os.Stderr, "写 oscillation 报告失败:", err)
			return 1
		}
	}
	if rep.Pass {
		fmt.Printf("PASS: 朴素切换 %.1f/s 复现事故；稳定选择器 %.2f/s（阈值 ≤3/s）\n",
			rep.NaiveSwitchPerSec, rep.StableSwitchPerSec)
		return 0
	}
	fmt.Printf("FAIL: naiveReproduces=%v stableRate=%.2f/s\n",
		rep.Checks.NaiveReproduces, rep.StableSwitchPerSec)
	return 1
}
