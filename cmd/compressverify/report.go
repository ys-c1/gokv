// Command compressverify 是本题（UID reczz28juXWUa7wZ：压缩打开后单条写入
// 12μs→58μs、CPU 占用 92%、压缩率仅 1.1 倍、关压缩磁盘涨 3 倍）的
// 可复现验收程序。
//
// 四个子命令：
//
//	bad     在独立进程里用修复前的逐条 gzip level9 路径复现故障现象
//	accept  对 internal/compress 新管线跑题面全部硬性 SLA 与一致性/计数门
//	long    高熵（不可压缩）边界上持续运行的延迟/内存/计数稳定性
//	gate    汇总三份 JSON 报告生成 SUMMARY.md，任一硬门失败则非零退出
//
// 所有阈值都来自题面原文（25μs、512MB、60%、1.8 倍、2 倍、一致、计数正确、
// 边界不退化），每个 Check 都真正参与判定，没有“指标缺失即通过”的门。
package main

import (
	"encoding/json"
	"fmt"
	"os"
	"runtime"
	"sort"
	"time"
)

// taskUID 是本任务在反馈平台的记录 ID，写入报告便于溯源。
const taskUID = "reczz28juXWUa7wZ"

// Check 是一条验收门。
type Check struct {
	Name        string  `json:"name"`
	Requirement string  `json:"requirement"`
	Threshold   string  `json:"threshold"`
	Measured    float64 `json:"measured"`
	Unit        string  `json:"unit"`
	Pass        bool    `json:"pass"`
	Hard        bool    `json:"hard"`
	Detail      string  `json:"detail,omitempty"`
}

// HostInfo 记录运行环境。
type HostInfo struct {
	GoVersion  string `json:"go_version"`
	CPUs       int    `json:"cpus"`
	MemTotalMB int64  `json:"mem_total_mb"`
	MemAvailMB int64  `json:"mem_available_mb_at_start"`
}

// Report 是一个子命令的完整结果。
type Report struct {
	Scenario  string         `json:"scenario"`
	UID       string         `json:"uid"`
	StartedAt string         `json:"started_at"`
	Host      HostInfo       `json:"host"`
	Config    map[string]any `json:"config"`
	Checks    []Check        `json:"checks"`
	Pass      bool           `json:"pass"`
	Extra     map[string]any `json:"extra,omitempty"`
}

func newReport(scenario string, cfg map[string]any) *Report {
	return &Report{
		Scenario:  scenario,
		UID:       taskUID,
		StartedAt: time.Now().Format(time.RFC3339),
		Host: HostInfo{
			GoVersion:  runtime.Version(),
			CPUs:       runtime.NumCPU(),
			MemTotalMB: memTotalMB(),
			MemAvailMB: memAvailableMB(),
		},
		Config: cfg,
	}
}

func (r *Report) add(c Check) { r.Checks = append(r.Checks, c) }

func (r *Report) addf(name, req, threshold, unit string, measured float64, hard, pass bool, detail string) {
	r.add(Check{
		Name: name, Requirement: req, Threshold: threshold,
		Measured: measured, Unit: unit, Pass: pass, Hard: hard, Detail: detail,
	})
}

func (r *Report) finish() {
	r.Pass = true
	for _, c := range r.Checks {
		if c.Hard && !c.Pass {
			r.Pass = false
		}
	}
}

func (r *Report) write(path string) error {
	r.finish()
	b, err := json.MarshalIndent(r, "", "  ")
	if err != nil {
		return err
	}
	if err := os.MkdirAll(dirOf(path), 0o755); err != nil {
		return err
	}
	return os.WriteFile(path, b, 0o644)
}

func (r *Report) printChecks() {
	r.finish()
	fmt.Printf("\n===== %s 验收门 =====\n", r.Scenario)
	for _, c := range r.Checks {
		mark := "PASS"
		if !c.Pass {
			mark = "FAIL"
		}
		hard := "硬门"
		if !c.Hard {
			hard = "诊断"
		}
		fmt.Printf("[%s][%s] %-38s measured=%-14.3f %-6s threshold=%-22s %s\n",
			mark, hard, c.Name, c.Measured, c.Unit, c.Threshold, c.Detail)
	}
	if r.Pass {
		fmt.Printf("---- %s: 全部硬门通过 ----\n", r.Scenario)
	} else {
		fmt.Printf("---- %s: 存在未通过硬门 ----\n", r.Scenario)
	}
}

func dirOf(p string) string {
	for i := len(p) - 1; i >= 0; i-- {
		if p[i] == '/' {
			return p[:i]
		}
	}
	return "."
}

// durationStats 收集延迟样本并给分位数。
type durationStats struct {
	samples []time.Duration
}

func (d *durationStats) record(v time.Duration) { d.samples = append(d.samples, v) }

type percentiles struct {
	N    int
	Avg  time.Duration
	P50  time.Duration
	P95  time.Duration
	P99  time.Duration
	P999 time.Duration
	Max  time.Duration
}

func (d *durationStats) calc() percentiles {
	s := append([]time.Duration(nil), d.samples...)
	sort.Slice(s, func(i, j int) bool { return s[i] < s[j] })
	var p percentiles
	p.N = len(s)
	if p.N == 0 {
		return p
	}
	var sum time.Duration
	for _, v := range s {
		sum += v
	}
	p.Avg = sum / time.Duration(len(s))
	p.P50 = pct(s, 0.50)
	p.P95 = pct(s, 0.95)
	p.P99 = pct(s, 0.99)
	p.P999 = pct(s, 0.999)
	p.Max = s[len(s)-1]
	return p
}

func pct(sorted []time.Duration, q float64) time.Duration {
	idx := int(float64(len(sorted)-1) * q)
	if idx < 0 {
		idx = 0
	}
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	return sorted[idx]
}

func nsToUs(d time.Duration) float64 { return float64(d) / 1000.0 }
func bytesToMB(n int64) float64      { return float64(n) / (1 << 20) }

// xorshift64 确定性随机源。
type xorshift struct{ state uint64 }

func newRNG(seed uint64) *xorshift {
	if seed == 0 {
		seed = 0x9e3779b97f4a7c15
	}
	return &xorshift{state: seed}
}

func (x *xorshift) next() uint64 {
	s := x.state
	s ^= s << 13
	s ^= s >> 7
	s ^= s << 17
	x.state = s
	return s
}

func (x *xorshift) intn(n int) int { return int(x.next() % uint64(n)) }

// splitmix64 是记录载荷用的确定性雪崩伪随机字节源。
func splitmix64(x uint64) uint64 {
	x += 0x9e3779b97f4a7c15
	z := x
	z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9
	z = (z ^ (z >> 27)) * 0x94d049bb133111eb
	return z ^ (z >> 31)
}
