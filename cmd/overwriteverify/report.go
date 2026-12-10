// Command overwriteverify 是本题（200 万键反复覆盖导致内存膨胀、
// 删除不回收、读延迟退化）的可复现验收程序。
//
// 三个子命令分别对应验收的三个部分，且各自在独立进程中运行
// （保证 naive 故障实现的内存高水位不会污染修复版的 RSS 测量）：
//
//	naive   复现故障实现的膨胀曲线（版本永久追加 / 删除不回收 / 读退化）
//	accept  对 internal/versionkv.Store 跑题面全部硬性 SLA 与一致性场景
//	long    在内存上限附近持续覆盖+删除/重插的长稳与延迟漂移观测
//	gate    汇总三份 JSON 报告，生成 SUMMARY.md，任一硬门失败则退出非零
//
// 所有阈值都来自题面原文（800MB、3ms、2000000 键、并发一致），
// 每个 Check 都是真正参与判定的硬门，不存在“指标缺失即通过”的参考门。
package main

import (
	"encoding/binary"
	"encoding/json"
	"fmt"
	"os"
	"runtime"
	"sort"
	"time"

	"gokv/internal/versionkv"
)

// taskUID 是本任务在反馈平台的记录 ID，写入报告便于溯源。
const taskUID = "reczz28jocd7RQ11"

// valueMagic 是载荷头 magic，读者据此识别完整包。
const valueMagic = "GOKVOV1!"

// Check 是一条验收门。Measured 与 Threshold 同时落盘，方便复核。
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

// HostInfo 记录运行环境，评审可据此判断数据是否来自目标规模的机器。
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
	// Pass 为所有 Hard 检查是否全部通过。
	Pass  bool           `json:"pass"`
	Extra map[string]any `json:"extra,omitempty"`
}

func newReport(scenario string, cfg map[string]any) *Report {
	return &Report{
		Scenario:  scenario,
		UID:       taskUID,
		StartedAt: time.Now().Format(time.RFC3339),
		Host: HostInfo{
			GoVersion:  runtime.Version(),
			CPUs:       runtime.NumCPU(),
			MemTotalMB: versionkv.MemTotalBytes() / (1 << 20),
			MemAvailMB: versionkv.MemAvailableBytes() / (1 << 20),
		},
		Config: cfg,
	}
}

func (r *Report) add(c Check) { r.Checks = append(r.Checks, c) }

// finish 计算总判定；只有 Hard 门参与 Pass。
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

func dirOf(p string) string {
	for i := len(p) - 1; i >= 0; i-- {
		if p[i] == '/' {
			return p[:i]
		}
	}
	return "."
}

// printChecks 把检查结果打到 stdout（同时被 shell tee 进日志）。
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
		fmt.Printf("[%s][%s] %-34s measured=%-12.4f %-5s threshold=%-18s %s\n",
			mark, hard, c.Name, c.Measured, c.Unit, c.Threshold, c.Detail)
	}
	if r.Pass {
		fmt.Printf("---- %s: 全部硬门通过 ----\n", r.Scenario)
	} else {
		fmt.Printf("---- %s: 存在未通过硬门 ----\n", r.Scenario)
	}
}

// latencyStats 收集单次读延迟样本并给出精确分位数。
type latencyStats struct {
	samples []time.Duration
}

func (l *latencyStats) record(d time.Duration) { l.samples = append(l.samples, d) }

type latencyPercentiles struct {
	Avg  time.Duration
	P50  time.Duration
	P95  time.Duration
	P99  time.Duration
	P999 time.Duration
	Max  time.Duration
	N    int
}

func (l *latencyStats) percentiles() latencyPercentiles {
	var p latencyPercentiles
	p.N = len(l.samples)
	if p.N == 0 {
		return p
	}
	s := append([]time.Duration(nil), l.samples...)
	sort.Slice(s, func(i, j int) bool { return s[i] < s[j] })
	var sum time.Duration
	for _, d := range s {
		sum += d
	}
	p.Avg = sum / time.Duration(len(s))
	p.P50 = percentileDuration(s, 0.50)
	p.P95 = percentileDuration(s, 0.95)
	p.P99 = percentileDuration(s, 0.99)
	p.P999 = percentileDuration(s, 0.999)
	p.Max = s[len(s)-1]
	return p
}

func percentileDuration(sorted []time.Duration, q float64) time.Duration {
	idx := int(float64(len(sorted)-1) * q)
	if idx < 0 {
		idx = 0
	}
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	return sorted[idx]
}

func ms(d time.Duration) float64 { return float64(d) / float64(time.Millisecond) }

// xorshift64 是确定性随机源，保证验收可复现。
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

func (x *xorshift) index(n int) int { return int(x.next() % uint64(n)) }

// reservoir 是固定容量的均匀蓄水池抽样：高吞吐并发阶段每条读延迟都经过它，
// 但最多保留 cap 个样本，避免“测量本身”吃掉数百 MB 内存而干扰 RSS 门。
type reservoir struct {
	cap  int
	s    []time.Duration
	seen int64
	rng  *xorshift
}

func newReservoir(capacity int, seed uint64) *reservoir {
	return &reservoir{cap: capacity, s: make([]time.Duration, 0, capacity), rng: newRNG(seed)}
}

func (r *reservoir) add(d time.Duration) {
	r.seen++
	if len(r.s) < r.cap {
		r.s = append(r.s, d)
		return
	}
	// 第 seen 个样本以 cap/seen 概率替换池中均匀位置（Vitter 蓄水池）。
	if j := r.rng.index(int(r.seen)); j < r.cap {
		r.s[j] = d
	}
}

// keyAt 生成题面规模的定长键：k0000000 … k1999999（8 字节）。
func keyAt(i int) string { return fmt.Sprintf("k%07d", i) }

// workloadValue 生成 size 字节的确定性负载：
// 前 8 字节 magic，[8:16] 为轮次/标签（小端），其余为可复现填充。
func workloadValue(tag uint64, size, seed int) []byte {
	v := make([]byte, size)
	copy(v[:8], valueMagic)
	binary.LittleEndian.PutUint64(v[8:16], uint64(tag))
	for j := 16; j < size; j++ {
		v[j] = byte(uint64(tag)*uint64(j+1) + uint64(seed) + uint64(j))
	}
	return v
}

// sealedValue 生成带校验和的完整包（用于并发一致性校验）：
// 末字节为 [8:size-1] 的异或和。
func sealedValue(tag uint64, writerID, size int) []byte {
	v := make([]byte, size)
	copy(v[:8], valueMagic)
	binary.LittleEndian.PutUint64(v[8:16], tag)
	v[16] = byte(writerID)
	for j := 17; j < size-1; j++ {
		v[j] = byte(tag*uint64(j+1) + uint64(writerID) + uint64(j))
	}
	var cs byte
	for _, b := range v[8 : size-1] {
		cs ^= b
	}
	v[size-1] = cs
	return v
}

// verifySealed 校验并发期读到的包是否完整、未撕裂。
func verifySealed(got []byte, size int) bool {
	if len(got) != size || string(got[:8]) != valueMagic {
		return false
	}
	var cs byte
	for _, b := range got[8 : size-1] {
		cs ^= b
	}
	return cs == got[size-1]
}

// finalValue 是静止后全量收敛 sweep 写入的最终值（每键可独立复算比对）。
func finalValue(i, size int) []byte {
	tag := uint64(0xF1A7)<<32 | uint64(i)
	return workloadValue(tag, size, i)
}

func rssMB() float64       { return float64(versionkv.ProcessRSSBytes()) / (1 << 20) }
func peakRSSMB() float64   { return float64(versionkv.PeakRSSBytes()) / (1 << 20) }
func heapAllocMB() float64 { return float64(versionkv.HeapAllocBytes()) / (1 << 20) }

func boolToFloat(b bool) float64 {
	if b {
		return 1
	}
	return 0
}
