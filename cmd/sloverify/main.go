// Command sloverify 是本题（UID reczz28juCBMr7hy：LSM 层数 3→8 后逐层
// 探测放大读延迟、相邻层文件数接近导致选择器每秒来回切换 40 次）的
// 可复现验收程序。三个子命令：
//
//	sloverify osc                       确定性复现「40 次/秒切换」并验证稳定选择器
//	sloverify run --preset quick|ten|large|soak [覆盖参数] --out report.json
//	sloverify gate --summary SUMMARY.md report1.json report2.json ...
//
// 所有硬门阈值直接取自题面：读 p99 ≤ 12ms、切换 ≤ 3 次/秒、
// 常驻（峰值）内存 ≤ 300MB、读到的值一致（含重开全键核对）、
// 8 层边界首/尾窗口不退化。任一硬门不过，run/gate 以非零退出。
package main

import (
	"encoding/json"
	"fmt"
	"os"
	"runtime"
	"time"
)

// 题面 SLO 阈值。
const (
	sloP99MaxMs      = 12.0
	sloSwitchMaxPerS = 3.0
	sloMemMaxMB      = 300.0
	sloDegradeFactor = 1.5
	sloDegradeAddMs  = 1.0
	sloOscCadenceHz  = 40.0
	sloOscDurationS  = 5.0
	sloOscStep       = 25 * time.Millisecond
)

type checks struct {
	P99       bool `json:"P99"`
	Switches  bool `json:"Switches"`
	Memory    bool `json:"Memory"`
	Values    bool `json:"Values"`
	NoDegrade bool `json:"NoDegrade"`
}

func (c checks) all() bool {
	return c.P99 && c.Switches && c.Memory && c.Values && c.NoDegrade
}

type hostInfo struct {
	GoVersion  string `json:"go_version"`
	CPUs       int    `json:"cpus"`
	MemTotalMB int64  `json:"mem_total_mb"`
	MemAvailMB int64  `json:"mem_available_mb"`
}

type levelJSON struct {
	Level int   `json:"level"`
	Files int   `json:"files"`
	Bytes int64 `json:"bytes"`
}

// report 是 run 子命令的 JSON 报告；字段名与首轮 artifacts/slo-*.json 对齐，
// 便于对照，新增字段为超集。
type report struct {
	Scenario  string   `json:"scenario"`
	UID       string   `json:"uid"`
	StartedAt string   `json:"started_at"`
	Host      hostInfo `json:"host"`

	DurationSec float64 `json:"duration_sec"`
	Keys        int     `json:"keys"`
	ValueBytes  int     `json:"value_bytes"`
	Readers     int     `json:"readers"`
	Writers     int     `json:"writers"`
	Seeded      bool    `json:"seeded"`

	Reads       int64 `json:"reads"`
	ReadErrors  int64 `json:"read_errors"`
	ValueErrors int64 `json:"value_errors"`
	WriteOps    int64 `json:"write_ops"`
	WriteErrors int64 `json:"write_errors,omitempty"`

	P50Ms  float64 `json:"p50_ms"`
	P99Ms  float64 `json:"p99_ms"`
	P999Ms float64 `json:"p999_ms"`
	MaxMs  float64 `json:"max_ms"`

	SwitchPerSec float64 `json:"switch_per_sec"`
	Switches     int64   `json:"switches"`
	Decisions    int64   `json:"decisions"`

	Depth       int         `json:"depth"`
	MaxOccupied int         `json:"max_occupied_level"`
	Levels      []levelJSON `json:"levels,omitempty"`

	ResidentMB     float64 `json:"resident_mb"`
	ResidentPeakMB float64 `json:"resident_peak_mb"`
	HeapInuseMB    float64 `json:"heap_inuse_mb"`
	CacheMB        float64 `json:"cache_mb"`
	MemtableMB     float64 `json:"memtable_mb"`
	CompactMB      float64 `json:"compact_mb"`

	ReopenOK      bool   `json:"reopen_ok"`
	ReopenChecked int    `json:"reopen_checked"`
	ReopenBad     int    `json:"reopen_bad"`
	FirstBadKey   string `json:"first_bad_key,omitempty"`

	FirstWindowP99Ms        float64 `json:"first_window_p99_ms"`
	LastWindowP99Ms         float64 `json:"last_window_p99_ms"`
	FirstWindowSwitchPerSec float64 `json:"first_window_switch_per_sec"`
	LastWindowSwitchPerSec  float64 `json:"last_window_switch_per_sec"`

	Checks   checks   `json:"checks"`
	Pass     bool     `json:"pass"`
	Failures []string `json:"failures,omitempty"`
}

type preset struct {
	Keys          int
	Seconds       float64
	Readers       int
	Writers       int
	ValueBytes    int
	MemtableBytes int
	CacheBytes    int64
	BaseBytes     int64
	L0Trigger     int
	SwitchGapMS   int
	SeedFiles     int
}

func presets() map[string]preset {
	return map[string]preset{
		// 种子 L1..L7 每层约 K/7 键、2 个文件；Base 取到使 L1（乃至相邻层）
		// 分数在 1 附近，测量期间后台整理真实级联，选择器被实际驱动。
		"quick": {Keys: 40000, Seconds: 5, Readers: 6, Writers: 3, ValueBytes: 64,
			MemtableBytes: 256 << 10, CacheBytes: 16 << 20, BaseBytes: 256 << 10,
			L0Trigger: 2, SwitchGapMS: 500, SeedFiles: 2},
		"ten": {Keys: 200000, Seconds: 10, Readers: 8, Writers: 3, ValueBytes: 64,
			MemtableBytes: 512 << 10, CacheBytes: 32 << 20, BaseBytes: 1 << 20,
			L0Trigger: 2, SwitchGapMS: 500, SeedFiles: 2},
		"large": {Keys: 1000000, Seconds: 15, Readers: 8, Writers: 2, ValueBytes: 64,
			MemtableBytes: 1 << 20, CacheBytes: 48 << 20, BaseBytes: 4 << 20,
			L0Trigger: 3, SwitchGapMS: 500, SeedFiles: 2},
		"soak": {Keys: 200000, Seconds: 60, Readers: 8, Writers: 2, ValueBytes: 64,
			MemtableBytes: 512 << 10, CacheBytes: 48 << 20, BaseBytes: 2 << 20,
			L0Trigger: 3, SwitchGapMS: 500, SeedFiles: 2},
	}
}

func main() {
	if len(os.Args) < 2 {
		usage()
		os.Exit(2)
	}
	switch os.Args[1] {
	case "osc":
		os.Exit(runOsc(os.Args[2:]))
	case "run":
		os.Exit(runCmd(os.Args[2:]))
	case "gate":
		os.Exit(runGate(os.Args[2:]))
	case "-h", "--help", "help":
		usage()
	default:
		fmt.Fprintf(os.Stderr, "未知子命令: %s\n", os.Args[1])
		usage()
		os.Exit(2)
	}
}

func usage() {
	fmt.Fprintln(os.Stderr, `usage: sloverify <osc|run|gate> [flags]

  osc                         40Hz 相邻层翻转：朴素选择器复现 ~40/s 切换，稳定选择器 <=3/s
  run --preset quick|ten|large|soak --out reports/slo/slo-quick.json
                              运行一个 SLO 场景并写 JSON 报告（硬门失败退出码 1）
  gate --summary reports/slo/SUMMARY.md a.json b.json ...
                              汇总报告生成 Markdown 验收结论（任一不过退出码 1）

run 可覆盖：--keys --seconds --readers --writers --value-bytes --memtable-mb
            --cache-mb --base-mb --l0-trigger --gap-ms --dir --out
            --seed=false --sync-writes`)
}

func ms(d time.Duration) float64 { return float64(d) / float64(time.Millisecond) }

func collectHostInfo() hostInfo {
	hi := hostInfo{GoVersion: runtime.Version(), CPUs: runtime.NumCPU()}
	if data, err := os.ReadFile("/proc/meminfo"); err == nil {
		for _, line := range splitLines(string(data)) {
			if len(line) >= 2 && hasPrefix(line, "MemTotal:") {
				hi.MemTotalMB = parseKBFields(line) / 1024
			}
			if len(line) >= 2 && hasPrefix(line, "MemAvailable:") {
				hi.MemAvailMB = parseKBFields(line) / 1024
			}
		}
	}
	return hi
}

func writeJSON(path string, v any) error {
	if dir := dirOf(path); dir != "" {
		_ = os.MkdirAll(dir, 0o755)
	}
	b, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return err
	}
	b = append(b, '\n')
	return os.WriteFile(path, b, 0o644)
}
