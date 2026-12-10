// Command indexverify 是 internal/index 重设计的一键 SLO 验收程序。
//
//	go run ./cmd/indexverify slo [flags]
//	bash scripts/verify.sh
//
// 它用确定性数据集复现题面场景（90000 个索引项、极不均匀键分布与访问、
// 并发读写、长期多轮），测量并断言：
//   - 单次定位经过的块层数 ≤ 3（逐调用统计，含冷/热/偏斜/并发）；
//   - 真实定位 p99 ≤ 6ms（单线程混合负载 + 24 读者并发写负载）；
//   - 索引常驻内存 ≤ 128MB（按索引结构精确记账，并附进程 RSS）；
//   - 并发读写下定位与参照有序日志 0 不一致；
//   - 定位计数与实际调用严格对账；
//   - 偏斜负载连续多轮 p99/块数不退化；
//   - 朴素深层索引复现“12 块”退化，并用题面观测标定的块读延迟模型
//     投影新旧索引的 I/O p99。
//
// 任一硬指标不达标则退出码非 0，并写出 JSON 报告。
package main

import (
	"fmt"
	"math/rand"
	"os"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"time"
)

const (
	// SLO 阈值（题面最终要求）。
	thresholdBlocks      = 3
	thresholdP99MS       = 6.0
	thresholdMemoryMB    = 128.0
	thresholdDegradeMult = 3.0 // 长期轮次 p99 相对首轮的允许放大（绝对值仍受 6ms 硬约束）

	// 题面观测标定的朴素块读延迟模型：旧索引 12 个串行块读 -> p99≈38ms。
	// 每块读延迟均匀分布于 [ioLatBaseMS, ioLatBaseMS+ioLatSpreadMS]，
	// 12 个独立样本之和的 p99 约为 38ms（见 baseline.go 的蒙特卡洛）。
	ioLatBaseMS    = 2.2
	ioLatSpreadMS  = 1.4
	ioModelSamples = 200000
)

// Entry 是验收数据集的索引项（与 index.Entry 同形，直接转换）。
type Entry struct {
	Key    string
	Offset int64
}

// skewedEntries 生成 n 个严格递增、键分布极不均匀的索引项：
// 75% 集中在短前缀稠密热区，20% 在中等前缀温区，5% 在长键稀疏尾部。
// 三个前缀字典序 a-hot < m-warm < z-long，段内定宽补零保证有序。
func skewedEntries(n int, seed int64) []Entry {
	rng := rand.New(rand.NewSource(seed))
	na := n * 75 / 100
	nb := n * 20 / 100
	nc := n - na - nb
	e := make([]Entry, 0, n)
	for i := 0; i < na; i++ {
		e = append(e, Entry{Key: fmt.Sprintf("a-hot-%08d", i), Offset: int64(i * 64)})
	}
	for i := 0; i < nb; i++ {
		e = append(e, Entry{Key: fmt.Sprintf("m-warm-%07d", i), Offset: int64((na + i) * 64)})
	}
	for i := 0; i < nc; i++ {
		e = append(e, Entry{
			Key:    fmt.Sprintf("z-long-tail-%012d-%06x-%04d", i, rng.Uint64()%1<<32, rng.Intn(10000)),
			Offset: int64((na + nb + i) * 64),
		})
	}
	return e
}

// queryPlan 描述一个查询的生成类别。
type queryPlan struct {
	Key      string
	Category string // hot-zipf | uniform | miss-low | miss-high
}

// buildQueries 生成确定性查询计划：70% zipf 热点（其中 80% 集中在最热 2% 键）、
// 20% 均匀、10% 越界/缺失（低于首键与高于末键各半）。
func buildQueries(entries []Entry, n int, seed int64) []queryPlan {
	rng := rand.New(rand.NewSource(seed))
	hotN := len(entries) / 50
	if hotN < 1 {
		hotN = 1
	}
	q := make([]queryPlan, n)
	for i := range q {
		r := rng.Float64()
		switch {
		case r < 0.70:
			if rng.Float64() < 0.8 {
				q[i] = queryPlan{Key: entries[rng.Intn(hotN)].Key, Category: "hot-zipf"}
			} else {
				q[i] = queryPlan{Key: entries[rng.Intn(len(entries))].Key, Category: "hot-zipf"}
			}
		case r < 0.90:
			q[i] = queryPlan{Key: entries[rng.Intn(len(entries))].Key, Category: "uniform"}
		case rng.Intn(2) == 0:
			q[i] = queryPlan{Key: fmt.Sprintf("__miss-low-%08d", rng.Intn(1<<28)), Category: "miss-low"}
		default:
			q[i] = queryPlan{Key: fmt.Sprintf("zzz-miss-high-%08d", rng.Intn(1<<28)), Category: "miss-high"}
		}
	}
	return q
}

// durationMS 把时长转毫秒浮点。
func durationMS(d time.Duration) float64 { return float64(d) / float64(time.Millisecond) }

// histReport 是延迟分布。
type histReport struct {
	Samples int64   `json:"samples"`
	P50MS   float64 `json:"p50_ms"`
	P95MS   float64 `json:"p95_ms"`
	P99MS   float64 `json:"p99_ms"`
	P999MS  float64 `json:"p999_ms"`
	MaxMS   float64 `json:"max_ms"`
	MeanMS  float64 `json:"mean_ms"`
}

func makeHist(samples []float64) histReport {
	if len(samples) == 0 {
		return histReport{}
	}
	sorted := append([]float64(nil), samples...)
	sort.Float64s(sorted)
	var sum float64
	for _, v := range samples {
		sum += v
	}
	at := func(p float64) float64 { return sorted[int(float64(len(sorted)-1)*p)] }
	return histReport{
		Samples: int64(len(samples)),
		P50MS:   at(0.50),
		P95MS:   at(0.95),
		P99MS:   at(0.99),
		P999MS:  at(0.999),
		MaxMS:   sorted[len(sorted)-1],
		MeanMS:  sum / float64(len(samples)),
	}
}

// hostInfo 记录验收环境，便于报告复核。
type hostInfo struct {
	Hostname    string  `json:"hostname"`
	OS          string  `json:"os"`
	Arch        string  `json:"arch"`
	CPUCores    int     `json:"cpu_cores"`
	GoVersion   string  `json:"go_version"`
	VMRSSMB     float64 `json:"vm_rss_mb,omitempty"`
	HeapAllocMB float64 `json:"heap_alloc_mb,omitempty"`
	SysMB       float64 `json:"sys_mb,omitempty"`
}

func readHostInfo() hostInfo {
	h := hostInfo{OS: runtime.GOOS, Arch: runtime.GOARCH, CPUCores: runtime.NumCPU(), GoVersion: runtime.Version()}
	if host, err := os.Hostname(); err == nil {
		h.Hostname = host
	}
	if rss, ok := readLinuxRSSBytes(); ok {
		h.VMRSSMB = mb(rss)
	}
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	h.HeapAllocMB = mb(int64(ms.HeapAlloc))
	h.SysMB = mb(int64(ms.Sys))
	return h
}

// readLinuxRSSBytes 读取 /proc/self/status 的 VmRSS（Linux/WSL）。
func readLinuxRSSBytes() (int64, bool) {
	b, err := os.ReadFile("/proc/self/status")
	if err != nil {
		return 0, false
	}
	for _, line := range strings.Split(string(b), "\n") {
		if strings.HasPrefix(line, "VmRSS:") {
			fields := strings.Fields(line)
			if len(fields) >= 2 {
				kB, err := strconv.ParseInt(fields[1], 10, 64)
				if err == nil {
					return kB * 1024, true
				}
			}
		}
	}
	return 0, false
}

// mb 把字节转 MB。
func mb(b int64) float64 { return float64(b) / 1024 / 1024 }

func mustMkdir(path string) {
	if err := os.MkdirAll(path, 0o755); err != nil {
		fmt.Fprintln(os.Stderr, "创建目录失败:", err)
		os.Exit(2)
	}
}
