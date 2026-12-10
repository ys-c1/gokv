package main

import (
	"encoding/json"
	"fmt"
	"os"
	"runtime/debug"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// defaultDataDir 放在 ext4 的 /var/tmp（而非 tmpfs /tmp），
// 使磁盘 I/O 路径与真实落盘一致。
const defaultDataDir = "/var/tmp/gokv-p95"

func keyFor(i int) string { return fmt.Sprintf("key-%012d", i) }

// valueFor 是构建与读校验共用的确定性值函数，保证两次进程运行逐字节一致。
func valueFor(i, vlen int) []byte {
	v := make([]byte, vlen)
	x := uint64(i)*0x9e3779b97f4a7c15 + 0x123456789abcdef0
	for j := 0; j < vlen; j++ {
		x = x*6364136223846793005 + 1442695040888963407 + uint64(j)*0x9e3779b9
		v[j] = byte((x >> 33) ^ (x >> 17) ^ x)
	}
	return v
}

// Percentiles 延迟分位（纳秒）。
type Percentiles struct {
	P50  int64 `json:"p50_ns"`
	P90  int64 `json:"p90_ns"`
	P99  int64 `json:"p99_ns"`
	P999 int64 `json:"p999_ns"`
	Max  int64 `json:"max_ns"`
}

func percentiles(lat []int64) Percentiles {
	if len(lat) == 0 {
		return Percentiles{}
	}
	sorted := append([]int64(nil), lat...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	at := func(q float64) int64 {
		idx := int(float64(len(sorted)-1) * q)
		return sorted[idx]
	}
	return Percentiles{P50: at(0.50), P90: at(0.90), P99: at(0.99), P999: at(0.999), Max: sorted[len(sorted)-1]}
}

// Window 是一个测量时间/查询窗口的指标。
type Window struct {
	Index         int     `json:"index"`
	Queries       int     `json:"queries"`
	ElapsedMS     float64 `json:"elapsed_ms"`
	P99NS         int64   `json:"p99_ns"`
	DiskReads     int64   `json:"disk_reads"`
	DiskReadBytes int64   `json:"disk_read_bytes"`
	CacheHits     int64   `json:"cache_hits"`
	CacheMisses   int64   `json:"cache_misses"`
	BloomSkips    int64   `json:"bloom_skips"`
	NotFound      int64   `json:"not_found"`
	BadValues     int64   `json:"bad_values"`
	ReadsPerQuery float64 `json:"disk_reads_per_query"`
}

// PhaseResult 是一次读阶段（重启前/后）的完整结果。
type PhaseResult struct {
	Kind        string      `json:"kind"` // "read-phase"
	Phase       string      `json:"phase"`
	Dir         string      `json:"dir"`
	Seed        int64       `json:"seed"`
	RateQPS     int         `json:"rate_qps,omitempty"`
	Keys        int         `json:"keys"`
	ValueLen    int         `json:"value_len"`
	Warmup      int         `json:"warmup"`
	Queries     int         `json:"queries"`
	CacheMB     int64       `json:"cache_mb"`
	MemMB       int         `json:"mem_mb"`
	ElapsedMS   float64     `json:"elapsed_ms"`
	QPS         float64     `json:"qps"`
	Latency     Percentiles `json:"latency"`
	Windows     []Window    `json:"windows"`
	IO          any         `json:"io"`
	Cache       any         `json:"cache"`
	Levels      any         `json:"levels"`
	RSSPeakKB   int64       `json:"rss_peak_kb"`
	RSSHWMKB    int64       `json:"rss_hwm_kb"`
	ProcIO      ProcIO      `json:"proc_io"`
	Found       int64       `json:"found"`
	NotFound    int64       `json:"not_found"`
	BadValues   int64       `json:"bad_values"`
	OtherErrors int64       `json:"other_errors"`
	FirstErr    string      `json:"first_err,omitempty"`
}

// ProcIO 是 /proc/self/io 的增量。
type ProcIO struct {
	Syscr     int64 `json:"syscr"`
	ReadBytes int64 `json:"read_bytes"`
	Rchar     int64 `json:"rchar"`
}

func readProcIO() ProcIO {
	var p ProcIO
	raw, err := os.ReadFile("/proc/self/io")
	if err != nil {
		return p
	}
	for _, line := range strings.Split(string(raw), "\n") {
		k, v, ok := strings.Cut(line, ":")
		if !ok {
			continue
		}
		n, _ := strconv.ParseInt(strings.TrimSpace(v), 10, 64)
		switch strings.TrimSpace(k) {
		case "syscr":
			p.Syscr = n
		case "read_bytes":
			p.ReadBytes = n
		case "rchar":
			p.Rchar = n
		}
	}
	return p
}

func readRSSHWMKB() int64 {
	raw, err := os.ReadFile("/proc/self/status")
	if err != nil {
		return 0
	}
	for _, line := range strings.Split(string(raw), "\n") {
		if strings.HasPrefix(line, "VmHWM:") {
			fields := strings.Fields(line)
			if len(fields) >= 2 {
				n, _ := strconv.ParseInt(fields[1], 10, 64)
				return n
			}
		}
	}
	return 0
}

// startRSSSampler 周期采样 VmRSS，返回峰值（kB）与幂等停止函数。
func startRSSSampler(interval time.Duration) (*atomic.Int64, func()) {
	var peak atomic.Int64
	stop := make(chan struct{})
	var once sync.Once
	sample := func() {
		raw, err := os.ReadFile("/proc/self/status")
		if err != nil {
			return
		}
		for _, line := range strings.Split(string(raw), "\n") {
			if strings.HasPrefix(line, "VmRSS:") {
				fields := strings.Fields(line)
				if len(fields) >= 2 {
					if n, err := strconv.ParseInt(fields[1], 10, 64); err == nil {
						cur := peak.Load()
						if n > cur {
							peak.Store(n)
						}
					}
				}
				return
			}
		}
	}
	sample()
	go func() {
		t := time.NewTicker(interval)
		defer t.Stop()
		for {
			select {
			case <-stop:
				sample()
				return
			case <-t.C:
				sample()
			}
		}
	}()
	return &peak, func() { once.Do(func() { close(stop) }) }
}

func writeJSON(path string, v any) error {
	if dir := dirOf(path); dir != "" {
		_ = os.MkdirAll(dir, 0o755)
	}
	data, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(path, data, 0o644)
}

func readJSON(path string, v any) error {
	data, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	return json.Unmarshal(data, v)
}

func dirOf(p string) string {
	for i := len(p) - 1; i >= 0; i-- {
		if p[i] == '/' {
			return p[:i]
		}
	}
	return ""
}

func setMemoryLimitMB(mb int64) {
	if mb > 0 {
		debug.SetMemoryLimit(mb << 20)
	}
}

func must(err error) {
	if err != nil {
		fmt.Fprintln(os.Stderr, "kvbench 错误:", err)
		os.Exit(1)
	}
}
