package bloomcheck

import (
	"os"
	"strconv"
	"strings"
	"time"

	"gokv/internal/bloom"
)

// RSSHWMKB 从 /proc/self/status 读进程峰值常驻内存（KiB）。
func RSSHWMKB() uint64 {
	data, err := os.ReadFile("/proc/self/status")
	if err != nil {
		return 0
	}
	for _, line := range strings.Split(string(data), "\n") {
		if strings.HasPrefix(line, "VmHWM:") {
			fields := strings.Fields(line)
			if len(fields) >= 2 {
				v, _ := strconv.ParseUint(fields[1], 10, 64)
				return v
			}
		}
	}
	return 0
}

// RSSKB 读当前常驻内存（KiB）。
func RSSKB() uint64 {
	data, err := os.ReadFile("/proc/self/status")
	if err != nil {
		return 0
	}
	for _, line := range strings.Split(string(data), "\n") {
		if strings.HasPrefix(line, "VmRSS:") {
			fields := strings.Fields(line)
			if len(fields) >= 2 {
				v, _ := strconv.ParseUint(fields[1], 10, 64)
				return v
			}
		}
	}
	return 0
}

// SoakWindow 是一个时间窗口的退化指标。
type SoakWindow struct {
	Window          int     `json:"window"`
	ExistingQueries int     `json:"existing_queries"`
	FalseNegatives  int     `json:"false_negatives"`
	NegativeProbes  int     `json:"negative_probes"`
	FalsePositives  int     `json:"false_positives"`
	FPR             float64 `json:"fpr"`
	P99MS           float64 `json:"p99_ms"`
	MaxMS           float64 `json:"max_ms"`
	FilterBytes     int     `json:"filter_bytes"`
	RSSKB           uint64  `json:"rss_kb"`
}

// SoakResult 是容量上限附近的分窗口长跑结果。
type SoakResult struct {
	Mode           string       `json:"mode"`
	CapacityKeys   int          `json:"capacity_keys"`
	TargetFPR      float64      `json:"target_fpr"`
	FilterBytes    int          `json:"filter_bytes"`
	FilterMiB      float64      `json:"filter_mib"`
	K              int          `json:"k"`
	TheoreticalFPR float64      `json:"theoretical_fpr"`
	Windows        []SoakWindow `json:"windows"`
	CumulativeNeg  int          `json:"cumulative_neg"`
	CumulativeFP   int          `json:"cumulative_fp"`
	CumulativeFPR  float64      `json:"cumulative_fpr"`
	TotalFalseNeg  int          `json:"total_false_negatives"`
	MaxWindowFPR   float64      `json:"max_window_fpr"`
	MaxWindowP99MS float64      `json:"max_window_p99_ms"`
	MemoryStable   bool         `json:"memory_stable"`
	RSSHWMKB       uint64       `json:"rss_hwm_kb"`
	FillSeconds    float64      `json:"fill_seconds"`
	ElapsedSeconds float64      `json:"elapsed_seconds"`
}

// RunSoak 把过滤器填充到设计容量，然后分窗口交替跑已存在键查询与
// 不存在键探测，逐窗口记录 FPR、延迟与内存，验证“容量上限附近
// 长期运行不退化”。
func RunSoak(cfg Config, mode string) SoakResult {
	start := time.Now()
	f, err := bloom.NewForFPR(cfg.SoakKeys, cfg.SoakFPR)
	if err != nil {
		// 配置由 Presets 固定且经过预算校验；真失败说明参数自相矛盾。
		panic(err)
	}
	// 填充到设计容量（键由序号生成，不保留键串，内存只花在过滤器上）。
	fillStart := time.Now()
	for i := 0; i < cfg.SoakKeys; i++ {
		f.Add(soakKey(i))
	}
	fillElapsed := time.Since(fillStart)
	res := SoakResult{
		Mode:           mode,
		CapacityKeys:   cfg.SoakKeys,
		TargetFPR:      cfg.SoakFPR,
		FilterBytes:    f.Bytes(),
		FilterMiB:      float64(f.Bytes()) / 1048576,
		K:              f.K(),
		TheoreticalFPR: f.TheoreticalFPR(),
		RSSHWMKB:       RSSHWMKB(),
	}

	bytes0 := f.Bytes()
	var maxWinFPR, maxWinP99 float64
	for w := 0; w < cfg.SoakWindows; w++ {
		win := SoakWindow{Window: w, FilterBytes: f.Bytes(), RSSKB: RSSKB()}
		var lats []time.Duration
		// 已存在键：全部必须命中，记录漏判与延迟。
		for i := 0; i < cfg.SoakQueryPerWindow; i++ {
			idx := (w*cfg.SoakQueryPerWindow + i) % cfg.SoakKeys
			key := soakKey(idx)
			t0 := time.Now()
			ok := f.MayContain(key)
			lats = append(lats, time.Since(t0))
			if !ok {
				win.FalseNegatives++
			}
		}
		// 不存在键：实测窗口 FPR（用与插入前缀不同的 miss 前缀，
		// 且序号空间按窗口错开，避免任何重叠）。
		for i := 0; i < cfg.SoakNegPerWindow; i++ {
			key := soakMissKey(w, i)
			if f.MayContain(key) {
				win.FalsePositives++
			}
		}
		win.NegativeProbes = cfg.SoakNegPerWindow
		win.ExistingQueries = cfg.SoakQueryPerWindow
		if win.NegativeProbes > 0 {
			win.FPR = float64(win.FalsePositives) / float64(win.NegativeProbes)
		}
		st := StatsFromDurations(lats)
		win.P99MS = st.P99MS
		win.MaxMS = st.MaxMS
		res.Windows = append(res.Windows, win)

		res.CumulativeNeg += win.NegativeProbes
		res.CumulativeFP += win.FalsePositives
		res.TotalFalseNeg += win.FalseNegatives
		if win.FPR > maxWinFPR {
			maxWinFPR = win.FPR
		}
		if win.P99MS > maxWinP99 {
			maxWinP99 = win.P99MS
		}
		if w+1 < cfg.SoakWindows && cfg.SoakWindowPauseMS > 0 {
			time.Sleep(time.Duration(cfg.SoakWindowPauseMS) * time.Millisecond)
		}
	}
	if res.CumulativeNeg > 0 {
		res.CumulativeFPR = float64(res.CumulativeFP) / float64(res.CumulativeNeg)
	}
	res.MaxWindowFPR = maxWinFPR
	res.MaxWindowP99MS = maxWinP99
	res.MemoryStable = f.Bytes() == bytes0
	res.RSSHWMKB = RSSHWMKB()
	res.FillSeconds = fillElapsed.Seconds()
	res.ElapsedSeconds = time.Since(start).Seconds()
	return res
}

func soakKey(i int) string { return "soak:" + itoa(i) }
func soakMissKey(w, i int) string {
	// 窗口号参与编号，保证不同窗口的探测键互不重复且不属于插入集合。
	return "soakmiss:w" + itoa(w) + "-" + itoa(i)
}

// itoa 避免在热路径里引入 fmt 的反射开销（这里量级不大，保持简单）。
func itoa(i int) string {
	if i == 0 {
		return "0"
	}
	neg := i < 0
	if neg {
		i = -i
	}
	var buf [24]byte
	pos := len(buf)
	for i > 0 {
		pos--
		buf[pos] = byte('0' + i%10)
		i /= 10
	}
	if neg {
		pos--
		buf[pos] = '-'
	}
	return string(buf[pos:])
}
