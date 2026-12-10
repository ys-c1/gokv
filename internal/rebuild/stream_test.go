package rebuild

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"os/exec"
	"regexp"
	"strconv"
	"testing"
	"time"
)

// envInt 读取整数环境变量，缺省或非法时返回 def。
func envInt(key string, def int) int {
	if v := os.Getenv(key); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			return n
		}
	}
	return def
}

// TestStreamRebuildByteExact 用小分块（刻意取非 8 对齐的 7 字节）在
// 多种长度上验证流式重建与确定性模式块逐字节一致、CRC 一致。
func TestStreamRebuildByteExact(t *testing.T) {
	sizes := []int64{0, 1, 6, 7, 8, 9, 63, 64, 65, 4095, 4096, 4097, 65537}
	chunks := []int{1, 7, 4096, DefaultChunkSize}
	const seed = uint64(20261211)
	for _, size := range sizes {
		for _, chunk := range chunks {
			size, chunk := size, chunk
			t.Run(fmt.Sprintf("size=%d/chunk=%d", size, chunk), func(t *testing.T) {
				const n, miss = 4, 1
				src := NewPatternStripe(n, size, seed)
				var buf bytes.Buffer
				sum, written, err := StreamRebuild(context.Background(), src, miss, n, size, &buf, chunk)
				if err != nil {
					t.Fatalf("StreamRebuild: %v", err)
				}
				if written != size {
					t.Fatalf("写入字节数=%d want=%d", written, size)
				}
				want := PatternBytes(miss, int(size), seed)
				if !bytes.Equal(buf.Bytes(), want) {
					t.Fatalf("流式重建内容不一致 size=%d chunk=%d got=%d want=%d",
						size, chunk, len(buf.Bytes()), len(want))
				}
				if sum != crc32.ChecksumIEEE(want) {
					t.Fatalf("流式 CRC=%08x 期望 %08x", sum, crc32.ChecksumIEEE(want))
				}
			})
		}
	}
}

// TestStreamRebuildCancel 在分块边界响应取消。
func TestStreamRebuildCancel(t *testing.T) {
	src := NewPatternStripe(4, 1<<20, 1)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, _, err := StreamRebuild(ctx, src, 0, 4, 1<<20, io.Discard, DefaultChunkSize); err == nil {
		t.Fatal("已取消的上下文应返回错误")
	}
}

// gateResult 是子进程门禁输出的 JSON 指标。
type gateResult struct {
	ElapsedMS      int64 `json:"elapsed_ms"`
	PeakRSSBytes   int64 `json:"peak_rss_bytes"`
	SizeMB         int   `json:"size_mb_per_block"`
	TotalBytes     int64 `json:"total_processed_bytes"`
	CRCOK          bool  `json:"crc_ok"`
	TimeGatePass   bool  `json:"time_gate_pass"`
	MemoryGatePass bool  `json:"memory_gate_pass"`
	Race           bool  `json:"race_build"`
	Pass           bool  `json:"pass"`
}

var gateMarker = regexp.MustCompile(`REBUILD_GATE_RESULT (\{.*\})`)

// TestGateMeasuredSubprocess 在独立测试进程里跑大尺度流式门禁，
// 使 rusage.Maxrss 只反映门禁负载本身（不受同包其他测试分配的高水位
// 污染），严格核对：重建 ≤10s、进程峰值 RSS ≤128MB、CRC 正确。
func TestGateMeasuredSubprocess(t *testing.T) {
	if os.Getenv("REBUILD_GATE_CHILD") == "1" {
		runGateChild(t)
		return
	}
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	sizeMB := envInt("REBUILD_GATE_SIZE_MB", 16)
	cmd := exec.Command(exe, "-test.run=^TestGateMeasuredSubprocess$", "-test.count=1")
	cmd.Env = append(os.Environ(),
		"REBUILD_GATE_CHILD=1",
		fmt.Sprintf("REBUILD_GATE_SIZE_MB=%d", sizeMB),
	)
	out, err := cmd.CombinedOutput()
	text := string(out)
	m := gateMarker.FindStringSubmatch(text)
	if m == nil {
		t.Fatalf("子进程未输出门禁结果：err=%v\n%s", err, text)
	}
	var rep gateResult
	if jerr := json.Unmarshal([]byte(m[1]), &rep); jerr != nil {
		t.Fatalf("解析门禁 JSON 失败：%v\n%s", jerr, m[1])
	}
	t.Logf("大尺度门禁（每块 %dMiB%s）：耗时 %dms，峰值 RSS %.1fMiB，CRC=%v，pass=%v",
		rep.SizeMB, raceSuffix(), rep.ElapsedMS, float64(rep.PeakRSSBytes)/1024/1024, rep.CRCOK, rep.Pass)
	if !rep.CRCOK {
		t.Error("大尺度重建 CRC 与原始模式不一致")
	}
	if !rep.TimeGatePass || rep.ElapsedMS > 10_000 {
		t.Errorf("重建耗时 %dms 超过 10s 门禁", rep.ElapsedMS)
	}
	// 128MB 是产品（普通构建）门禁；-race 插桩自身会把测试进程 RSS
	// 抬高到 128MB 以上，与重建实现无关，此时只记录不判失败。
	if !RaceEnabled && (!rep.MemoryGatePass || rep.PeakRSSBytes > 128<<20) {
		t.Errorf("峰值 RSS %d 超过 128MB 门禁", rep.PeakRSSBytes)
	}
	if RaceEnabled {
		t.Logf("race 构建：插桩开销下峰值 RSS %.1fMiB，跳过 128MB 硬门禁（普通构建由 CLI/本测试非 race 运行强制）",
			float64(rep.PeakRSSBytes)/1024/1024)
	}
	if err != nil && !rep.Pass {
		t.Fatalf("门禁子进程未通过：%v\n%s", err, text)
	}
}

// raceSuffix 让日志标明当前是否为 race 构建。
func raceSuffix() string {
	if RaceEnabled {
		return ", race"
	}
	return ""
}

// runGateChild 是子进程入口：跑一次大尺度流式重建并打印指标 JSON。
func runGateChild(t *testing.T) {
	sizeMB := envInt("REBUILD_GATE_SIZE_MB", 16)
	const n, miss, seed = 4, 1, uint64(20261211)
	size := int64(sizeMB) << 20
	src := NewPatternStripe(n, size, seed)

	start := time.Now()
	sum, written, err := StreamRebuild(context.Background(), src, miss, n, size, io.Discard, DefaultChunkSize)
	elapsed := time.Since(start)
	if err != nil {
		t.Fatalf("子进程重建失败：%v", err)
	}
	wantCRC := PatternChecksum(miss, size, seed)
	rss := PeakRSSBytes()
	// race 构建的 RSS 高水位含插桩开销，不作为产品内存门禁依据。
	memPass := rss > 0 && (RaceEnabled || rss <= 128<<20)
	rep := gateResult{
		ElapsedMS:      elapsed.Milliseconds(),
		PeakRSSBytes:   rss,
		SizeMB:         sizeMB,
		TotalBytes:     int64(n) * size, // 约等于读取的字节量（冗余 + 幸存块）
		CRCOK:          sum == wantCRC && written == size,
		TimeGatePass:   elapsed <= 10*time.Second,
		MemoryGatePass: memPass,
		Race:           RaceEnabled,
	}
	rep.Pass = rep.CRCOK && rep.TimeGatePass && rep.MemoryGatePass
	b, _ := json.Marshal(rep)
	fmt.Printf("REBUILD_GATE_RESULT %s\n", b)
	if !rep.Pass {
		t.Fatalf("门禁未通过：%+v", rep)
	}
}

func TestPatternSourceDeterministic(t *testing.T) {
	a := PatternBytes(2, 12345, 99)
	b := PatternBytes(2, 12345, 99)
	if !bytes.Equal(a, b) {
		t.Fatal("模式源必须确定性")
	}
	c := PatternBytes(3, 12345, 99)
	if bytes.Equal(a, c) {
		t.Fatal("不同块下标应产生不同内容")
	}
}
