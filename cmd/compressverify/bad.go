package main

import (
	"encoding/binary"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"gokv/internal/compress"
)

// runBad 在独立进程中复现修复前的压缩写路径：每条记录单独走
// gzip level9、新建 writer/buffer、同步压缩。报告里的硬门是
// “故障现象必须被复现”的判定（症状存在即 Pass），不是 SLA 门。
func runBad(args []string) int {
	fs := flag.NewFlagSet("bad", flag.ContinueOnError)
	records := fs.Int("records", 20000, "复现记录条数")
	out := fs.String("out", "reports/compress/bad.json", "JSON 报告路径")
	dir := fs.String("dir", "reports/compress/run", "产物目录")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if err := os.MkdirAll(*dir, 0o755); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 2
	}

	rep := newReport("bad-fault-repro", map[string]any{
		"records":      *records,
		"legacy_codec": "gzip-per-record-level9-fresh-writer",
		"record_bytes": valueSize + 12,
	})

	// 预生成与 accept 同构的记录帧（新管线压缩的正是这些帧的批量块）。
	frames := make([][]byte, *records)
	var frameTotal int64
	for i := 0; i < *records; i++ {
		k := mainKey(uint64(i))
		v := sealedValue(0, uint64(i), kindStructured)
		frames[i] = compress.EncodeRecordFrame(k, v)
		frameTotal += int64(len(frames[i]))
	}

	// ---- 对照组：关闭压缩，仅做长度前缀分帧（题面 12μs 基线的同构路径）----
	rawLat := &durationStats{}
	var rawBuf []byte
	var lb [4]byte
	rawT0 := time.Now()
	for _, f := range frames {
		t0 := time.Now()
		binary.LittleEndian.PutUint32(lb[:], uint32(len(f)))
		rawBuf = append(rawBuf, lb[:]...)
		rawBuf = append(rawBuf, f...)
		rawLat.record(time.Since(t0))
	}
	rawElapsed := time.Since(rawT0)
	rawP := rawLat.calc()
	rawArtifact := filepath.Join(*dir, "bad-raw-off.dat")
	if err := os.WriteFile(rawArtifact, rawBuf, 0o644); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 2
	}

	// ---- 故障路径：逐条 gzip level9，每条新建 compressor 调用 ----
	legacy := compress.NewLegacyCompressor()
	legLat := &durationStats{}
	var legBuf []byte
	var encTotal, compressWorkNs int64
	decodeOK := 0
	legT0 := time.Now()
	for i, f := range frames {
		t0 := time.Now()
		enc, err := legacy.CompressRecord(f)
		work := time.Since(t0)
		if err != nil {
			rep.addf("bad_legacy_error", "故障路径不应出错", "", "count", 1, true, false, err.Error())
			_ = rep.write(*out)
			rep.printChecks()
			return 1
		}
		compressWorkNs += work.Nanoseconds()
		legLat.record(time.Since(t0))
		encTotal += int64(len(enc))

		binary.LittleEndian.PutUint32(lb[:], uint32(len(enc)))
		legBuf = append(legBuf, lb[:]...)
		legBuf = append(legBuf, enc...)

		// 用标准 gzip 解回，确认故障模型自身的产物可读（每条独立流）。
		if i%97 == 0 {
			if _, derr := gzipDecodeAll(enc); derr == nil {
				decodeOK++
			}
		}
	}
	legElapsed := time.Since(legT0)
	legP := legLat.calc()

	legArtifact := filepath.Join(*dir, "bad-legacy-on.dat")
	if err := os.WriteFile(legArtifact, legBuf, 0o644); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 2
	}
	legSize, _ := fileSize(legArtifact)
	rawSize, _ := fileSize(rawArtifact)

	legacyRatio := float64(frameTotal) / float64(encTotal) // 题面“压缩率 N 倍”口径：原始/压缩
	occupancy := float64(compressWorkNs) / float64(legElapsed.Nanoseconds())
	regression := float64(legP.Avg) / float64(rawP.Avg)
	offOverLegacy := float64(rawSize) / float64(legSize)
	cpuCores := cpuTimeSeconds() / legElapsed.Seconds()

	fmt.Printf("bad: records=%d frameTotal=%d encTotal=%d legacyRatio=%.3fx\n",
		*records, frameTotal, encTotal, legacyRatio)
	fmt.Printf("bad: legacy avg=%.2fus p50=%.2fus p99=%.2fus max=%.2fus\n",
		nsToUs(legP.Avg), nsToUs(legP.P50), nsToUs(legP.P99), nsToUs(legP.Max))
	fmt.Printf("bad: raw   avg=%.3fus p99=%.3fus  regression=%.1fx\n",
		nsToUs(rawP.Avg), nsToUs(rawP.P99), regression)
	fmt.Printf("bad: stage occupancy=%.3f  process cpu cores=%.2f  rawOff/legacyOn=%.2fx\n",
		occupancy, cpuCores, offOverLegacy)

	// ---- 故障复现硬门：每一条都在证明题面现象在本机能被同构复现 ----
	rep.addf("bad_legacy_p50_over_budget",
		"修复前单条处理应越过新预算 25μs（题面 58μs）",
		"p50 > 25us 即复现", "us", nsToUs(legP.P50),
		true, legP.P50 > 25*time.Microsecond,
		fmt.Sprintf("avg=%.2fus p99=%.2fus max=%.2fus（题面现象 12→58μs）", nsToUs(legP.Avg), nsToUs(legP.P99), nsToUs(legP.Max)))

	rep.addf("bad_legacy_occupancy_high",
		"修复前压缩处理占用应接近饱和（题面 92%）",
		"occupancy >= 0.70 即复现", "ratio", occupancy,
		true, occupancy >= 0.70,
		fmt.Sprintf("压缩计时/循环墙钟=%.1f%%；进程 CPU=%.2f 核", occupancy*100, cpuCores))

	rep.addf("bad_legacy_ratio_poor",
		"修复前逐条压缩率应只有约 1.1 倍",
		"ratio <= 1.35x 即复现", "x", legacyRatio,
		true, legacyRatio <= 1.35,
		fmt.Sprintf("帧字节=%d / gzip 流字节=%d（题面 1.1x）", frameTotal, encTotal))

	rep.addf("bad_latency_regression_vs_raw",
		"开启（旧）压缩相对不压缩应有数量级延迟回归",
		"legacy avg / raw avg >= 3", "x", regression,
		true, regression >= 3,
		fmt.Sprintf("legacy avg=%.2fus vs raw avg=%.3fus", nsToUs(legP.Avg), nsToUs(rawP.Avg)))

	rep.addf("bad_legacy_streams_decodable",
		"故障路径产物自身必须是合法 gzip（对照实现正确）",
		"抽样解码全部成功", "count", float64(decodeOK),
		true, decodeOK == (*records+96)/97,
		fmt.Sprintf("抽样 %d 条 gzip 流全部可解", decodeOK))

	rep.addf("bad_disk_off_vs_legacy_on",
		"同一负载关压缩与旧逐条压缩的磁盘比（诊断，题面“关压缩涨 3 倍”的同构对照之一）",
		"诊断项", "x", offOverLegacy,
		false, true,
		fmt.Sprintf("raw-off=%dB legacy-on=%dB；新块压缩的关/开倍数见 accept.disk_off_over_compressed", rawSize, legSize))

	rep.Extra = map[string]any{
		"legacy_avg_us":   nsToUs(legP.Avg),
		"legacy_p50_us":   nsToUs(legP.P50),
		"legacy_p95_us":   nsToUs(legP.P95),
		"legacy_p99_us":   nsToUs(legP.P99),
		"legacy_max_us":   nsToUs(legP.Max),
		"raw_avg_us":      nsToUs(rawP.Avg),
		"raw_p99_us":      nsToUs(rawP.P99),
		"occupancy":       occupancy,
		"cpu_cores":       cpuCores,
		"legacy_ratio":    legacyRatio,
		"off_over_legacy": offOverLegacy,
		"frame_bytes":     frameTotal,
		"legacy_bytes":    encTotal,
		"raw_loop_ms":     float64(rawElapsed.Milliseconds()),
	}

	rep.printChecks()
	if err := rep.write(*out); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 2
	}
	fmt.Printf("bad 报告已写入 %s (pass=%v)\n", *out, rep.Pass)
	if !rep.Pass {
		return 1
	}
	return 0
}

func fileSize(p string) (int64, error) {
	st, err := os.Stat(p)
	if err != nil {
		return 0, err
	}
	return st.Size(), nil
}
