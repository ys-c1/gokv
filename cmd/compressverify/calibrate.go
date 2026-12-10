package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"time"

	"gokv/internal/compress"
)

// runCalibrate 在代表性的 4KB 结构化块上实测三种 codec 的压缩耗时与产物大小，
// 把结果组织成 compress.Sample，并用包内既有的 compress.Pick 在
// “单条 25μs”预算内选择压缩率最低的方案。这是 compress 包最初的
// “权衡压缩率与 CPU 开销”选择器在真实测量上的用法。
func runCalibrate(args []string) int {
	fs := flag.NewFlagSet("calibrate", flag.ContinueOnError)
	iters := fs.Int("iters", 2000, "每个 codec 的计时迭代次数")
	out := fs.String("out", "reports/compress/calibrate.json", "JSON 输出路径")
	if err := fs.Parse(args); err != nil {
		return 2
	}

	// 构造一个真实管线块：约 4KB 的记录帧。
	var raw []byte
	for i := 0; i < 24; i++ {
		raw = compress.AppendRecordFrame(raw, mainKey(uint64(i)), sealedValue(0, uint64(i), kindStructured))
	}
	recs, err := compress.CountRecords(raw)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 2
	}

	codecs := []struct {
		id   compress.CodecID
		name string
	}{
		{compress.CodecNone, "none"},
		{compress.CodecLZ4, "lz4"},
		{compress.CodecFlate, "flate-speed"},
	}

	type result struct {
		Name          string  `json:"name"`
		CodecID       byte    `json:"codec_id"`
		RawBytes      int     `json:"raw_bytes"`
		EncodedBytes  int     `json:"encoded_bytes"`
		RatioX        float64 `json:"ratio_x"`
		BlockNsOp     int64   `json:"block_ns_per_op"`
		RecordNsEquiv int64   `json:"record_ns_equiv"`
	}
	var samples []compress.Sample
	var results []result

	for _, cc := range codecs {
		c, err := compress.CodecByID(cc.id)
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			return 2
		}
		// 先跑一轮预热（池/缓存），再计时。
		enc, err := c.Encode(raw)
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			return 2
		}
		for i := 0; i < 200; i++ {
			_, _ = c.Encode(raw)
		}
		t0 := time.Now()
		for i := 0; i < *iters; i++ {
			enc, err = c.Encode(raw)
			if err != nil {
				fmt.Fprintln(os.Stderr, err)
				return 2
			}
		}
		nsOp := time.Since(t0).Nanoseconds() / int64(*iters)
		recNs := nsOp / int64(recs)
		samples = append(samples, compress.Sample{
			Raw:         int64(len(raw)),
			After:       int64(len(enc)),
			Nanoseconds: recNs, // 预算按单条记录口径给 25000ns
		})
		results = append(results, result{
			Name:          cc.name,
			CodecID:       byte(cc.id),
			RawBytes:      len(raw),
			EncodedBytes:  len(enc),
			RatioX:        float64(len(raw)) / float64(len(enc)),
			BlockNsOp:     nsOp,
			RecordNsEquiv: recNs,
		})
		fmt.Printf("calibrate %-11s raw=%5d enc=%5d ratio=%.2fx block=%6dns recordEquiv=%5dns\n",
			cc.name, len(raw), len(enc), float64(len(raw))/float64(len(enc)), nsOp, recNs)
	}

	const budgetPerRecordNs = 25_000
	idx, ok := compress.Pick(samples, budgetPerRecordNs)
	pickName := ""
	if ok {
		pickName = results[idx].Name
	}
	fmt.Printf("calibrate: Pick(budget=%dns/record) -> idx=%d ok=%v codec=%s\n",
		budgetPerRecordNs, idx, ok, pickName)

	doc := map[string]any{
		"uid":               taskUID,
		"raw_block_bytes":   len(raw),
		"records_per_block": recs,
		"budget_ns_record":  budgetPerRecordNs,
		"samples":           samples,
		"results":           results,
		"pick_index":        idx,
		"pick_ok":           ok,
		"pick_codec":        pickName,
		"note":              "管线默认 PolicyAuto：LZ4 快速探测，收益不足 5% 的高熵块直通 None；Pick 用于离线 codec 校准。",
	}
	b, _ := json.MarshalIndent(doc, "", "  ")
	if err := os.MkdirAll(dirOf(*out), 0o755); err == nil {
		_ = os.WriteFile(*out, b, 0o644)
		fmt.Printf("calibrate 报告已写入 %s\n", *out)
	}
	if !ok {
		return 1
	}
	return 0
}
