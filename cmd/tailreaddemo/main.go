// Command tailreaddemo 复现“数据文件尾部被截断 4KB”事故并演示
// internal/tailread 的契约与 SLO：
//
//	go run ./cmd/tailreaddemo
//
// 它会：构造与事故同构的帧文件（尾部恰好 4 个 1KiB 帧 = 4096B），
// 截断最后 4KiB，对 3 个落在被截区间的查询分别走严格读路径与副本恢复路径，
// 最后实测损坏快失败/健康 4K 读取的 p99 与进程 RSS。
package main

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"time"

	"gokv/internal/tailread"
)

const (
	tailBytes     = 4096
	tailFrames    = 4
	frameSize     = tailBytes / tailFrames
	payloadLen    = frameSize - tailread.HeaderSize
	headCount     = 64
	headPayloadLn = 64
)

func tailPayload(i int) []byte {
	p := make([]byte, payloadLen)
	for j := range p {
		p[j] = byte((i*31 + j*7) & 0xff)
	}
	copy(p, fmt.Sprintf("TAIL-FRAME-%d", i))
	return p
}

func headPayload(i int) []byte {
	p := make([]byte, headPayloadLn)
	marker := fmt.Sprintf("head-record-%04d", i)
	copy(p, marker)
	for j := len(marker); j < len(p); j++ {
		p[j] = byte(i + j*3)
	}
	return p
}

func buildFile() (raw []byte, tailStart int64, tailQs []tailread.Interval, tailWant [][]byte) {
	var frames []tailread.Interval
	var allTailWant [][]byte
	off := 0
	for i := 0; i < headCount; i++ {
		fr := tailread.EncodeFrame(headPayload(i))
		frames = append(frames, tailread.Interval{Start: int64(off), End: int64(off + len(fr))})
		raw = append(raw, fr...)
		off += len(fr)
	}
	tailStart = int64(len(raw))
	for i := 0; i < tailFrames; i++ {
		p := tailPayload(i)
		fr := tailread.EncodeFrame(p)
		frames = append(frames, tailread.Interval{Start: int64(off), End: int64(off + len(fr))})
		raw = append(raw, fr...)
		off += len(fr)
		allTailWant = append(allTailWant, p)
	}
	selected := []int{headCount, headCount + 1, headCount + 3}
	for _, idx := range selected {
		tailQs = append(tailQs, frames[idx])
	}
	tailWant = [][]byte{allTailWant[0], allTailWant[1], allTailWant[3]}
	return
}

func rssMB() int64 {
	data, err := os.ReadFile("/proc/self/status")
	if err != nil {
		return -1
	}
	for _, line := range strings.Split(string(data), "\n") {
		if strings.HasPrefix(line, "VmRSS:") {
			var kb int64
			_, _ = fmt.Sscanf(strings.Fields(line)[1], "%d", &kb)
			return kb / 1024
		}
	}
	return -1
}

func p99(samples []time.Duration) time.Duration { return tailread.Percentile(samples, 0.99) }

func main() {
	ctx := context.Background()
	dir, err := os.MkdirTemp("", "tailread-demo-")
	if err != nil {
		panic(err)
	}
	defer os.RemoveAll(dir)

	raw, tailStart, qs, wants := buildFile()
	primaryPath := filepath.Join(dir, "data.bin")
	replicaPath := filepath.Join(dir, "data.backup.bin")
	if err := os.WriteFile(primaryPath, raw, 0o644); err != nil {
		panic(err)
	}
	if err := os.WriteFile(replicaPath, raw, 0o644); err != nil {
		panic(err)
	}
	// 事故注入：尾部精确截断 4KiB。
	if err := os.Truncate(primaryPath, tailStart); err != nil {
		panic(err)
	}

	primary, err := tailread.OpenFile(primaryPath)
	if err != nil {
		panic(err)
	}
	replica, err := tailread.OpenFile(replicaPath)
	if err != nil {
		panic(err)
	}
	defer primary.Close()
	defer replica.Close()

	fmt.Println("== 事故复现：尾部截断 4096B，3 个区间查询 ==")
	for i, q := range qs {
		_, err := primary.ReadFrames(ctx, q)
		fmt.Printf("q%d 严格读: 明确报错 -> %v\n", i+1, err)
	}

	fmt.Println("\n== 契约分支一：无冗余，损坏区间只报错不返回错误内容 ==")
	strict := tailread.NewGuard(primary, nil)
	for i, q := range qs {
		recs, src, err := strict.QueryFrames(ctx, q)
		fmt.Printf("q%d guard(strict): src=%s recs=%d err=%v\n", i+1, src, len(recs), err)
	}

	fmt.Println("\n== 契约分支二：有完好备份副本，恢复内容与写入逐字节一致 ==")
	guard := tailread.NewGuard(primary, replica)
	allOK := true
	for i, q := range qs {
		recs, src, err := guard.QueryFrames(ctx, q)
		ok := err == nil && src == tailread.SourceReplica && len(recs) == 1 &&
			string(recs[0].Payload) == string(wants[i])
		allOK = allOK && ok
		fmt.Printf("q%d guard(replica): src=%s 内容一致=%v err=%v\n", i+1, src, ok, err)
	}
	if !allOK {
		fmt.Println("恢复校验失败")
		os.Exit(1)
	}

	// SLO 实测：3000 次损坏快失败 + 3000 次健康 4K 读。
	const n = 3000
	badLat := make([]time.Duration, 0, n)
	for i := 0; i < n; i++ {
		q := qs[i%len(qs)]
		t0 := time.Now()
		_, err := primary.ReadRange(ctx, q)
		badLat = append(badLat, time.Since(t0))
		if !tailread.IsDamage(err) {
			panic(fmt.Sprintf("期望损坏错误，得到 %v", err))
		}
	}
	healthyPath := filepath.Join(dir, "healthy.bin")
	if err := os.WriteFile(healthyPath, raw, 0o644); err != nil {
		panic(err)
	}
	healthy, err := tailread.OpenFile(healthyPath)
	if err != nil {
		panic(err)
	}
	defer healthy.Close()
	fullTail := tailread.Interval{Start: tailStart, End: tailStart + tailBytes}
	okLat := make([]time.Duration, 0, n)
	for i := 0; i < n; i++ {
		t0 := time.Now()
		data, err := healthy.ReadRange(ctx, fullTail)
		okLat = append(okLat, time.Since(t0))
		if err != nil || len(data) != tailBytes {
			panic(fmt.Sprintf("健康读异常 len=%d err=%v", len(data), err))
		}
	}

	var ms runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&ms)
	fmt.Println("\n== SLO 实测（本机） ==")
	fmt.Printf("损坏区间快失败: p50=%s p99=%s （要求 p99 <= 10ms；事故前错误路径 p99=400ms）\n",
		tailread.Percentile(badLat, 0.5), p99(badLat))
	fmt.Printf("健康 4KiB 区间: p50=%s p99=%s （原基线 p99=2ms）\n",
		tailread.Percentile(okLat, 0.5), p99(okLat))
	fmt.Printf("进程 RSS=%dMB（上限 500MB），HeapAlloc=%dKB\n", rssMB(), ms.HeapAlloc>>10)
	fmt.Println("\n结论：损坏区间要么返回经 CRC 校验、与写入一致的内容，要么返回带定位的明确错误。")
}
