// Command rebuildverify 是“单块损坏 + 冗余重建”的验收门禁运行器。
//
// 它按题述要求依次执行并判定：
//
//  1. 块长度边界（0/1/8 对齐/4096/65536 等）下重建逐字节正确；
//  2. 4 块条带单块损坏的事故回归：旧别名实现复现 3/4 不一致，
//     新 Restore 产出 4/4 与原始一致且 CRC 全对；
//  3. 大尺度流式重建耗时 ≤ 10s（事故基线 90s）；
//  4. 大尺度流式重建进程峰值 RSS ≤ 128MB；
//  5. 高并发混合提交下 Manager 计数精确、每个结果校验通过。
//
// 用法：
//
//	go run ./cmd/rebuildverify -out reports/rebuild/accept.json
//	go run ./cmd/rebuildverify -time-mb 256 -mem-mb 256
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"time"

	"gokv/internal/rebuild"
)

// Gate 是单个验收门禁的结果。
type Gate struct {
	Name      string `json:"name"`
	Pass      bool   `json:"pass"`
	Detail    string `json:"detail"`
	ElapsedMS int64  `json:"elapsed_ms,omitempty"`
}

// Report 是整次验收的 JSON 报告。
type Report struct {
	Title        string `json:"title"`
	GeneratedAt  string `json:"generated_at"`
	GoVersion    string `json:"go_version"`
	Platform     string `json:"platform"`
	AllPass      bool   `json:"all_pass"`
	PeakRSSBytes int64  `json:"peak_rss_bytes"`
	GateCount    int    `json:"gate_count"`
	PassCount    int    `json:"pass_count"`
	Gates        []Gate `json:"gates"`
}

const seed = uint64(20261211)

func main() {
	incidentKB := flag.Int("incident-kb", 256, "事故回归中每块大小（KiB，内存路径）")
	timeMB := flag.Int("time-mb", 64, "耗时门禁流式重建每块大小（MiB）")
	memMB := flag.Int("mem-mb", 128, "内存门禁流式重建每块大小（MiB）")
	workers := flag.Int("workers", 16, "并发计数门禁 worker 数")
	rounds := flag.Int("rounds", 64, "每个 worker 的合法重建轮数（合法总数=workers*rounds）")
	out := flag.String("out", "reports/rebuild/accept.json", "JSON 报告输出路径（空字符串表示不写文件）")
	flag.Parse()

	if *incidentKB <= 0 || *timeMB <= 0 || *memMB <= 0 || *workers <= 0 || *rounds <= 0 {
		fmt.Fprintln(os.Stderr, "所有数值参数必须为正数")
		os.Exit(2)
	}

	rep := &Report{
		Title:        "单块损坏冗余重建验收门禁",
		GeneratedAt:  time.Now().Format(time.RFC3339),
		GoVersion:    runtime.Version(),
		Platform:     runtime.GOOS + "/" + runtime.GOARCH,
		Gates:        make([]Gate, 0, 5),
		PeakRSSBytes: rebuild.PeakRSSBytes(),
	}

	rep.Gates = append(rep.Gates, gateBoundaryLengths())
	rep.Gates = append(rep.Gates, gateIncidentFourBlocks(*incidentKB))
	rep.Gates = append(rep.Gates, gateTimeUnder10s(*timeMB))
	rep.Gates = append(rep.Gates, gateMemoryUnder128MB(*memMB))
	rep.Gates = append(rep.Gates, gateConcurrentCounts(*workers, *rounds))

	for _, g := range rep.Gates {
		mark := "PASS"
		if !g.Pass {
			mark = "FAIL"
		}
		extra := ""
		if g.ElapsedMS > 0 {
			extra = fmt.Sprintf(" (%dms)", g.ElapsedMS)
		}
		fmt.Printf("[%s] %s%s — %s\n", mark, g.Name, extra, g.Detail)
		if g.Pass {
			rep.PassCount++
		}
	}
	rep.GateCount = len(rep.Gates)
	rep.AllPass = rep.PassCount == rep.GateCount
	rep.PeakRSSBytes = rebuild.PeakRSSBytes()

	if *out != "" {
		if err := writeJSON(*out, rep); err != nil {
			fmt.Fprintf(os.Stderr, "写报告失败：%v\n", err)
			os.Exit(1)
		}
		fmt.Printf("报告已写入 %s\n", *out)
	}

	rssMB := float64(rep.PeakRSSBytes) / 1024 / 1024
	fmt.Printf("进程峰值 RSS=%.1fMiB（门禁 128MiB）\n", rssMB)
	if rep.AllPass {
		fmt.Println("结论：全部门禁通过 ✅")
		os.Exit(0)
	}
	fmt.Println("结论：存在未通过门禁 ❌")
	os.Exit(1)
}

// gateBoundaryLengths 验证所有边界长度下的逐字节正确性（快速路径与
// 逐字节参照、流式分块三条路径互相印证）。
func gateBoundaryLengths() Gate {
	start := time.Now()
	sizes := []int{0, 1, 2, 3, 7, 8, 9, 15, 16, 17, 4095, 4096, 4097, 65535, 65536, 65537, 1 << 20}
	const n, miss = 4, 1
	checked := 0
	for _, size := range sizes {
		originals := make([][]byte, n)
		for i := 0; i < n; i++ {
			originals[i] = rebuild.PatternBytes(i, size, seed)
		}
		g, err := rebuild.Encode(originals)
		if err != nil {
			return Gate{Name: "block-length-boundaries", Pass: false, Detail: fmt.Sprintf("Encode(size=%d): %v", size, err), ElapsedMS: time.Since(start).Milliseconds()}
		}
		for m := 0; m < n; m++ {
			got, err := g.Rebuild(m)
			if err != nil {
				return Gate{Name: "block-length-boundaries", Pass: false, Detail: fmt.Sprintf("Rebuild(%d,size=%d): %v", m, size, err)}
			}
			if string(got) != string(originals[m]) {
				return Gate{Name: "block-length-boundaries", Pass: false, Detail: fmt.Sprintf("size=%d 块%d 内容不一致", size, m)}
			}
			slow, err := rebuild.SlowRebuild(g, m)
			if err != nil {
				return Gate{Name: "block-length-boundaries", Pass: false, Detail: fmt.Sprintf("SlowRebuild: %v", err)}
			}
			if string(slow) != string(originals[m]) {
				return Gate{Name: "block-length-boundaries", Pass: false, Detail: fmt.Sprintf("逐字节参照 size=%d 块%d 不一致", size, m)}
			}
			checked++
		}
		// 流式路径用 7 字节小分块再验一次尾部对齐。
		src := rebuild.NewPatternStripe(n, int64(size), seed)
		out := &byteBuffer{}
		if _, _, err := rebuild.StreamRebuild(context.Background(), src, miss, n, int64(size), out, 7); err != nil {
			return Gate{Name: "block-length-boundaries", Pass: false, Detail: fmt.Sprintf("StreamRebuild(size=%d): %v", size, err)}
		}
		if out.Len() != size || string(out.Bytes()) != string(rebuild.PatternBytes(miss, size, seed)) {
			return Gate{Name: "block-length-boundaries", Pass: false, Detail: fmt.Sprintf("流式 size=%d 内容不一致", size)}
		}
	}
	return Gate{
		Name:      "block-length-boundaries",
		Pass:      true,
		Detail:    fmt.Sprintf("%d 个边界长度 x %d 块，快速/逐字节/流式三路径全部逐字节一致（含 0 长度）", len(sizes), n),
		ElapsedMS: time.Since(start).Milliseconds(),
	}
}

// gateIncidentFourBlocks 复现题述事故并验证修复后的 4 块恢复。
func gateIncidentFourBlocks(incidentKB int) Gate {
	start := time.Now()
	const n, bad = 4, 1
	size := incidentKB << 10
	originals := make([][]byte, n)
	for i := 0; i < n; i++ {
		originals[i] = rebuild.PatternBytes(i, size, seed)
	}
	g, err := rebuild.Encode(originals)
	if err != nil {
		return Gate{Name: "incident-four-blocks-recovery", Pass: false, Detail: err.Error()}
	}

	// 事故对照：旧别名实现必须复现“4 块中 3 块不一致”。
	buggy := rebuild.BuggyAliasRebuildAll(g)
	buggyMismatch := 0
	for i := 0; i < n; i++ {
		if string(buggy[i]) != string(originals[i]) {
			buggyMismatch++
		}
	}
	if buggyMismatch != 3 {
		return Gate{Name: "incident-four-blocks-recovery", Pass: false,
			Detail: fmt.Sprintf("事故对照异常：旧实现不一致块数=%d，期望 3", buggyMismatch)}
	}

	// 注入单块损坏（同长度位翻转）。
	for j := range g.Data[bad] {
		g.Data[bad][j] ^= 0xFF
	}
	restored, err := g.Restore(bad)
	if err != nil {
		return Gate{Name: "incident-four-blocks-recovery", Pass: false, Detail: fmt.Sprintf("Restore 校验失败：%v", err)}
	}
	mismatch := 0
	for i := 0; i < n; i++ {
		if string(restored[i]) != string(originals[i]) {
			mismatch++
		}
	}
	if mismatch != 0 {
		return Gate{Name: "incident-four-blocks-recovery", Pass: false, Detail: fmt.Sprintf("恢复后仍有 %d 块与原始不一致", mismatch)}
	}
	return Gate{
		Name:      "incident-four-blocks-recovery",
		Pass:      true,
		Detail:    fmt.Sprintf("事故对照旧实现 3/4 不一致已复现；单块损坏后 Restore 4/4 与原始一致、CRC 全对（每块 %dKiB）", incidentKB),
		ElapsedMS: time.Since(start).Milliseconds(),
	}
}

// gateTimeUnder10s 在大尺度流式条带上测量重建耗时。
func gateTimeUnder10s(timeMB int) Gate {
	size := int64(timeMB) << 20
	const n, miss = 4, 1
	src := rebuild.NewPatternStripe(n, size, seed)
	start := time.Now()
	sum, written, err := rebuild.StreamRebuild(context.Background(), src, miss, n, size, io.Discard, rebuild.DefaultChunkSize)
	elapsed := time.Since(start)
	if err != nil {
		return Gate{Name: "rebuild-time-le-10s", Pass: false, Detail: err.Error(), ElapsedMS: elapsed.Milliseconds()}
	}
	wantCRC := rebuild.PatternChecksum(miss, size, seed)
	crcOK := sum == wantCRC && written == size
	processed := int64(n) * size
	mbps := float64(processed) / elapsed.Seconds() / (1 << 20)
	pass := crcOK && elapsed <= 10*time.Second
	detail := fmt.Sprintf("每块 %dMiB x %d 块（约 %.0fMiB 读写），重建 %s，吞吐 %.0fMiB/s，CRC=%v；门禁 ≤10s（事故基线 90s）",
		timeMB, n, float64(processed)/(1<<20), elapsed, mbps, crcOK)
	return Gate{Name: "rebuild-time-le-10s", Pass: pass, Detail: detail, ElapsedMS: elapsed.Milliseconds()}
}

// gateMemoryUnder128MB 在更大尺度上跑流式重建并核对进程 RSS 高水位。
func gateMemoryUnder128MB(memMB int) Gate {
	size := int64(memMB) << 20
	const n, miss = 4, 1
	src := rebuild.NewPatternStripe(n, size, seed+1)
	if _, _, err := rebuild.StreamRebuild(context.Background(), src, miss, n, size, io.Discard, rebuild.DefaultChunkSize); err != nil {
		return Gate{Name: "rebuild-memory-le-128mb", Pass: false, Detail: err.Error()}
	}
	rss := rebuild.PeakRSSBytes()
	pass := rss > 0 && rss <= 128<<20
	detail := fmt.Sprintf("每块 %dMiB x %d 块流式重建（分块 64KiB，工作缓冲 O(chunk)），进程峰值 RSS=%.1fMiB；门禁 ≤128MiB",
		memMB, n, float64(rss)/(1<<20))
	return Gate{Name: "rebuild-memory-le-128mb", Pass: pass, Detail: detail}
}

// gateConcurrentCounts 混合合法/非法并发提交，核对计数守恒与结果正确。
func gateConcurrentCounts(workers, rounds int) Gate {
	start := time.Now()
	blocks := make([][]byte, 4)
	for i := range blocks {
		blocks[i] = rebuild.PatternBytes(i, 4096, seed+uint64(i))
	}
	g, err := rebuild.Encode(blocks)
	if err != nil {
		return Gate{Name: "concurrent-rebuild-counts", Pass: false, Detail: err.Error()}
	}
	m := rebuild.NewManager()
	valid := workers * rounds
	invalid := workers
	total := valid + invalid
	chs := make([]<-chan rebuild.Result, 0, total)
	for i := 0; i < valid; i++ {
		chs = append(chs, m.Submit(g, i%4))
	}
	for i := 0; i < invalid; i++ {
		chs = append(chs, m.Submit(g, 99))
	}
	m.Wait()
	c := m.Counters()

	validOK, invalidOK := 0, 0
	for i, ch := range chs {
		r := <-ch
		if i < valid {
			if r.Err == nil && rebuild.VerifyBlock(r.Block) && r.Block.Sum == g.Checksum[i%4] {
				validOK++
			}
		} else {
			if r.Err != nil && errors.Is(r.Err, rebuild.ErrBadIndex) {
				invalidOK++
			}
		}
	}
	pass := c.Started == int64(total) && c.Succeeded == int64(valid) &&
		c.Failed == int64(invalid) && c.InFlight == 0 &&
		c.Succeeded+c.Failed == c.Started && validOK == valid && invalidOK == invalid
	detail := fmt.Sprintf("提交 %d（合法 %d/非法 %d），计数 Started=%d Succeeded=%d Failed=%d InFlight=%d；结果校验通过合法 %d/%d、非法报错 %d/%d",
		total, valid, invalid, c.Started, c.Succeeded, c.Failed, c.InFlight, validOK, valid, invalidOK, invalid)
	return Gate{Name: "concurrent-rebuild-counts", Pass: pass, Detail: detail, ElapsedMS: time.Since(start).Milliseconds()}
}

// byteBuffer 是极简可复用字节缓冲（避免为边界门禁引入 strings.Builder 语义差异）。
type byteBuffer struct {
	b []byte
}

func (b *byteBuffer) Write(p []byte) (int, error) {
	b.b = append(b.b, p...)
	return len(p), nil
}

func (b *byteBuffer) Bytes() []byte { return b.b }
func (b *byteBuffer) Len() int      { return len(b.b) }

func writeJSON(path string, rep *Report) error {
	if dir := filepath.Dir(path); dir != "." && dir != "" {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return err
		}
	}
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	defer f.Close()
	enc := json.NewEncoder(f)
	enc.SetIndent("", "  ")
	return enc.Encode(rep)
}
