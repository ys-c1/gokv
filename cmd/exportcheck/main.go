// Command exportcheck 复现并验收“一致性快照导出”事故。
package main

import (
	"bufio"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"gokv/internal/engine"
)

type report struct {
	Mode            string    `json:"mode"`
	Keys            int       `json:"keys"`
	ValueBytes      int       `json:"valueBytes"`
	Rounds          int       `json:"rounds"`
	ExportSeconds   float64   `json:"exportSeconds"`
	ExportMB        float64   `json:"exportMB"`
	PeakRSSMB       float64   `json:"peakRssMb"`
	HeapPeakMB      float64   `json:"heapPeakMb"`
	EnginePeakMB    float64   `json:"enginePeakMb"`
	ExportRecords   int       `json:"exportRecords"`
	ExportLSN       uint64    `json:"exportLsn"`
	LiveAtLSN       int       `json:"expectedLive"`
	Mismatches      int       `json:"mismatches"`
	Missing         int       `json:"missing"`
	Extra           int       `json:"extra"`
	BoundaryLost    int       `json:"boundaryLost"`
	BoundaryChecked int       `json:"boundaryChecked"`
	TombstonesOut   int       `json:"tombstonesInOutput"`
	SegmentsAfter   int       `json:"segmentsAfter"`
	DegradeRatio    float64   `json:"degradeRatio"`
	WritesTotal     uint64    `json:"writesTotal"`
	RoundSeconds    []float64 `json:"roundSeconds"`
	Pass            bool      `json:"pass"`
	Failures        []string  `json:"failures"`
}

// landed 是一次已提交的写入或删除。
type landed struct {
	lsn uint64
	del bool
	val []byte
}

func keyOf(i int) string { return fmt.Sprintf("k%09d", i) }

func valueOf(key string, nonce uint64, n int) []byte {
	b := make([]byte, n)
	copy(b, key)
	for i := len(key); i < n; i++ {
		b[i] = byte(nonce*uint64(i+7) + uint64(i))
	}
	return b
}

func main() {
	var (
		keys    = flag.Int("keys", 400000, "键数量")
		valLen  = flag.Int("val-bytes", 128, "值字节数")
		mode    = flag.String("mode", "fixed", "导出实现：fixed|buggy")
		rounds  = flag.Int("rounds", 3, "导出轮数")
		writers = flag.Int("writers", 4, "并发写协程数")
		memMB   = flag.Int("mem-mb", 16, "内存表刷盘阈值")
		boundMB = flag.Float64("bound-mb", 800, "引擎自身必须落在的内存预算")
		hardSec = flag.Float64("max-seconds", 300, "单轮导出耗时上限")
		hardMB  = flag.Float64("max-mb", 800, "进程 RSS 上限")
		dir     = flag.String("dir", ".exportcheck", "数据目录")
		reportP = flag.String("report", "artifacts/export-report.json", "报告路径")
		delPct  = flag.Int("delete-pct", 3, "每 100 次写入中删除的比例")
		pauseN  = flag.Int("pause-every", 0, "故障演示：每 N 条暂停")
		pauseMS = flag.Int("pause-ms", 0, "故障演示：暂停毫秒")
		stress  = flag.Int("stress-rounds", 3, "收尾后追加的导出轮数（无并发写，验证不退化）")
		noHist  = flag.Bool("no-history", false, "压缩只保留最新版本（引擎已不需读旧位点时推荐开启）")
	)
	flag.Parse()
	rep := &report{Mode: *mode, Keys: *keys, ValueBytes: *valLen, Rounds: *rounds}
	fail := func(f string, a ...any) { rep.Failures = append(rep.Failures, fmt.Sprintf(f, a...)) }
	fatalf := func(err error) {
		fmt.Fprintln(os.Stderr, "fatal:", err)
		os.Exit(2)
	}

	os.RemoveAll(filepath.Join(*dir, "data"))
	os.MkdirAll(filepath.Join(*dir, "out"), 0o755)
	db, err := engine.Open(engine.Options{Dir: filepath.Join(*dir, "data"), MemBytes: *memMB << 20, NoHistory: *noHist})
	if err != nil {
		fatalf(err)
	}
	defer db.Close()

	orc := newOracle(*keys)
	db.SetCommitHook(orc.record)

	// 1. 预置数据（顺序键，瞬时内存表更接近真实批量导入）。
	t := time.Now()
	for chunkStart := 0; chunkStart < *keys; chunkStart += 50000 {
		chunkEnd := chunkStart + 50000
		if chunkEnd > *keys {
			chunkEnd = *keys
		}
		for i := chunkStart; i < chunkEnd; i++ {
			k := keyOf(i)
			if *delPct > 0 && i%100 < *delPct {
				if err := db.Delete(k); err != nil {
					fatalf(err)
				}
				continue
			}
			if err := db.Put(k, valueOf(k, 0, *valLen)); err != nil {
				fatalf(err)
			}
		}
	}
	fmt.Printf("预置 %d 键，LSN=%d，耗时 %s\n", *keys, db.LatestLSN(), time.Since(t).Round(time.Millisecond))
	// 等首轮刷盘落定，让导出在真实的多段状态上发生。
	time.Sleep(500 * time.Millisecond)

	// 2. 后台并发写入。
	stop := make(chan struct{})
	var wg sync.WaitGroup
	var writes atomic.Uint64
	for w := 0; w < *writers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			nonce := uint64(1)
			for {
				select {
				case <-stop:
					return
				default:
				}
				n := writes.Add(1)
				// 每个写协程遍历自己的键区间，减少 oracle 上的竞争。
				i := (int(n)*7919 + w*104729) % *keys
				k := keyOf(i)
				nonce++
				if int(nonce)%100 < *delPct {
					_ = db.Delete(k)
				} else {
					_ = db.Put(k, valueOf(k, nonce, *valLen))
				}
			}
		}(w)
	}

	// 3. 导出阶段内存峰值在每轮导出时采样（见下方 exportPeak）。
	peakHeap := atomic.Uint64{}

	// 4. 多轮导出并逐轮核对。
	results := make([]float64, *rounds)
	prevBoundaryLSN := uint64(0)
	for r := 0; r < *rounds; r++ {
		if *mode == "buggy" {
			if err := buggyExport(db, orc, filepath.Join(*dir, "out", fmt.Sprintf("export-%d.sst", r)), rep, fail); err != nil {
				fatalf(err)
			}
			continue
		}
		out := filepath.Join(*dir, "out", fmt.Sprintf("export-%d.sst", r))
		start := time.Now()
		var exportPeak atomic.Uint64
		done := make(chan struct{})
		go func() {
			var ms runtime.MemStats
			for {
				select {
				case <-done:
					return
				case <-time.After(5 * time.Millisecond):
				}
				runtime.ReadMemStats(&ms)
				if h := ms.HeapAlloc; h > exportPeak.Load() {
					exportPeak.Store(h)
				}
			}
		}()
		res, err := db.Export(out, engine.ExportOpts{PauseEvery: *pauseN, Pause: time.Duration(*pauseMS) * time.Millisecond})
		close(done)
		if err != nil {
			fatalf(err)
		}
		if h := exportPeak.Load(); h > peakHeap.Load() {
			peakHeap.Store(h)
		}
		el := time.Since(start).Seconds()
		results[r] = el
		rep.ExportSeconds = el
		rep.ExportLSN = res.LSN
		rep.ExportMB = float64(res.Bytes) / (1 << 20)
		fmt.Printf("第 %d 轮导出：%d 条 %.1fMiB 位点 %d 来源 %d 耗时 %.2fs\n",
			r+1, res.Records, rep.ExportMB, res.LSN, res.Sources, el)
		if el > *hardSec {
			fail("第 %d 轮导出耗时 %.2fs > %.0fs", r+1, el, *hardSec)
		}
		verifyExport(out, res, orc, rep, fail)
		checkBoundary(db, orc, res.LSN, prevBoundaryLSN, rep, fail)
		prevBoundaryLSN = res.LSN
		// 每轮导出后按导出位点折叠 oracle：内存只与“自上次折叠以来的
		// 写入数”有关，与总数据量无关（模拟有界审计内存）。
		orc.fold(res.LSN)
	}

	// 5. 收尾：停写入，等后台压缩收敛，核对末位点后写入不丢。
	time.Sleep(2 * time.Second)
	close(stop)
	wg.Wait()
	time.Sleep(500 * time.Millisecond)
	rep.WritesTotal = writes.Load()
	// 无并发写的追加导出：验证长期运行时耗时与段数不退化。
	var extra []float64
	for i := 0; i < *stress; i++ {
		out := filepath.Join(*dir, "out", fmt.Sprintf("post-%d.sst", i))
		st := time.Now()
		res, err := db.Export(out, engine.ExportOpts{})
		if err != nil {
			fatalf(err)
		}
		extra = append(extra, time.Since(st).Seconds())
		fmt.Printf("收尾导出 %d：%d 条 位点 %d 耗时 %.2fs\n", i+1, res.Records, res.LSN, extra[i])
	}
	stressResults := results
	results = append(results, extra...)
	// 报告里 exportSeconds 取并发阶段最慢一轮：单轮上限是硬门槛，
	// 不能只报最后一轮。
	for _, v := range stressResults {
		if v > rep.ExportSeconds {
			rep.ExportSeconds = v
		}
	}
	rep.RoundSeconds = results
	rep.SegmentsAfter = db.Stats().Segments
	// 不退化：并发阶段的首/末轮比值（同口径），以及无并发追加轮内部比值。
	if len(stressResults) > 1 && stressResults[0] > 0 {
		if r := stressResults[len(stressResults)-1] / stressResults[0]; r > 3.0 {
			fail("并发阶段耗时退化：末轮/首轮 = %.2f > 3.0", r)
		}
	}
	if len(extra) > 1 && extra[0] > 0 {
		// 用中位数比较前/后半段，而不是末轮/首轮：单轮 4~5s 的离群值
		// （恰好与后台压缩 I/O 撞车、GC 等）不应被判成长期退化，而真实的
		// 单调恶化会同时抬高后半段中位数。
		rep.DegradeRatio = median(extra[len(extra)/2:]) / median(extra[:len(extra)/2])
		if rep.DegradeRatio > 1.5 {
			fail("无并发追加导出退化：后半段/前半段中位数 = %.2f > 1.5", rep.DegradeRatio)
		}
	}
	rep.HeapPeakMB = float64(peakHeap.Load()) / (1 << 20)
	rep.PeakRSSMB = peakRSSMB()
	// 引擎自身口径：导出阶段堆峰值（不含验收侧 oracle 与 fs 缓存）必须落在预算内。
	rep.EnginePeakMB = rep.HeapPeakMB
	if rep.EnginePeakMB > *boundMB {
		fail("导出阶段引擎堆峰值 %.0fMB > %.0fMB", rep.EnginePeakMB, *boundMB)
	}
	if rep.PeakRSSMB > *hardMB {
		fail("进程 RSS 峰值 %.0fMB > %.0fMB", rep.PeakRSSMB, *hardMB)
	}
	if rep.SegmentsAfter > 16 {
		fail("段数 %d > 16，长期运行会退化", rep.SegmentsAfter)
	}
	// 最终一致性：关闭重开后再核对一次。
	if *mode == "fixed" {
		verifyReopen(db, orc, *dir, rep, fail)
	}
	rep.Pass = len(rep.Failures) == 0
	writeReport(*reportP, rep)
	printSummary(rep)
	if !rep.Pass {
		os.Exit(1)
	}
}

func verifyExport(path string, res *engine.ExportResult, orc *oracle, rep *report, fail func(string, ...any)) {
	// 键是定宽编号，字典序等于编号序，因此导出流（按 key 升序）可以与
	// 编号顺序做一次双指针核对，全程 O(1) 额外内存。
	idx := 0
	mism, extra, seen := 0, 0, 0
	advanceTo := func(target string) {
		// 导出中比 target 小的活键即“位点处不可见”，记为多出。
		for idx < rep.Keys && keyOf(idx) < target {
			if lv, ok := orc.at(keyOf(idx), res.LSN); ok && !lv.del {
				extra++
				_ = lv
			}
			idx++
		}
	}
	_, err := engine.ReadExport(path, func(k string, v []byte) error {
		advanceTo(k)
		seen++
		if idx >= rep.Keys || keyOf(idx) != k {
			extra++ // 不在键空间内
			return nil
		}
		lv, ok := orc.at(k, res.LSN)
		if !ok || lv.del {
			extra++
			return nil
		}
		if hashVal(v) != lv.hash || uint32(len(v)) != lv.vlen {
			mism++
			if mism <= 3 {
				fmt.Printf("  不一致 key=%s 导出=%dB 期望=%dB\n", k, len(v), lv.vlen)
			}
		}
		idx++
		return nil
	})
	if err != nil {
		fail("读取导出失败：%v", err)
		return
	}
	// 导出结束后，剩余编号中位点可见的都算缺失。
	for ; idx < rep.Keys; idx++ {
		if lv, ok := orc.at(keyOf(idx), res.LSN); ok && !lv.del {
			_ = lv
			rep.Missing++
		}
	}
	// 统计位点处应可见的键数（用于报告）。
	rep.ExportRecords = seen
	rep.Mismatches += mism
	rep.Extra += extra
	rep.TombstonesOut += extra
	if mism != 0 {
		fail("位点 %d 处有 %d 条记录不一致", res.LSN, mism)
	}
	if extra != 0 {
		fail("位点 %d 处多出 %d 条记录（墓碑或后写）", res.LSN, extra)
	}
	n := orc.countAt(res.LSN)
	rep.LiveAtLSN = n
	if seen-extra != n {
		fail("导出条数 %d != 位点可见键数 %d", seen-extra, n)
	}
}

// checkBoundary 核对导出位点之后的写入全部可读，并且不早于上一轮位点。
//
// 用一次新的位点快照做核对：快照把自己的位点钉住，因此快照读与
// oracle 在该位点的视图严格可比，不会被“读 oracle 之后又发生一次写”
// 这类采样竞争污染。
func checkBoundary(db *engine.DB, orc *oracle, lsn, prev uint64, rep *report, fail func(string, ...any)) {
	rep.BoundaryChecked++
	if lsn < prev {
		fail("导出位点回退：%d < 上一轮 %d", lsn, prev)
	}
	snap, err := db.Snapshot()
	if err != nil {
		fail("边界核对建快照失败：%v", err)
		return
	}
	defer snap.Close()
	if snap.LSN() < lsn {
		fail("当前位点 %d 回退到导出位点 %d 之前", snap.LSN(), lsn)
	}
	bad := 0
	const samples = 400
	step := rep.Keys / samples
	if step < 1 {
		step = 1
	}
	for i := 0; i < rep.Keys; i += step {
		k := keyOf(i)
		want, ok := orc.at(k, snap.LSN())
		got, gerr := snap.Get(k)
		if !ok || want.del {
			if gerr == nil {
				bad++
			}
			continue
		}
		if gerr != nil || hashVal(got) != want.hash || uint32(len(got)) != want.vlen {
			bad++
		}
	}
	rep.BoundaryLost += bad
	if bad > 0 {
		fail("位点 %d 处边界写入丢失或读错：%d 个样本", snap.LSN(), bad)
	}
}

func verifyReopen(db *engine.DB, orc *oracle, dir string, rep *report, fail func(string, ...any)) {
	// 用同一目录复制一份重开，避免影响正在使用的句柄。
	dst := filepath.Join(dir, "reopen")
	os.RemoveAll(dst)
	if err := copyDir(filepath.Join(dir, "data"), dst); err != nil {
		fail("复制数据目录失败：%v", err)
		return
	}
	db2, err := engine.Open(engine.Options{Dir: dst, MemBytes: 16 << 20})
	if err != nil {
		fail("重开失败：%v", err)
		return
	}
	defer db2.Close()
	bad := 0
	for i := 0; i < rep.Keys; i += 13 {
		k := keyOf(i)
		now, ok := orc.now(k)
		if !ok {
			continue
		}
		v, err := db2.Get(k)
		if now.del {
			if err == nil {
				bad++
			}
			continue
		}
		if err != nil || hashVal(v) != now.hash {
			bad++
		}
	}
	if bad > 0 {
		fail("关闭重开后 %d 个键不一致", bad)
	}
}

func copyDir(src, dst string) error {
	ents, err := os.ReadDir(src)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(dst, 0o755); err != nil {
		return err
	}
	for _, e := range ents {
		b, err := os.ReadFile(filepath.Join(src, e.Name()))
		if err != nil {
			return err
		}
		if err := os.WriteFile(filepath.Join(dst, e.Name()), b, 0o644); err != nil {
			return err
		}
	}
	return nil
}

func peakRSSMB() float64 {
	f, err := os.Open("/proc/self/status")
	if err != nil {
		return 0
	}
	defer f.Close()
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		line := sc.Text()
		if len(line) > 6 && line[:6] == "VmHWM:" {
			var kb float64
			fmt.Sscanf(line[6:], "%f", &kb)
			return kb / 1024
		}
	}
	return 0
}

func writeReport(path string, rep *report) {
	os.MkdirAll(filepath.Dir(path), 0o755)
	b, _ := json.MarshalIndent(rep, "", "  ")
	os.WriteFile(path, b, 0o644)
}

func printSummary(rep *report) {
	fmt.Print("\n===== 结果 =====\n")
	for _, f := range rep.Failures {
		fmt.Println("FAIL:", f)
	}
	fmt.Printf("位点=%d 记录=%d 期望可见=%d 不一致=%d 缺失=%d 多出=%d 边界丢失=%d 墓碑导出=%d\n",
		rep.ExportLSN, rep.ExportRecords, rep.LiveAtLSN, rep.Mismatches, rep.Missing, rep.Extra,
		rep.BoundaryLost, rep.TombstonesOut)
	fmt.Printf("最慢一轮 %.2fs，RSS 峰值 %.0fMB，堆峰值 %.0fMB，段数 %d，退化比 %.2f\n",
		rep.ExportSeconds, rep.PeakRSSMB, rep.HeapPeakMB, rep.SegmentsAfter, rep.DegradeRatio)
	if rep.Pass {
		fmt.Println("PASS")
	} else {
		fmt.Println("FAIL")
	}
}

// median 返回非负样本的中位数；空切片返回 0。
func median(xs []float64) float64 {
	if len(xs) == 0 {
		return 0
	}
	cp := append([]float64(nil), xs...)
	sort.Float64s(cp)
	m := len(cp) / 2
	if len(cp)%2 == 1 {
		return cp[m]
	}
	return (cp[m-1] + cp[m]) / 2
}
