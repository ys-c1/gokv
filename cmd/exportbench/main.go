// Command exportbench 只测引擎导出的耗时与内存，不含外部核验数据。
package main

import (
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"time"

	"gokv/internal/engine"
)

func main() {
	keys := flag.Int("keys", 1000000, "键数")
	valLen := flag.Int("val-bytes", 128, "值字节")
	memMB := flag.Int("mem-mb", 16, "内存表阈值")
	dir := flag.String("dir", "/tmp/exportbench", "数据目录")
	limitMB := flag.Int("memlimit", 512, "Go 软内存上限 MB")
	noHist := flag.Bool("no-history", false, "只保留最新版本")
	flag.Parse()
	runtime.GOMAXPROCS(8)
	debug.SetMemoryLimit(int64(*limitMB) << 20)

	os.RemoveAll(*dir)
	db, err := engine.Open(engine.Options{Dir: *dir, MemBytes: *memMB << 20, NoHistory: *noHist})
	if err != nil {
		panic(err)
	}
	defer db.Close()
	t := time.Now()
	buf := make([]byte, *valLen)
	for i := 0; i < *keys; i++ {
		buf[0] = byte(i)
		if err := db.Put(fmt.Sprintf("k%09d", i), buf); err != nil {
			panic(err)
		}
	}
	fmt.Printf("写入 %d 键 %.2fs\n", *keys, time.Since(t).Seconds())
	time.Sleep(time.Second)

	var peak uint64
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
			if ms.HeapAlloc > peak {
				peak = ms.HeapAlloc
			}
		}
	}()
	st := time.Now()
	res, err := db.Export(filepath.Join(*dir, "out.sst"), engine.ExportOpts{})
	close(done)
	if err != nil {
		panic(err)
	}
	el := time.Since(st)
	fmt.Printf("导出 %d 条 %.1fMiB 位点 %d 耗时 %.2fs 峰值堆 %.0fMB\n", res.Records, float64(res.Bytes)/(1<<20), res.LSN, el.Seconds(), float64(peak)/(1<<20))
	fmt.Printf("RSS VmHWM %.0fMB\n", vmHWM())
}

func vmHWM() float64 {
	b, _ := os.ReadFile("/proc/self/status")
	for _, line := range []string{} {
		_ = line
	}
	s := string(b)
	for i := 0; i+6 < len(s); i++ {
		if s[i:i+6] == "VmHWM:" {
			var kb float64
			fmt.Sscanf(s[i+6:], "%f", &kb)
			return kb / 1024
		}
	}
	return 0
}
