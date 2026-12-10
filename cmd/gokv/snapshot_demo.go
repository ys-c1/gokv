package main

// snapshot 子命令：在真实并发负载下跑一遍快照隔离验收场景，
// 打印一致性、空间占用与创建耗时指标；任一硬指标不达标则以非零码退出。
//
// 用法：go run ./cmd/gokv snapshot

import (
	"bytes"
	"fmt"
	"os"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"gokv/internal/snapshot"
)

func runSnapshotDemo() {
	const snapN = 12
	const staticKeys = 2000
	const hotKeys = 16

	s := snapshot.NewStore()

	// 静态基线数据（对应题面 8GB 基线的同构缩小负载，比例不变）。
	baseVal := bytes.Repeat([]byte("x"), 256)
	for i := 0; i < staticKeys; i++ {
		if _, err := s.Put(fmt.Sprintf("key-%07d", i), baseVal); err != nil {
			fail("装载基线数据失败：%v", err)
		}
	}

	// 12 个交错快照，分别钉住热键的 12 个世代。
	snaps := make([]*snapshot.View, snapN)
	for g := 0; g < snapN; g++ {
		for h := 0; h < hotKeys; h++ {
			val := make([]byte, 64)
			val[0] = byte(g)
			val[1] = byte('a' + h%26)
			if _, err := s.Put(fmt.Sprintf("hot-%03d", h), val); err != nil {
				fail("写入热键失败：%v", err)
			}
		}
		view, err := s.Snapshot()
		if err != nil {
			fail("创建快照失败：%v", err)
		}
		snaps[g] = view
	}

	// 并发持续写入 + 并发快照读，统计不一致率。
	stop := make(chan struct{})
	var wg sync.WaitGroup
	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			n := 0
			for {
				select {
				case <-stop:
					return
				default:
				}
				n++
				_, _ = s.Put("hot-000", []byte(fmt.Sprintf("writer-%d-%d", w, n)))
			}
		}(w)
	}
	var reads, bad atomic.Int64
	var idx atomic.Int64
	for r := 0; r < 8; r++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				g := int(idx.Add(1)) % snapN
				got, err := snaps[g].Get("hot-000")
				reads.Add(1)
				// hot-000 在第 g 代写入的值首字节为 g、次字节为 'a'。
				wantVal := make([]byte, 64)
				wantVal[0] = byte(g)
				wantVal[1] = 'a'
				if err != nil || !bytes.Equal(got, wantVal) {
					bad.Add(1)
				}
			}
		}()
	}
	time.Sleep(250 * time.Millisecond)
	close(stop)
	wg.Wait()

	// 快照创建耗时：500 次（含 2 个并发写线程），取 p99/max。
	stop2 := make(chan struct{})
	var wg2 sync.WaitGroup
	for w := 0; w < 2; w++ {
		wg2.Add(1)
		go func() {
			defer wg2.Done()
			n := 0
			for {
				select {
				case <-stop2:
					return
				default:
				}
				n++
				_, _ = s.Put(fmt.Sprintf("lat-%03d", n%32), []byte("x"))
			}
		}()
	}
	const latN = 500
	durs := make([]time.Duration, latN)
	for i := 0; i < latN; i++ {
		t0 := time.Now()
		v, err := s.Snapshot()
		durs[i] = time.Since(t0)
		if err != nil {
			fail("延迟测量中创建快照失败：%v", err)
		}
		_ = v.Release()
	}
	close(stop2)
	wg2.Wait()
	sort.Slice(durs, func(i, j int) bool { return durs[i] < durs[j] })
	p99 := durs[latN*99/100]
	maxD := durs[latN-1]

	disk := s.DiskBytes()
	live := s.LiveBytes()
	ratio := float64(disk) / float64(live)

	fmt.Println("==== gokv snapshot 验收演示 ====")
	fmt.Printf("快照数(挂起): %d\n", snapN)
	fmt.Printf("并发读次数: %d，不一致: %d，不一致率: %.4f%%\n",
		reads.Load(), bad.Load(), float64(bad.Load())/float64(reads.Load())*100)
	fmt.Printf("快照创建耗时: p99=%v max=%v（预算 2ms）\n", p99, maxD)
	fmt.Printf("逻辑占用: disk=%d B live=%d B ratio=%.3f（预算口径 ≤1.5）\n", disk, live, ratio)
	fmt.Printf("保留版本数: %d，GC 累计回收版本: %d\n", s.RetainedVersions(), s.ReclaimedVersions())

	for _, v := range snaps {
		_ = v.Release()
	}
	s.GC()
	fmt.Printf("释放全部快照并 GC 后: 存活快照=%d，版本数=%d，disk=%d live=%d\n",
		s.SnapshotCount(), s.RetainedVersions(), s.DiskBytes(), s.LiveBytes())

	ok := bad.Load() == 0 && p99 <= 2*time.Millisecond && ratio <= 1.5 && s.SnapshotCount() == 0
	if ok {
		fmt.Println("RESULT: PASS — 快照一致性、2ms 创建、空间有界、计数配平均满足")
		return
	}
	fmt.Println("RESULT: FAIL — 存在未达标项，见上方指标")
	os.Exit(1)
}

func fail(format string, args ...any) {
	fmt.Fprintf(os.Stderr, format+"\n", args...)
	os.Exit(1)
}
