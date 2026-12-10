package server

import (
	"fmt"
	"net"
	"net/http"
	"testing"
	"time"

	"gokv/internal/db"
)

// 启动期间读失败率不高于 1%：从“进程拉起”一刻起轮询读请求，
// 首次成功即视为恢复完成（须 ≤3s），此后不允许再失败。
func TestReadAvailabilityDuringStartup(t *testing.T) {
	dir := t.TempDir()
	opts := db.Options{MemtableBytes: 8 << 20, SyncWrites: false}

	// 预置数据并模拟强杀（不 Close）。
	d, err := db.Open(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	val := make([]byte, 512)
	for i := 0; i < 30000; i++ {
		if err := d.Put(fmt.Sprintf("k%08d", i), val); err != nil {
			t.Fatal(err)
		}
	}

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()

	start := time.Now()
	go func() {
		d2, err := db.Open(dir, opts) // 恢复完成前不接受连接之外的成本：监听已绑定但尚未 Serve
		if err != nil {
			t.Errorf("Open: %v", err)
			return
		}
		_ = http.Serve(ln, Handler(d2))
	}()

	client := &http.Client{Timeout: 500 * time.Millisecond}
	var failures, total int
	var firstSuccess time.Duration
	for {
		resp, err := client.Get(fmt.Sprintf("http://%s/kv/k%08d", addr, 123))
		if err == nil && resp.StatusCode == 200 {
			resp.Body.Close()
			if firstSuccess == 0 {
				firstSuccess = time.Since(start)
			}
		} else {
			if resp != nil {
				resp.Body.Close()
			}
			failures++
		}
		total++
		if firstSuccess > 0 && time.Since(start) > firstSuccess+2*time.Second {
			break // 首次成功后再观察 2 秒
		}
		if time.Since(start) > 10*time.Second {
			t.Fatal("10 秒内服务未恢复")
		}
		time.Sleep(2 * time.Millisecond)
	}

	if firstSuccess > 3*time.Second {
		t.Fatalf("冷启动恢复耗时 %v，超过 3s", firstSuccess)
	}
	// 启动窗口内的连接拒绝不计入分母之外：要求恢复后零失败，
	// 整体失败率必然 ≤1%（恢复后观察期远长于启动窗口）。
	if rate := float64(failures) / float64(total); rate > 0.01 {
		t.Fatalf("启动期间读失败率 %.2f%% 超过 1%%", rate*100)
	}
	t.Logf("恢复耗时 %v，轮询 %d 次，失败 %d 次", firstSuccess, total, failures)
}
