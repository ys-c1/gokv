package engine

import (
	"fmt"
	"os"
	"os/exec"
	"testing"
	"time"
)

// crashWorkerEnv 标记 re-exec 出来的崩溃 worker。
const crashWorkerEnv = "GOKV_ENGINE_CRASH_WORKER"

// TestCrashRecoverySIGKILL 用测试二进制 re-exec 一个持续写入的 worker，
// 1.5s 后 SIGKILL（模拟进程被强杀/断电式崩溃，WAL 尾部可能有半帧），
// 随后重新打开目录，前 N 个已确认写入的键必须完整可读、引擎可恢复。
func TestCrashRecoverySIGKILL(t *testing.T) {
	if os.Getenv(crashWorkerEnv) == "1" {
		crashWorker()
		return
	}
	if testing.Short() {
		t.Skip("short 模式跳过 SIGKILL 崩溃测试")
	}

	dir := t.TempDir()
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(exe, "-test.run=TestCrashRecoverySIGKILL", "-test.count=1")
	cmd.Env = append(os.Environ(), crashWorkerEnv+"=1", "GOKV_CRASH_DIR="+dir)
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	if err := cmd.Start(); err != nil {
		t.Fatalf("启动崩溃 worker 失败: %v", err)
	}
	// 给 worker 足够时间写入数百条 fsync 记录（共享机器上也远超 50 条）。
	time.Sleep(2 * time.Second)
	if err := cmd.Process.Kill(); err != nil {
		t.Logf("kill worker: %v", err)
	}
	_ = cmd.Wait()

	o := testOptions(dir)
	db, err := Open(dir, o)
	if err != nil {
		t.Fatalf("崩溃后重开失败: %v", err)
	}
	defer db.Close()

	const verify = 50
	for n := 0; n < verify; n++ {
		key := fmt.Sprintf("crash-%06d", n)
		want := []byte(fmt.Sprintf("value-%06d", n))
		got, gerr := db.Get(key)
		if gerr != nil {
			t.Fatalf("崩溃恢复后读 %s: %v（WAL 重放/检查点可能丢失）", key, gerr)
		}
		if string(got) != string(want) {
			t.Fatalf("崩溃恢复后 %s 值错误：got %q want %q", key, got, want)
		}
	}
	// 恢复后引擎仍可正常写入与读取。
	if err := db.Put("after-crash", []byte("ok")); err != nil {
		t.Fatal(err)
	}
	if v, err := db.Get("after-crash"); err != nil || string(v) != "ok" {
		t.Fatalf("崩溃恢复后写入异常：%q %v", v, err)
	}
}

// crashWorker 是被 SIGKILL 的子进程主体：同步 WAL 逐条写顺序键。
func crashWorker() {
	dir := os.Getenv("GOKV_CRASH_DIR")
	if dir == "" {
		fmt.Fprintln(os.Stderr, "crash worker: 缺少 GOKV_CRASH_DIR")
		os.Exit(2)
	}
	o := DefaultOptions(dir)
	o.Background = false
	o.SyncWrites = true
	db, err := Open(dir, o)
	if err != nil {
		fmt.Fprintln(os.Stderr, "worker open:", err)
		os.Exit(2)
	}
	for n := 0; ; n++ {
		key := fmt.Sprintf("crash-%06d", n)
		val := []byte(fmt.Sprintf("value-%06d", n))
		if err := db.Put(key, val); err != nil {
			fmt.Fprintln(os.Stderr, "worker put:", err)
			os.Exit(2)
		}
	}
}
