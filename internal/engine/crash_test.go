package engine

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"syscall"
	"testing"
	"time"

	"gokv/internal/model"
)

const (
	crashWorkerEnv  = "GOKV_CRASH_WORKER"
	crashDirEnv     = "GOKV_CRASH_DIR"
	crashMarkerEnv  = "GOKV_CRASH_MARKER"
	crashKeys       = 4000
	crashValueBytes = 256
)

func crashKey(i int) string { return fmt.Sprintf("crash-key-%06d", i) }

func crashValue(i int) []byte {
	v := make([]byte, crashValueBytes)
	for j := range v {
		v[j] = byte((i*131 + j*17 + i*j) & 0xff)
	}
	return v
}

// TestCrashRecovery 以“父测试 + 重新执行测试二进制作为 worker”的方式，
// 在后台整理进行到首个数据块写出时对 worker 发 SIGKILL，然后重开校验：
// 已确认写入不丢、键不重、所有 SST/WAL 校验一致，并可再次整理与重开。
func TestCrashRecovery(t *testing.T) {
	if os.Getenv(crashWorkerEnv) == "1" {
		runCrashWorker(t)
		return
	}
	if runtime.GOOS != "linux" {
		t.Skip("SIGKILL 子进程场景仅在 Linux 运行")
	}

	dir := t.TempDir()
	marker := filepath.Join(dir, "compacting.marker")
	bin, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(bin, "-test.run=^TestCrashRecovery$", "-test.timeout=90s")
	cmd.Env = append(os.Environ(),
		crashWorkerEnv+"=1",
		crashDirEnv+"="+dir,
		crashMarkerEnv+"="+marker,
	)
	var out []byte
	cmd.Stdout = &byteBuffer{&out}
	cmd.Stderr = &byteBuffer{&out}
	if err := cmd.Start(); err != nil {
		t.Fatalf("启动 worker: %v", err)
	}

	// 等待 worker 进入整理块钩子（标记文件），最多 20s。
	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		if _, err := os.Stat(marker); err == nil {
			break
		}
		select {
		case <-time.After(10 * time.Millisecond):
		}
	}
	if _, err := os.Stat(marker); err != nil {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		t.Fatalf("worker 未在超时内进入整理阶段；输出:\n%s", string(out))
	}
	// 让钩子确实阻塞在块边界之后，再强杀。
	time.Sleep(100 * time.Millisecond)
	if err := cmd.Process.Signal(syscall.SIGKILL); err != nil {
		t.Fatalf("SIGKILL: %v", err)
	}
	waitErr := cmd.Wait()
	if waitErr == nil {
		t.Fatal("worker 应被 SIGKILL 终止")
	}
	t.Logf("worker 被强杀，等待退出: %v", waitErr)

	// 重启恢复。
	db, err := Open(dir, Options{MemtableBytes: 16 << 20})
	if err != nil {
		t.Fatalf("强杀后 Open 失败: %v\nworker 输出:\n%s", err, string(out))
	}
	fs, err := db.Fsck()
	if err != nil {
		_ = db.Close()
		t.Fatalf("恢复后 fsck 不一致: %v", err)
	}
	t.Logf("恢复 fsck: %+v", fs)

	// 逐键核对所有已写入数据。
	for i := 0; i < crashKeys; i++ {
		got, err := db.Get(crashKey(i))
		if err != nil {
			_ = db.Close()
			t.Fatalf("恢复后读 %s 失败: %v\nworker 输出:\n%s", crashKey(i), err, string(out))
		}
		want := crashValue(i)
		if len(got) != len(want) {
			_ = db.Close()
			t.Fatalf("%s 值长度 %d != %d", crashKey(i), len(got), len(want))
		}
		for j := range want {
			if got[j] != want[j] {
				_ = db.Close()
				t.Fatalf("%s 值内容不一致 at %d", crashKey(i), j)
			}
		}
	}

	// 全量 Dump：键数恰好 N，无重复、无意外墓碑。
	dump, err := db.Dump()
	if err != nil {
		_ = db.Close()
		t.Fatal(err)
	}
	seen := map[string]int{}
	live := 0
	for _, r := range dump {
		seen[r.Key]++
		if !r.Deleted {
			live++
		}
	}
	if live != crashKeys {
		_ = db.Close()
		t.Fatalf("恢复后存活键数 %d != %d（dump=%d）", live, crashKeys, len(dump))
	}
	for k, n := range seen {
		if n != 1 {
			_ = db.Close()
			t.Fatalf("键 %s 出现 %d 次（重复）", k, n)
		}
	}

	// 恢复后的整理应成功并再次校验。
	rep, err := db.CompactOnce(context.Background())
	if err != nil {
		_ = db.Close()
		t.Fatalf("恢复后 CompactOnce: %v", err)
	}
	t.Logf("恢复后整理: noop=%v promoted=%v out=%d bytes=%d dur=%s",
		rep.Noop, rep.Promoted, rep.RecordsOut, rep.OutputBytes, rep.Duration)
	if _, err := db.Fsck(); err != nil {
		_ = db.Close()
		t.Fatalf("整理后 fsck: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	// 第三次打开：持久化状态依然一致。
	db2, err := Open(dir, Options{MemtableBytes: 16 << 20})
	if err != nil {
		t.Fatalf("再次 Open: %v", err)
	}
	defer db2.Close()
	if _, err := db2.Fsck(); err != nil {
		t.Fatalf("再次打开 fsck: %v", err)
	}
	for i := 0; i < crashKeys; i += 97 {
		got, err := db2.Get(crashKey(i))
		if err != nil {
			t.Fatalf("再次打开读 %s: %v", crashKey(i), err)
		}
		want := crashValue(i)
		if len(got) != len(want) {
			t.Fatalf("%s 长度不对", crashKey(i))
		}
	}
	t.Logf("CRASH_RECOVERY_OK keys=%d fsckFiles=%d", crashKeys, fs.FilesChecked)
}

// runCrashWorker 是被重新执行的子进程：造数 → 4 次 flush → 启动整理，
// 在首个块钩子处建立标记并永久阻塞，等待父进程 SIGKILL。
func runCrashWorker(t *testing.T) {
	dir := os.Getenv(crashDirEnv)
	marker := os.Getenv(crashMarkerEnv)
	db, err := Open(dir, Options{
		MemtableBytes:          16 << 20,
		BlockTarget:            4 << 10, // 小块，尽快进入钩子
		CompactRateBytesPerSec: 0,       // 不限速，快速到达整理写路径
		OnChunk: func(stage string) {
			// 只在整理（compact）写块时进入故障点；flush 块直接放行，
			// 保证 worker 先完成 4 次 flush、真正进入后台归并后再被强杀。
			if stage != "compact" {
				return
			}
			_ = os.WriteFile(marker, []byte(fmt.Sprintf("pid=%d stage=%s\n", os.Getpid(), stage)), 0o644)
			select {}
		},
	})
	if err != nil {
		fmt.Fprintln(os.Stderr, "worker open:", err)
		os.Exit(2)
	}
	const batches = 4
	per := crashKeys / batches
	for b := 0; b < batches; b++ {
		es := make([]model.Entry, 0, per)
		for i := b * per; i < (b+1)*per; i++ {
			es = append(es, model.Entry{Key: crashKey(i), Value: crashValue(i)})
		}
		if err := db.LoadBatch(es); err != nil {
			fmt.Fprintln(os.Stderr, "worker load:", err)
			os.Exit(2)
		}
		if err := db.Flush(); err != nil {
			fmt.Fprintln(os.Stderr, "worker flush:", err)
			os.Exit(2)
		}
	}
	if _, err := db.CompactOnce(context.Background()); err != nil {
		fmt.Fprintln(os.Stderr, "worker compact:", err)
		os.Exit(2)
	}
}

// byteBuffer 把输出收集到切片。
type byteBuffer struct{ p *[]byte }

func (b *byteBuffer) Write(p []byte) (int, error) {
	*b.p = append(*b.p, p...)
	return len(p), nil
}
