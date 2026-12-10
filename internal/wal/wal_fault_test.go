package wal

import (
	"errors"
	"os"
	"path/filepath"
	"syscall"
	"testing"

	"gokv/internal/model"
)

// quotaFile 模拟容量受限文件：写入超过剩余容量即返回 ENOSPC，
// 成功写入的字节才真正落盘。
type quotaFile struct {
	f       *os.File
	remain  int
	failCnt int
}

func (q *quotaFile) Write(p []byte) (int, error) {
	if len(p) > q.remain {
		q.failCnt++
		return 0, syscall.ENOSPC
	}
	n, err := q.f.Write(p)
	q.remain -= n
	return n, err
}

func TestAppendAtomicAndTruncate(t *testing.T) {
	p := filepath.Join(t.TempDir(), "a.wal")
	f, err := os.OpenFile(p, os.O_RDWR|os.O_CREATE, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	w := openWithFile(f)
	// 容量恰好容纳前两条帧（每条 8+len 字节），第三条触发 ENOSPC。
	q := &quotaFile{f: f, remain: 11 + 11}
	w.writer = q

	payloads := [][]byte{[]byte("aaa"), []byte("bbb"), []byte("cccc")}
	var nospace int
	for _, pl := range payloads {
		err := w.Append(pl)
		if err != nil {
			if !IsNoSpace(err) {
				t.Fatalf("非空间错误：%v", err)
			}
			nospace++
		}
		if err := w.Sync(); err != nil {
			t.Fatal(err)
		}
	}
	if nospace == 0 || q.failCnt == 0 {
		t.Fatalf("应注入过 ENOSPC，nospace=%d failCnt=%d", nospace, q.failCnt)
	}
	_ = w.Close()

	// 严格重放：成功帧必须完整，且失败写入不留任何半截帧。
	w2, err := Open(p)
	if err != nil {
		t.Fatal(err)
	}
	defer w2.Close()
	var got [][]byte
	n, err := w2.Replay(func(b []byte) error {
		got = append(got, append([]byte(nil), b...))
		return nil
	})
	if err != nil {
		t.Fatalf("失败写入污染了日志，重放中断：%v", err)
	}
	if n == 0 || n > len(payloads) {
		t.Fatalf("重放条数异常：%d", n)
	}
	for i, b := range got {
		if string(b) != string(payloads[i]) {
			t.Fatalf("第 %d 条内容损坏：%q != %q", i, b, payloads[i])
		}
	}
}

func TestOpenRepairDropsTornTail(t *testing.T) {
	p := filepath.Join(t.TempDir(), "b.wal")
	w, err := Create(p)
	if err != nil {
		t.Fatal(err)
	}
	for _, s := range []string{"one", "two", "three"} {
		if err := w.Append([]byte(s)); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Sync(); err != nil {
		t.Fatal(err)
	}
	_ = w.Close()

	// 追加半截帧：只写 6 字节（不足 8 字节帧头）。
	f, err := os.OpenFile(p, os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write([]byte{1, 2, 3, 4, 5, 6}); err != nil {
		t.Fatal(err)
	}
	_ = f.Close()

	rw, n, err := OpenRepair(p)
	if err != nil {
		t.Fatalf("修复失败：%v", err)
	}
	if n != 3 {
		t.Fatalf("应保留 3 条完整记录，实为 %d", n)
	}
	// 修复后文件尾部不再有垃圾，严格 Replay 也应通过。
	cn, err := rw.Replay(func([]byte) error { return nil })
	if err != nil || cn != 3 {
		t.Fatalf("修复后严格重放失败：%d %v", cn, err)
	}
	_ = rw.Close()

	// CRC 损坏的尾部帧同样被丢弃。
	raw, _ := os.ReadFile(p)
	raw = append(raw, 8, 0, 0, 0, 0, 0, 0, 0, 'x') // len=8 但只给 1 字节
	_ = os.WriteFile(p, raw, 0o644)
	rw2, n2, err := OpenRepair(p)
	if err != nil || n2 != 3 {
		t.Fatalf("CRC/残缺尾部应被丢弃：n=%d err=%v", n2, err)
	}
	_ = rw2.Close()
}

func TestReset(t *testing.T) {
	p := filepath.Join(t.TempDir(), "c.wal")
	w, err := Create(p)
	if err != nil {
		t.Fatal(err)
	}
	_ = w.Append([]byte("x"))
	_ = w.Sync()
	if w.Size() == 0 {
		t.Fatal("写入后大小不应为 0")
	}
	if err := w.Reset(); err != nil {
		t.Fatal(err)
	}
	if w.Size() != 0 {
		t.Fatalf("Reset 后大小应为 0，实为 %d", w.Size())
	}
	n, err := w.Replay(func([]byte) error { return nil })
	if err != nil || n != 0 {
		t.Fatalf("Reset 后重放应为空：%d %v", n, err)
	}
	_ = w.Close()
}

func TestIsNoSpace(t *testing.T) {
	if !IsNoSpace(syscall.ENOSPC) {
		t.Fatal("ENOSPC 应识别为空间不足")
	}
	if IsNoSpace(model.ErrCorrupt) || IsNoSpace(nil) || errors.Is(model.ErrCorrupt, model.ErrNoSpace) {
		t.Fatal("普通错误不应被误判")
	}
}
