package wal

import (
	"os"
	"path/filepath"
	"testing"

	"gokv/internal/model"
)

func TestAppendReplay(t *testing.T) {
	p := filepath.Join(t.TempDir(), "a.wal")
	w, err := Create(p)
	if err != nil {
		t.Fatal(err)
	}
	_ = w.Append([]byte("x"))
	_ = w.Append([]byte("y"))
	_ = w.Sync()
	n, err := w.Replay(func(b []byte) error { return nil })
	if err != nil || n != 2 {
		t.Fatalf("重放条数不对：%d %v", n, err)
	}
	_ = w.Close()
}

func TestCorruptDetected(t *testing.T) {
	p := filepath.Join(t.TempDir(), "b.wal")
	w, _ := Create(p)
	_ = w.Append([]byte("hello"))
	_ = w.Sync()
	_ = w.Close()
	raw, _ := os.ReadFile(p)
	raw[len(raw)-1] ^= 0xff
	_ = os.WriteFile(p, raw, 0o644)
	w2, _ := Open(p)
	defer w2.Close()
	if _, err := w2.Replay(func(b []byte) error { return nil }); err != model.ErrCorrupt {
		t.Fatalf("应检测到损坏：%v", err)
	}
}
