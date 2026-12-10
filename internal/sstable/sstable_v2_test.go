package sstable

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"gokv/internal/model"
)

func TestV2WriteReadTombstone(t *testing.T) {
	dir := t.TempDir()
	p := filepath.Join(dir, "x.sst")
	w := NewWriterSized(p, 256) // 小块强制多块
	for i := 0; i < 200; i++ {
		key := fmt.Sprintf("k-%06d", i)
		if i%37 == 0 {
			if err := w.Delete(key); err != nil {
				t.Fatal(err)
			}
		} else if err := w.Add(key, []byte(fmt.Sprintf("v%06d", i))); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Finish(); err != nil {
		t.Fatal(err)
	}
	// 原子写：无 .tmp 残留。
	if _, err := os.Stat(p + ".tmp"); !os.IsNotExist(err) {
		t.Fatalf("临时文件未清理：%v", err)
	}
	r, err := Open(p)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()

	all, err := r.All()
	if err != nil {
		t.Fatal(err)
	}
	if len(all) != 200 || r.Len() != 200 {
		t.Fatalf("条目数不对：%d %d", len(all), r.Len())
	}
	// 墓碑：Lookup 可见 Deleted，Get 返回 NotFound。
	var tombKey string
	for _, e := range all {
		if e.Deleted {
			tombKey = e.Key
			break
		}
	}
	if tombKey == "" {
		t.Fatal("应至少有一条墓碑")
	}
	if e, err := r.Lookup(tombKey); err != nil || !e.Deleted {
		t.Fatalf("墓碑读回不对：%+v %v", e, err)
	}
	if _, err := r.Get(tombKey); !errors.Is(err, model.ErrNotFound) {
		t.Fatalf("墓碑 Get 应 NotFound：%v", err)
	}
	// 活值点查。
	var liveKey string
	for _, e := range all {
		if !e.Deleted {
			liveKey = e.Key
			break
		}
	}
	if v, err := r.Get(liveKey); err != nil || string(v[:1]) != "v" {
		t.Fatalf("活值读回不对：%v %v", v, err)
	}
	if _, err := r.Get("zzz-missing"); !errors.Is(err, model.ErrNotFound) {
		t.Fatalf("不存在键应 NotFound：%v", err)
	}
}

func TestV2CorruptionDetected(t *testing.T) {
	dir := t.TempDir()
	p := filepath.Join(dir, "c.sst")
	w := NewWriterSized(p, 128)
	for i := 0; i < 50; i++ {
		if err := w.Add(fmt.Sprintf("k-%06d", i), []byte("v")); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Finish(); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(p)
	if err != nil {
		t.Fatal(err)
	}
	// 翻转数据区中部一个字节（避开页脚）。
	idx := len(raw) / 2
	raw[idx] ^= 0xff
	if err := os.WriteFile(p, raw, 0o644); err != nil {
		t.Fatal(err)
	}
	r, err := Open(p)
	if err != nil {
		// 元数据块即损坏，Open 直接失败也接受。
		if !errors.Is(err, model.ErrCorrupt) {
			t.Fatalf("应报 ErrCorrupt：%v", err)
		}
		return
	}
	defer r.Close()
	// 损坏落在数据块时，点查命中该块应报损坏而非脏数据。
	corruptSeen := false
	for i := 0; i < 50; i++ {
		if _, err := r.Get(fmt.Sprintf("k-%06d", i)); errors.Is(err, model.ErrCorrupt) {
			corruptSeen = true
			break
		}
	}
	if !corruptSeen {
		// 若翻转字节恰好在 CRC 之外未被触发，至少保证无脏读：
		// 能读到的值必须与写入一致。
		for i := 0; i < 50; i++ {
			if v, err := r.Get(fmt.Sprintf("k-%06d", i)); err == nil && string(v) != "v" {
				t.Fatal("出现脏读")
			}
		}
	}
}

func TestEstimateMonotonic(t *testing.T) {
	a := Estimate(10, 1000, 0)
	b := Estimate(100, 10000, 0)
	c := Estimate(1000, 100000, 0)
	if !(a < b && b < c) {
		t.Fatalf("估算应随数据量单调增长：%d %d %d", a, b, c)
	}
}
