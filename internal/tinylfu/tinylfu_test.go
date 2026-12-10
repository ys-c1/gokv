package tinylfu

import (
	"container/list"
	"testing"

	"gokv/internal/model"
)

func TestSketchEstimate(t *testing.T) {
	s := NewSketch(64)
	for i := 0; i < 5; i++ {
		s.Add("hot")
	}
	s.Add("cold")
	if s.Estimate("hot") <= s.Estimate("cold") {
		t.Fatalf("热键频率应更高：hot=%d cold=%d", s.Estimate("hot"), s.Estimate("cold"))
	}
	if s.Estimate("never") != 0 {
		t.Fatal("未见过的键估计应为 0")
	}
}

func TestSketchAgingKeepsBounded(t *testing.T) {
	s := NewSketch(16)
	for i := 0; i < 1000; i++ {
		s.Add("k")
	}
	if s.Estimate("k") > 15 {
		t.Fatalf("4bit 计数器不应溢出：%d", s.Estimate("k"))
	}
}

func TestBadConfig(t *testing.T) {
	if _, err := New(Config{MaxBytes: 0}); err != model.ErrBadOption {
		t.Fatalf("零容量应报错，得到 %v", err)
	}
	if _, err := New(Config{MaxBytes: 100, WindowPct: 99}); err != model.ErrBadOption {
		t.Fatalf("非法窗口占比应报错，得到 %v", err)
	}
}

func TestOversizedEntryRejected(t *testing.T) {
	c, _ := New(Config{MaxBytes: 64, Seed: 1})
	err := c.Put("big", make([]byte, 100))
	if err != model.ErrFull {
		t.Fatalf("超容单条应返回 ErrFull，得到 %v", err)
	}
	if c.Len() != 0 || c.Stats().Resident != 0 {
		t.Fatal("拒绝后不应留下任何常驻数据")
	}
}

func TestByteCapNeverExceeded(t *testing.T) {
	c, _ := New(Config{MaxBytes: 400, SketchSize: 128, Seed: 7})
	for i := 0; i < 500; i++ {
		if err := c.Put(keyOf(i), make([]byte, 40)); err != nil {
			t.Fatalf("写入失败：%v", err)
		}
		if st := c.Stats(); st.Resident > st.MaxBytes {
			t.Fatalf("常驻字节 %d 超过上限 %d", st.Resident, st.MaxBytes)
		}
	}
}

func TestValueCopyIsolation(t *testing.T) {
	c, _ := New(Config{MaxBytes: 1 << 20, Seed: 1})
	src := []byte("v-abc")
	if err := c.Put("k", src); err != nil {
		t.Fatal(err)
	}
	src[0] = 'X' // 篡改调用方切片，缓存不应受影响
	got, ok := c.Get("k")
	if !ok || string(got) != "v-abc" {
		t.Fatalf("Put 未拷贝值，得到 %q ok=%v", got, ok)
	}
	got[0] = 'Y' // 篡改 Get 返回值，再次读应仍是原值
	again, _ := c.Get("k")
	if string(again) != "v-abc" {
		t.Fatalf("Get 未返回独立副本，得到 %q", again)
	}
}

func TestEvictedValueStaysConsistent(t *testing.T) {
	c, _ := New(Config{MaxBytes: 300, SketchSize: 64, Seed: 3})
	disk := NewDisk(nil)
	// 写入并落盘 60 个键，缓存只能容纳其中一小部分；重复写入让部分键
	// 频率升高进入主段，从而同时覆盖准入拒绝与容量淘汰两条路径。
	for round := 0; round < 3; round++ {
		for i := 0; i < 60; i++ {
			v := []byte("val-" + itoa(i))
			disk.data[keyOf(i)] = append([]byte(nil), v...)
			if err := c.Put(keyOf(i), v); err != nil {
				t.Fatal(err)
			}
		}
	}
	st := c.Stats()
	if st.Evictions+st.Rejects == 0 {
		t.Fatal("容量远小于数据量，应发生准入拒绝或淘汰")
	}
	if st.Resident > st.MaxBytes {
		t.Fatalf("常驻 %d 超过上限 %d", st.Resident, st.MaxBytes)
	}
	// 全量回源校验：无论键是否曾被淘汰/拒绝，读到的值必须与写入一致。
	for i := 0; i < 60; i++ {
		want := "val-" + itoa(i)
		fromCache, hitCache := c.Get(keyOf(i))
		fromDisk, err := disk.Read(keyOf(i))
		if err != nil || string(fromDisk) != want {
			t.Fatalf("盘上值不一致：i=%d disk=%q err=%v", i, fromDisk, err)
		}
		if hitCache && string(fromCache) != want {
			t.Fatalf("缓存值不一致：i=%d cache=%q", i, fromCache)
		}
	}
}

func TestWindowDoesNotHoldScanPollution(t *testing.T) {
	// 窗口段仅 1%，一次性扫描键不应长期占据主段。
	c, _ := New(Config{MaxBytes: 600, SketchSize: 256, Seed: 11})
	for i := 0; i < 100; i++ {
		_ = c.Put(keyOf(i), make([]byte, 30))
	}
	st := c.Stats()
	if st.WindowBytes > st.MaxBytes/100*2 {
		t.Fatalf("窗口段应被收敛在 ~1%%，实际 %d / %d", st.WindowBytes, st.MaxBytes)
	}
	if st.Rejects == 0 && st.Evictions == 0 {
		t.Fatal("扫描流量应触发准入拒绝或淘汰")
	}
}

// TestMapListInvariant 在含跨段晋升/降级的混合负载下，校验 items 映射与
// 三条链表严格一致，且所有元素类型统一为 *entry（防双重包装回归）。
func TestMapListInvariant(t *testing.T) {
	c, _ := New(Config{MaxBytes: 4096, SketchSize: 128, Seed: 13})
	seq := ZipfKeys(20000, 60, 800, 13)
	for _, k := range seq {
		if _, ok := c.Get(k); !ok {
			_ = c.Put(k, make([]byte, 64))
		}
	}
	seen := map[string]bool{}
	for _, ll := range []*list.List{c.window, c.probation, c.protected} {
		for e := ll.Front(); e != nil; e = e.Next() {
			en, ok := e.Value.(*entry)
			if !ok {
				t.Fatalf("链表元素类型错误：%T", e.Value)
			}
			if seen[en.key] {
				t.Fatalf("键 %s 同时出现在多个段", en.key)
			}
			seen[en.key] = true
			if c.items[en.key] != e {
				t.Fatalf("items 映射与链表元素不一致：%s", en.key)
			}
		}
	}
	if len(seen) != len(c.items) || len(seen) != c.Len() {
		t.Fatalf("条目数不一致：链表=%d map=%d Len=%d", len(seen), len(c.items), c.Len())
	}
	// 映射里的每个键都能正常 Get，且值长度正确。
	for k := range c.items {
		v, ok := c.Get(k)
		if !ok || len(v) != 64 {
			t.Fatalf("映射键 %s 无法正常读取", k)
		}
	}
}
