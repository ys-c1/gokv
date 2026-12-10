package table

import (
	"path/filepath"
	"testing"

	"gokv/internal/iocount"
	"gokv/internal/model"
)

func TestWriterReaderRoundtripAndCounting(t *testing.T) {
	dir := t.TempDir()
	p := filepath.Join(dir, "000001.sst")
	cnt := &iocount.Counters{}
	w, err := NewWriter(p, WithBlockSize(256), WithBloomFPRate(0.01))
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]string{}
	for i := 0; i < 500; i++ {
		k := keyForTest(i)
		v := make([]byte, 40)
		for j := range v {
			v[j] = byte(i + j)
		}
		want[k] = string(v)
		if err := w.Add(k, v, false); err != nil {
			t.Fatal(err)
		}
	}
	info, err := w.Finish()
	if err != nil {
		t.Fatal(err)
	}
	if info.NumEntries != 500 {
		t.Fatalf("条数不对：%d", info.NumEntries)
	}

	cache := NewCache(1<<20, cnt)
	r, err := Open(p, 1, cnt, cache)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	if r.Len() != 500 {
		t.Fatalf("reader 条数不对：%d", r.Len())
	}
	readsAfterOpen := cnt.Reads.Load()
	if readsAfterOpen == 0 {
		t.Fatal("打开时应统计元数据读")
	}
	for i := 0; i < 500; i++ {
		k := keyForTest(i)
		e, err := r.Get(k)
		if err != nil {
			t.Fatalf("Get %s: %v", k, err)
		}
		if e.Deleted || string(e.Value) != want[k] {
			t.Fatalf("值不对 k=%s", k)
		}
	}
	if _, err := r.Get("missing-key-xyz"); err != model.ErrNotFound {
		t.Fatalf("缺失键应 NotFound：%v", err)
	}
	// 第二次全量读应大量命中缓存，读调用不增加多少。
	readsBefore := cnt.Reads.Load()
	hitsBefore := cnt.CacheHits.Load()
	for i := 0; i < 500; i++ {
		if _, err := r.Get(keyForTest(i)); err != nil {
			t.Fatal(err)
		}
	}
	if cnt.CacheHits.Load() <= hitsBefore {
		t.Fatal("第二次读取应命中块缓存")
	}
	if cnt.Reads.Load()-readsBefore > int64(len(r.Index()))+5 {
		t.Fatalf("缓存命中后不应有大量磁盘读：delta=%d", cnt.Reads.Load()-readsBefore)
	}
}

func TestBloomNoFalseNegativeAndSerialize(t *testing.T) {
	b := NewBloom(10000, 0.01)
	keys := make([]string, 1000)
	for i := range keys {
		keys[i] = keyForTest(i * 7)
		b.Add(keys[i])
	}
	raw := b.Encode()
	b2, err := DecodeBloom(raw)
	if err != nil {
		t.Fatal(err)
	}
	for _, k := range keys {
		if !b.MayContain(k) || !b2.MayContain(k) {
			t.Fatalf("布隆漏判 %s", k)
		}
	}
	fp := 0
	for i := 0; i < 10000; i++ {
		if b2.MayContain("absent-" + itoaTest(i)) {
			fp++
		}
	}
	if fp > 200 { // 1% 目标，放宽到 2% 防抖动
		t.Fatalf("误判率过高：%d/10000", fp)
	}
}

func TestCacheByteBudgetEviction(t *testing.T) {
	c := NewCache(100, nil)
	c.Put(CacheKey{FID: 1, Off: 0}, make([]byte, 60))
	c.Put(CacheKey{FID: 1, Off: 64}, make([]byte, 60)) // 总 120 > 100，淘汰最旧
	if _, ok := c.Get(CacheKey{FID: 1, Off: 0}); ok {
		t.Fatal("最旧块应被淘汰")
	}
	if _, ok := c.Get(CacheKey{FID: 1, Off: 64}); !ok {
		t.Fatal("较新块应保留")
	}
	st := c.Stats()
	if st.UsedBytes > 100 {
		t.Fatalf("超出预算：%d", st.UsedBytes)
	}
}

func TestTombstoneRoundtrip(t *testing.T) {
	dir := t.TempDir()
	p := filepath.Join(dir, "t.sst")
	w, _ := NewWriter(p)
	if err := w.Add("a", []byte("1"), false); err != nil {
		t.Fatal(err)
	}
	if err := w.Add("b", nil, true); err != nil {
		t.Fatal(err)
	}
	if _, err := w.Finish(); err != nil {
		t.Fatal(err)
	}
	r, err := Open(p, 2, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	e, err := r.Get("b")
	if err != nil || !e.Deleted {
		t.Fatalf("墓碑应读出：%+v %v", e, err)
	}
}

func keyForTest(i int) string {
	return "k" + pad6(i)
}

func pad6(i int) string {
	const digits = "0123456789"
	b := []byte("000000")
	for p := 5; p >= 0; p-- {
		b[p] = digits[i%10]
		i /= 10
	}
	return string(b)
}

func itoaTest(i int) string {
	if i == 0 {
		return "0"
	}
	var b [12]byte
	pos := len(b)
	for i > 0 {
		pos--
		b[pos] = byte('0' + i%10)
		i /= 10
	}
	return string(b[pos:])
}
