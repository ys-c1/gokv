package sstable

import (
	"os"
	"path/filepath"
	"testing"

	"gokv/internal/model"
)

func TestV2WriteOpenGetAndVerify(t *testing.T) {
	p := filepath.Join(t.TempDir(), "a.sst")
	recs := []Record{
		{Seq: 1, Key: "a", Value: []byte("1")},
		{Seq: 2, Key: "b", Value: make([]byte, v2BlockTarget+10)}, // 跨块
		{Seq: 3, Key: "c", Value: []byte("3"), Deleted: true},
	}
	if err := WriteV2File(p, recs, 4096); err != nil {
		t.Fatal(err)
	}
	tb, err := OpenV2(p)
	if err != nil {
		t.Fatal(err)
	}
	defer tb.Close()
	if tb.NumRecords() != 3 || tb.MaxSeq() != 3 {
		t.Fatalf("footer 元数据不对: n=%d maxseq=%d", tb.NumRecords(), tb.MaxSeq())
	}
	if st, err := tb.Verify(); err != nil || st.Records != 3 {
		t.Fatalf("Verify: %+v %v", st, err)
	}
	r, err := tb.Get("b")
	if err != nil || len(r.Value) != v2BlockTarget+10 || r.Seq != 2 {
		t.Fatalf("Get b 不对: %+v %v", r, err)
	}
	if _, err := tb.Get("c"); err != nil {
		t.Fatalf("墓碑记录也应能读出（由上层判定）: %v", err)
	}
	if rc, _ := tb.Get("c"); !rc.Deleted {
		t.Fatal("c 应为墓碑")
	}
	if _, err := tb.Get("z"); err != model.ErrNotFound {
		t.Fatalf("z 应 NotFound: %v", err)
	}
}

func TestV2IteratorOrder(t *testing.T) {
	p := filepath.Join(t.TempDir(), "it.sst")
	var recs []Record
	for i := 0; i < 500; i++ {
		recs = append(recs, Record{Seq: uint64(i + 1), Key: keyN(i), Value: []byte("v")})
	}
	if err := WriteV2File(p, recs, 1024); err != nil {
		t.Fatal(err)
	}
	tb, err := OpenV2(p)
	if err != nil {
		t.Fatal(err)
	}
	defer tb.Close()
	it := tb.NewIterator()
	n := 0
	var prev string
	for it.Next() {
		cur := it.Current()
		if cur.Key <= prev {
			t.Fatalf("迭代无序: %s <= %s", cur.Key, prev)
		}
		prev = cur.Key
		n++
	}
	if err := it.Err(); err != nil {
		t.Fatal(err)
	}
	if n != 500 {
		t.Fatalf("迭代条数 %d", n)
	}
}

func TestV2CorruptBlockDetected(t *testing.T) {
	p := filepath.Join(t.TempDir(), "bad.sst")
	recs := []Record{{Seq: 1, Key: "a", Value: []byte("hello-world-value")}}
	if err := WriteV2File(p, recs, 64); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(p)
	if err != nil {
		t.Fatal(err)
	}
	// 翻转数据区前部一个字节（数据块载荷内，远离页脚与索引）。
	raw[24] ^= 0xff
	if err := os.WriteFile(p, raw, 0o644); err != nil {
		t.Fatal(err)
	}
	tb, err := OpenV2(p)
	if err != nil {
		if err == model.ErrCorrupt {
			return // 打开阶段即检出
		}
		t.Fatalf("Open 异常: %v", err)
	}
	defer tb.Close()
	if _, err := tb.Get("a"); err != model.ErrCorrupt {
		t.Fatalf("应检出块 CRC 损坏，Get err=%v", err)
	}
}

func keyN(i int) string {
	// 定宽、字典序与数值序一致。
	const digits = 6
	b := make([]byte, digits+1)
	b[0] = 'k'
	for d := digits; d > 0; d-- {
		b[d] = byte('0' + i%10)
		i /= 10
	}
	return string(b)
}
