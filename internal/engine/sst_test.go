package engine

import (
	"fmt"
	"path/filepath"
	"testing"
)

func TestSSTWriterReaderRoundTrip(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "00000001.sst")
	recs := []Record{
		{Seq: 1, Key: "k0000001", Value: []byte("v-one")},
		{Seq: 2, Key: "k0000002", Value: make([]byte, 64)},
		{Seq: 3, Key: "k0000003", Deleted: true},
		{Seq: 4, Key: "k0000009", Value: []byte("last")},
	}
	for i := range recs[1].Value {
		recs[1].Value[i] = byte('x' + i%20)
	}
	if err := WriteFile(path, recs, 64, 0.01); err != nil {
		t.Fatal(err)
	}
	tb, err := OpenTable(path)
	if err != nil {
		t.Fatal(err)
	}
	defer tb.Close()
	if tb.NumRecords() != uint64(len(recs)) {
		t.Fatalf("记录数不对：%d", tb.NumRecords())
	}
	if tb.MinKey() != "k0000001" || tb.MaxKey() != "k0000009" {
		t.Fatalf("键区间不对：[%s,%s]", tb.MinKey(), tb.MaxKey())
	}
	n, err := tb.Verify()
	if err != nil || n != len(recs) {
		t.Fatalf("Verify 失败 n=%d err=%v", n, err)
	}
	for _, want := range recs {
		got, err := tb.Get(want.Key)
		if err != nil {
			t.Fatalf("Get %s: %v", want.Key, err)
		}
		if got.Deleted != want.Deleted || got.Seq != want.Seq {
			t.Fatalf("记录元数据不对：got %+v want %+v", got, want)
		}
		if string(got.Value) != string(want.Value) {
			t.Fatalf("值不对：%q vs %q", got.Value, want.Value)
		}
	}
	if _, err := tb.Get("k9999999"); err == nil {
		t.Fatal("不存在的键应返回错误")
	}
}

func TestSSTBloomNegativeShortCircuit(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "00000002.sst")
	recs := make([]Record, 0, 2000)
	for i := 0; i < 2000; i++ {
		recs = append(recs, Record{Seq: uint64(i + 1), Key: KeyOf(i), Value: CanonicalValue(i, 64)})
	}
	if err := WriteFile(path, recs, 4096, 0.001); err != nil {
		t.Fatal(err)
	}
	tb, err := OpenTable(path)
	if err != nil {
		t.Fatal(err)
	}
	defer tb.Close()
	// 已插入键必须命中布隆（无假阴性）。
	for i := 0; i < 2000; i += 97 {
		if !tb.MayContain(KeyOf(i)) {
			t.Fatalf("已插入键 %s 被布隆误判不存在", KeyOf(i))
		}
	}
	// 大量不存在键：布隆应短路绝大多数（误判率在参数范围内的宽松断言）。
	fp := 0
	const probes = 20000
	for i := 0; i < probes; i++ {
		k := fmt.Sprintf("missing-%06d", i)
		if tb.MayContain(k) {
			fp++
		}
	}
	rate := float64(fp) / probes
	t.Logf("布隆对缺失键假阳性 %d/%d = %.4f（目标 0.001）", fp, probes, rate)
	if rate > 0.05 {
		t.Fatalf("布隆假阳性率过高：%.3f", rate)
	}
}
