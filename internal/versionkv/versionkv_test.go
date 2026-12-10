package versionkv

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"

	"gokv/internal/model"
)

func TestPutGetDeleteOverwrite(t *testing.T) {
	s := New()

	if _, err := s.Put("", []byte("x")); !errors.Is(err, model.ErrBadOption) {
		t.Fatalf("空键应返回 ErrBadOption，得到 %v", err)
	}
	if _, _, err := s.Get("missing"); !errors.Is(err, model.ErrNotFound) {
		t.Fatalf("缺失键应返回 ErrNotFound，得到 %v", err)
	}
	if s.Delete("missing") {
		t.Fatal("删除不存在的键应返回 false")
	}

	payload := []byte("hello-value")
	seq1, err := s.Put("k1", payload)
	if err != nil {
		t.Fatal(err)
	}
	// 入参切片在 Put 后可被复用/修改，不得影响 Store 内副本。
	payload[0] = 'X'

	got, seq, err := s.Get("k1")
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != "hello-value" {
		t.Fatalf("值被入参别名污染: %q", got)
	}
	if seq != seq1 || seq != 1 {
		t.Fatalf("序号异常: put=%d get=%d", seq1, seq)
	}

	// Get 返回的副本与 Store 内部隔离。
	got[0] = 'Y'
	got2, _, err := s.Get("k1")
	if err != nil {
		t.Fatal(err)
	}
	if string(got2) != "hello-value" {
		t.Fatalf("Get 返回切片被调用方污染: %q", got2)
	}

	// 覆盖：读到最后一次写入，序号单调递增。
	seq2, err := s.Put("k1", []byte("v2"))
	if err != nil {
		t.Fatal(err)
	}
	if seq2 <= seq1 {
		t.Fatalf("覆盖序号应递增: %d -> %d", seq1, seq2)
	}
	got, seq, err = s.Get("k1")
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != "v2" || seq != seq2 {
		t.Fatalf("覆盖后读值/序号错误: %q seq=%d", got, seq)
	}

	if !s.Delete("k1") {
		t.Fatal("删除存在的键应返回 true")
	}
	if _, _, err := s.Get("k1"); !errors.Is(err, model.ErrNotFound) {
		t.Fatalf("删除后应 ErrNotFound，得到 %v", err)
	}
	if st := s.Stats(); st.Keys != 0 || st.UserBytes != 0 || st.VersionsRetained != 0 {
		t.Fatalf("删除后记账应归零: %+v", st)
	}
}

// TestOverwriteDoesNotAccumulateVersions 是本题的核心不变量：
// 无论覆盖多少轮，索引中保留的版本数恒等于键数，字节记账不随轮数增长。
func TestOverwriteDoesNotAccumulateVersions(t *testing.T) {
	const keys = 100_000
	const rounds = 20
	const vlen = 64

	s := New()
	keyAt := func(i int) string { return fmt.Sprintf("k%07d", i) }

	loadValue := func(round, i int) []byte {
		v := make([]byte, vlen)
		for j := range v {
			v[j] = byte(round*31 + i + j)
		}
		return v
	}

	for i := 0; i < keys; i++ {
		if _, err := s.Put(keyAt(i), loadValue(0, i)); err != nil {
			t.Fatal(err)
		}
	}
	st0 := s.Stats()
	if st0.Keys != keys || st0.VersionsRetained != keys {
		t.Fatalf("首轮后键数/版本数错误: %+v", st0)
	}
	bytes0 := st0.UserBytes

	for r := 1; r <= rounds; r++ {
		for i := 0; i < keys; i++ {
			if _, err := s.Put(keyAt(i), loadValue(r, i)); err != nil {
				t.Fatal(err)
			}
		}
		st := s.Stats()
		if st.Keys != keys || st.VersionsRetained != keys {
			t.Fatalf("第 %d 轮后版本泄漏: %+v", r, st)
		}
		// 等长覆盖：用户字节记账必须与首轮完全一致（旧值被替换而非追加）。
		if st.UserBytes != bytes0 {
			t.Fatalf("第 %d 轮后字节记账漂移: %d -> %d", r, bytes0, st.UserBytes)
		}
	}

	// 最后一轮的值必须逐键可读且内容正确（最后一次写入生效）。
	for i := 0; i < keys; i += 997 {
		got, _, err := s.Get(keyAt(i))
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(got, loadValue(rounds, i)) {
			t.Fatalf("key=%d 最后值不正确", i)
		}
	}
}

// TestDeleteReclaimsAccounting 验证批量删除后记账与可见性全部回收。
func TestDeleteReclaimsAccounting(t *testing.T) {
	const keys = 50_000
	s := New()
	for i := 0; i < keys; i++ {
		_, _ = s.Put(fmt.Sprintf("d%07d", i), bytes.Repeat([]byte("z"), 128))
	}
	if st := s.Stats(); st.Keys != keys || st.UserBytes == 0 {
		t.Fatalf("写入后记账异常: %+v", st)
	}
	for i := 0; i < keys; i++ {
		if !s.Delete(fmt.Sprintf("d%07d", i)) {
			t.Fatalf("删除 d%07d 失败", i)
		}
	}
	st := s.Stats()
	if st.Keys != 0 || st.UserBytes != 0 || st.VersionsRetained != 0 {
		t.Fatalf("全删后记账未回收: %+v", st)
	}
	for i := 0; i < keys; i += 131 {
		if _, _, err := s.Get(fmt.Sprintf("d%07d", i)); !errors.Is(err, model.ErrNotFound) {
			t.Fatalf("删除后仍可读 d%07d: %v", i, err)
		}
	}
	// 回收接口不应报错或 panic。
	b1, r1, b2, r2 := Reclaim()
	if b2 > b1+1<<20 {
		t.Fatalf("Reclaim 后 HeapAlloc 异常增长: %d -> %d", b1, b2)
	}
	t.Logf("Reclaim: HeapAlloc %dMB->%dMB, RSS %dMB->%dMB",
		b1/1<<20, b2/1<<20, r1/1<<20, r2/1<<20)
}

// sealedPayload 构造带 magic 与校验和的 32 字节载荷，
// 读者可据此识别撕裂/半写（任何字节损坏都会让校验失败）。
func sealedPayload(tag uint64, writerID int) []byte {
	buf := make([]byte, 32)
	copy(buf[0:8], []byte("GOKVOV1!"))
	binary.LittleEndian.PutUint64(buf[8:16], tag)
	buf[16] = byte(writerID)
	for j := 17; j < 31; j++ {
		buf[j] = byte(tag*uint64(j+1) + uint64(writerID))
	}
	var cs byte
	for _, b := range buf[8:31] {
		cs ^= b
	}
	buf[31] = cs
	return buf
}

func verifySealed(t *testing.T, got []byte) bool {
	t.Helper()
	if len(got) != 32 || string(got[:8]) != "GOKVOV1!" {
		return false
	}
	var cs byte
	for _, b := range got[8:31] {
		cs ^= b
	}
	return cs == got[31]
}

// TestConcurrentOverwriteConsistency 在 -race 下验证：
// 并发覆盖同一组热键时，每次 Get 都拿到完整且校验正确的值；
// 静止后串行写入的最终值对全部键逐键一致。
func TestConcurrentOverwriteConsistency(t *testing.T) {
	const keys = 20_000
	const hammerKeys = 512
	const writers = 12
	const readers = 12
	const opsPerWriter = 2_000

	s := New()
	keyAt := func(i int) string { return fmt.Sprintf("c%07d", i) }
	// 所有键先填密封基线载荷，保证并发期任意键的读都是完整包。
	for i := 0; i < keys; i++ {
		_, _ = s.Put(keyAt(i), sealedPayload(0, -1))
	}

	var opID atomic.Uint64
	var badReads atomic.Int64
	var readCount atomic.Int64
	var wg sync.WaitGroup

	writer := func(id int) {
		defer wg.Done()
		for n := 0; n < opsPerWriter; n++ {
			k := int(opID.Add(1) % hammerKeys) // 锤击集中在同一组热键
			tag := opID.Add(1)
			if _, err := s.Put(keyAt(k), sealedPayload(tag, id)); err != nil {
				t.Errorf("Put %s: %v", keyAt(k), err)
				return
			}
		}
	}
	reader := func() {
		defer wg.Done()
		for n := 0; n < opsPerWriter*2; n++ {
			k := int(opID.Load() % hammerKeys)
			got, _, err := s.Get(keyAt(k))
			if err != nil {
				t.Errorf("Get: %v", err)
				return
			}
			readCount.Add(1)
			if !verifySealed(t, got) {
				badReads.Add(1)
			}
		}
	}
	for w := 0; w < writers; w++ {
		wg.Add(1)
		go writer(w)
	}
	for r := 0; r < readers; r++ {
		wg.Add(1)
		go reader()
	}
	wg.Wait()

	t.Logf("并发读 %d 次，非法/撕裂 %d 次", readCount.Load(), badReads.Load())
	if bad := badReads.Load(); bad != 0 {
		t.Fatalf("并发期出现 %d 次撕裂/非法读", bad)
	}

	// 静止后：每个键写入可预测的最终值并逐键回读。
	final := func(i int) []byte {
		v := make([]byte, 40)
		copy(v[:8], []byte("FINALVAL"))
		for j := 8; j < 40; j++ {
			v[j] = byte(i + j)
		}
		return v
	}
	for i := 0; i < keys; i++ {
		if _, err := s.Put(keyAt(i), final(i)); err != nil {
			t.Fatal(err)
		}
	}
	for i := 0; i < keys; i++ {
		got, _, err := s.Get(keyAt(i))
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(got, final(i)) {
			t.Fatalf("最终一致性失败 key=%d", i)
		}
	}
	if st := s.Stats(); st.Keys != keys || st.VersionsRetained != keys {
		t.Fatalf("并发后版本不变量被破坏: %+v", st)
	}
}

// TestNaiveReproducesRetention 确认故障实现确实按“每轮每键一个新版本”累积，
// 为验收程序的前后对照提供单元级证据。
func TestNaiveReproducesRetention(t *testing.T) {
	const keys = 1_000
	const rounds = 5
	n := NewNaive()
	for r := 0; r < rounds; r++ {
		for i := 0; i < keys; i++ {
			n.Put(fmt.Sprintf("n%07d", i), []byte{byte(r), byte(i)})
		}
	}
	st := n.Stats()
	if st.Keys != keys {
		t.Fatalf("naive 键数=%d，期望 %d", st.Keys, keys)
	}
	if want := int64(keys * rounds); st.Versions != want {
		t.Fatalf("naive 版本数=%d，期望 %d（全部保留）", st.Versions, want)
	}
	if got := n.ChainLength("n0000000"); got != rounds {
		t.Fatalf("版本链长=%d，期望 %d", got, rounds)
	}
	// 读到最后一轮的值。
	v, err := n.Get("n0000000")
	if err != nil {
		t.Fatal(err)
	}
	if len(v) != 2 || v[0] != byte(rounds-1) || v[1] != 0 {
		t.Fatalf("naive 最新值错误: %v", v)
	}
	// 删除只追加墓碑，链更长、版本总数增加，map 键仍在。
	n.Delete("n0000000")
	st = n.Stats()
	if st.Versions != int64(keys*rounds+1) || n.ChainLength("n0000000") != rounds+1 {
		t.Fatalf("删除未按故障模型追加墓碑: %+v chain=%d", st, n.ChainLength("n0000000"))
	}
	if _, err := n.Get("n0000000"); !errors.Is(err, model.ErrNotFound) {
		t.Fatalf("墓碑后应 NotFound，得到 %v", err)
	}
}

func BenchmarkStoreGet(b *testing.B) {
	const keys = 200_000
	s := New()
	for i := 0; i < keys; i++ {
		_, _ = s.Put(fmt.Sprintf("b%07d", i), make([]byte, 64))
	}
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			k := fmt.Sprintf("b%07d", i%keys)
			i++
			if _, _, err := s.Get(k); err != nil {
				b.Fatal(err)
			}
		}
	})
}

func BenchmarkStorePutOverwrite(b *testing.B) {
	const keys = 200_000
	s := New()
	v := make([]byte, 64)
	for i := 0; i < keys; i++ {
		_, _ = s.Put(fmt.Sprintf("b%07d", i), v)
	}
	b.ResetTimer()
	for n := 0; n < b.N; n++ {
		k := fmt.Sprintf("b%07d", n%keys)
		if _, err := s.Put(k, v); err != nil {
			b.Fatal(err)
		}
	}
}
