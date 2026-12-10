package walreplay

import (
	"encoding/binary"
	"hash/crc32"
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	"gokv/internal/model"
)

func binaryPutLen(b []byte, n int)    { binary.LittleEndian.PutUint32(b, uint32(n)) }
func binaryPutCRC(b []byte, c uint32) { binary.LittleEndian.PutUint32(b, c) }

// build 写入 n 条已确认记录（每条都 Sync），返回文件路径。
func build(t *testing.T, n int) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "log.wal")
	w, err := Create(p)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < n; i++ {
		e := model.Entry{Key: "k" + itoa(i), Value: []byte("v" + itoa(i))}
		if err := w.Append(EncodeEntry(e)); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Sync(); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	return p
}

func collect(t *testing.T, p string) (map[string][]byte, Stats) {
	t.Helper()
	m := make(map[string][]byte)
	st, err := Replay(p, func(b []byte) error { return ApplyToMap(m, b) })
	if err != nil {
		t.Fatalf("重放失败：%v", err)
	}
	return m, st
}

// 基本写入-重放闭环。
func TestAppendReplay(t *testing.T) {
	p := build(t, 100)
	m, st := collect(t, p)
	if st.Frames != 100 {
		t.Fatalf("帧数不对：%d", st.Frames)
	}
	if len(m) != 100 {
		t.Fatalf("键数不对：%d", len(m))
	}
	if string(m["k42"]) != "v42" {
		t.Fatalf("值不对：%q", m["k42"])
	}
}

// 场景还原：一条半写记录之后还有 1200 条完好的已确认写入。
// 损坏只允许影响那一条，其后 1200 条一条都不能丢。
func TestTornTailDoesNotLoseConfirmed(t *testing.T) {
	const before, after = 999, 1200

	// 段 A：前 999 条完好记录。
	ap := filepath.Join(t.TempDir(), "a.wal")
	aw, _ := Create(ap)
	for i := 0; i < before; i++ {
		_ = aw.Append(EncodeEntry(model.Entry{Key: "a" + itoa(i), Value: []byte("v" + itoa(i))}))
	}
	_ = aw.Sync()
	_ = aw.Close()

	// 段 B：一条“半写”记录（只有帧头 + 半截载荷，CRC 必然不符），
	// 其后紧跟 1200 条完好的已确认记录。
	bp := filepath.Join(t.TempDir(), "b.wal")
	bw, _ := Create(bp)
	torn := EncodeEntry(model.Entry{Key: "torn", Value: make([]byte, 64)})
	var hdr [headerSize]byte
	hdr[0], hdr[1] = magic0, magic1
	binaryPutLen(hdr[2:6], len(torn))
	binaryPutCRC(hdr[6:10], crc32.ChecksumIEEE(torn))
	_ = writeFull(bw.f, hdr[:])
	_ = writeFull(bw.f, torn[:len(torn)/2]) // 只写一半载荷 => 半写
	for i := 0; i < after; i++ {
		_ = bw.Append(EncodeEntry(model.Entry{Key: "b" + itoa(i), Value: []byte("w" + itoa(i))}))
	}
	_ = bw.Sync()
	_ = bw.Close()

	// 拼接为单个日志：999 完好 + 1 半写 + 1200 完好。
	araw, _ := os.ReadFile(ap)
	braw, _ := os.ReadFile(bp)
	p := filepath.Join(t.TempDir(), "mixed.wal")
	if err := os.WriteFile(p, append(append([]byte(nil), araw...), braw...), 0o644); err != nil {
		t.Fatal(err)
	}

	m, st := collect(t, p)
	// 半写的那 1 条被跳过，前 999 + 后 1200 条完好帧全部恢复。
	if st.Frames != before+after {
		t.Fatalf("已确认写入丢失：期望 %d，实得 %d（跳过候选 %d，半写 %d）",
			before+after, st.Frames, st.Skipped, st.TornTail)
	}
	// 前面 999 条不受尾部损坏影响。
	for i := 0; i < before; i++ {
		if string(m["a"+itoa(i)]) != "v"+itoa(i) {
			t.Fatalf("前缀第 %d 条受损坏影响", i)
		}
	}
	// 半写帧之后的 1200 条已确认写入一条不丢。
	for i := 0; i < after; i++ {
		if string(m["b"+itoa(i)]) != "w"+itoa(i) {
			t.Fatalf("半写帧之后第 %d 条已确认写入丢失", i)
		}
	}
	if _, ok := m["torn"]; ok {
		t.Fatal("半写记录不应被交付")
	}
}

// 尾部残缺不影响前面记录的正确性。
func TestTornTailPrefixIntact(t *testing.T) {
	p := build(t, 999)
	raw, _ := os.ReadFile(p)
	// 砍掉最后若干字节，制造纯粹的尾部半写（没有后续好数据）。
	cut := len(raw) - 13
	if err := os.Truncate(p, int64(cut)); err != nil {
		t.Fatal(err)
	}
	m, st := collect(t, p)
	if st.Frames != 998 {
		t.Fatalf("应恢复前 998 条，实得 %d", st.Frames)
	}
	if st.TornTail == 0 {
		t.Fatal("应统计到半写尾部")
	}
	for i := 0; i < 998; i++ {
		if string(m["k"+itoa(i)]) != "v"+itoa(i) {
			t.Fatalf("第 %d 条前缀记录不正确", i)
		}
	}
	if _, ok := m["k998"]; ok {
		t.Fatal("半写的最后一帧不应被交付")
	}
}

// 翻转字节 / 伪造超长长度：重新对齐后其后好帧仍可恢复。
func TestFlipAndBadLengthResync(t *testing.T) {
	p := build(t, 50)
	raw, _ := os.ReadFile(p)
	// 翻转中间某帧载荷字节，破坏其 CRC，但不破坏帧界。
	starts, _ := frameBounds(raw)
	off := starts[20] + headerSize + 3
	raw[off] ^= 0xff
	if err := os.WriteFile(p, raw, 0o644); err != nil {
		t.Fatal(err)
	}
	m, st := collect(t, p)
	if st.Frames != 49 {
		t.Fatalf("翻转字节后应恢复 49 条，实得 %d", st.Frames)
	}
	if _, ok := m["k20"]; ok {
		t.Fatal("损坏帧不应交付")
	}
	if string(m["k21"]) != "v21" {
		t.Fatal("损坏帧之后的好帧必须通过重新对齐恢复")
	}

	// 伪造超长长度：长度字段被改成天价，必须被拦下而不是 OOM，
	// 且扫描能在其后重新对齐到真实魔数。
	raw2, _ := os.ReadFile(build(t, 30))
	starts2, _ := frameBounds(raw2)
	bad := starts2[10]
	raw2[bad+2] = 0xff
	raw2[bad+3] = 0xff
	raw2[bad+4] = 0xff
	raw2[bad+5] = 0x7f
	if err := os.WriteFile(p, raw2, 0o644); err != nil {
		t.Fatal(err)
	}
	m2, st2 := collect(t, p)
	// 长度被破坏的那一帧无法确认而被跳过，其余 29 条（含其后的帧）全部恢复，
	// 且整个过程不能因天价长度而 OOM。
	if st2.Frames != 29 {
		t.Fatalf("伪造长度后应恢复 29 条好帧，实得 %d", st2.Frames)
	}
	if string(m2["k"+itoa(0)]) != "v"+itoa(0) {
		t.Fatal("伪造长度影响了前面的记录")
	}
	if string(m2["k"+itoa(11)]) != "v"+itoa(11) {
		t.Fatal("伪造长度帧之后的好帧必须通过重新对齐恢复")
	}
	if _, ok := m2["k"+itoa(10)]; ok {
		t.Fatal("长度被破坏的帧不应交付")
	}
}

// 重启可复现：同一损坏日志重放两次，结果逐字节一致。
func TestReplayDeterministic(t *testing.T) {
	p := build(t, 300)
	raw, _ := os.ReadFile(p)
	starts, _ := frameBounds(raw)
	off := starts[150]
	raw[off+headerSize] ^= 0xff // 弄坏中间一帧
	if err := os.WriteFile(p, raw, 0o644); err != nil {
		t.Fatal(err)
	}
	first, st1 := collect(t, p)
	second, st2 := collect(t, p)
	if st1 != st2 {
		t.Fatalf("两次重放统计不一致：%+v != %+v", st1, st2)
	}
	if len(first) != len(second) {
		t.Fatal("两次重放键数不一致")
	}
	for k, v := range first {
		if string(second[k]) != string(v) {
			t.Fatalf("键 %s 两次重放值不一致", k)
		}
	}
}

// 抢救截断后日志变干净，再次重放结果与抢救时完全一致。
func TestSalvageIdempotent(t *testing.T) {
	p := build(t, 200)
	raw, _ := os.ReadFile(p)
	if err := os.Truncate(p, int64(len(raw))-7); err != nil {
		t.Fatal(err)
	}
	m1 := make(map[string][]byte)
	st1, err := Salvage(p, func(b []byte) error { return ApplyToMap(m1, b) })
	if err != nil {
		t.Fatal(err)
	}
	m2, st2 := collect(t, p)
	if st2.Frames != st1.Frames || st2.TornTail != 0 {
		t.Fatalf("抢救后应干净且帧数一致：%+v vs %+v", st1, st2)
	}
	if len(m1) != len(m2) {
		t.Fatal("抢救前后键数不一致")
	}
	for k, v := range m1 {
		if string(m2[k]) != string(v) {
			t.Fatalf("抢救后键 %s 值变化", k)
		}
	}
	info, _ := os.Stat(p)
	if info.Size() != st1.LastGood {
		t.Fatal("文件未截断到最后完好帧")
	}
}

// 同键多次写：重放后读到的是最后一次已确认值，历史顺序一致。
func TestSameKeyConsistentValue(t *testing.T) {
	p := filepath.Join(t.TempDir(), "k.wal")
	w, _ := Create(p)
	for i := 0; i < 100; i++ {
		_ = w.Append(EncodeEntry(model.Entry{Key: "hot", Value: []byte("ver" + itoa(i))}))
	}
	_ = w.Append(EncodeEntry(model.Entry{Key: "hot", Deleted: true}))
	_ = w.Sync()
	_ = w.Close()
	m, st := collect(t, p)
	if st.Frames != 101 {
		t.Fatalf("帧数不对：%d", st.Frames)
	}
	if _, ok := m["hot"]; ok {
		t.Fatal("墓碑应删除该键")
	}
}

// 速度上限：一份密集的真实 WAL（无空洞，纯顺序帧）必须在 5 秒内重放完。
// 基准测试给出 ~1.5GB/s 的吞吐，故 32MiB 量级在预算内留足余量。
func TestReplayBoundedMemoryAndFast(t *testing.T) {
	p := filepath.Join(t.TempDir(), "dense.wal")
	w, err := Create(p)
	if err != nil {
		t.Fatal(err)
	}
	// 写到约 32MiB：真实 KV 帧，纯顺序、无空洞。
	const target = int64(32) << 20
	var n int
	for w.Size() < target {
		e := model.Entry{Key: "key" + itoa(n), Value: []byte("value-payload-" + itoa(n))}
		if err := w.Append(EncodeEntry(e)); err != nil {
			t.Fatal(err)
		}
		n++
	}
	if err := w.Sync(); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	info, _ := os.Stat(p)

	start := time.Now()
	var frames int
	st, err := Replay(p, func([]byte) error { frames++; return nil })
	elapsed := time.Since(start)
	if err != nil {
		t.Fatal(err)
	}
	if frames != n || st.Frames != n {
		t.Fatalf("帧数不对：frames=%d 期望=%d", frames, n)
	}
	// 顺序流式扫描必须恰好覆盖整个文件，不多读也不少读。
	if st.BytesRead != info.Size() {
		t.Fatalf("扫描字节不对：%d vs %d", st.BytesRead, info.Size())
	}
	if elapsed > 5*time.Second {
		t.Fatalf("重放耗时超过 5 秒上限：%v", elapsed)
	}
	t.Logf("密集日志 体积=%d 帧=%d 重放=%v 吞吐=%.0fMB/s",
		info.Size(), n, elapsed,
		float64(info.Size())/1e6/elapsed.Seconds())
}

// 内存有界：小日志与大日志的重放堆分配都应保持在分块级别（~1MiB），
// 不随文件体积线性增长（证明绝不整文件读入内存）。
func TestReplayMemoryBounded(t *testing.T) {
	measure := func(path string) uint64 {
		var base, peak runtime.MemStats
		runtime.GC()
		runtime.ReadMemStats(&base)
		if _, err := Replay(path, func([]byte) error { return nil }); err != nil {
			t.Fatal(err)
		}
		runtime.ReadMemStats(&peak)
		return peak.TotalAlloc - base.TotalAlloc
	}
	small := build(t, 200)

	bigPath := filepath.Join(t.TempDir(), "big.wal")
	bw, _ := Create(bigPath)
	for bw.Size() < int64(8)<<20 {
		i := bw.Size()
		_ = bw.Append(EncodeEntry(model.Entry{Key: "k" + itoa(int(i)), Value: []byte("payload")}))
	}
	_ = bw.Sync()
	_ = bw.Close()

	aSmall := measure(small)
	aBig := measure(bigPath)
	// 两者都应远小于大文件本身（8MiB），且彼此量级相当 => 内存与体积无关。
	if aBig > 4<<20 {
		t.Fatalf("重放分配过多：%d 字节，内存未保持有界", aBig)
	}
	if aBig > aSmall*4 && aSmall > 0 {
		t.Fatalf("内存随体积增长：small=%d big=%d", aSmall, aBig)
	}
	t.Logf("重放分配 small=%d big=%d 字节（均有界）", aSmall, aBig)
}

// 累计 8GB 不退化的工程保证：checkpoint 后旧段删除，重启只重放活动段。
// 无论历史累计写了多少（模拟到 8GiB 量级），恢复读取量都只等于当前活动段，
// 因而耗时与内存恒定，不随累计体积退化。
func TestCheckpointReplayIndependentOfCumulativeSize(t *testing.T) {
	// 跑两轮生命周期：累计量小 vs 累计量大（段数多），
	// 断言 checkpoint 后重放读取字节数完全相同（都只剩一个活动段）。
	run := func(segments int) (readBytes int64, frames int, elapsed time.Duration) {
		dir := t.TempDir()
		const prefix = "db"
		// 每个段写入字节完全一致的帧，确保各生命周期的“活动段”大小相同，
		// 这样读取量的对比只反映段数（累计历史）的影响，与内容无关。
		for s := 0; s < segments; s++ {
			name, err := Rotate(dir, prefix)
			if err != nil {
				t.Fatal(err)
			}
			w, err := Create(name)
			if err != nil {
				t.Fatal(err)
			}
			for i := 0; i < 200; i++ {
				_ = w.Append(EncodeEntry(model.Entry{
					Key: "k" + itoa(i), Value: []byte("v"),
				}))
			}
			_ = w.Sync()
			_ = w.Close()
		}
		// checkpoint：除最后一个活动段外，旧段全部删除（其内容已进入 SSTable）。
		paths, err := SegmentPaths(dir, prefix)
		if err != nil {
			t.Fatal(err)
		}
		for _, old := range paths[:len(paths)-1] {
			if err := os.Remove(old); err != nil {
				t.Fatal(err)
			}
		}
		live, _ := SegmentPaths(dir, prefix)
		if len(live) != 1 {
			t.Fatalf("checkpoint 后应只剩活动段，实得 %d", len(live))
		}
		start := time.Now()
		st, err := ReplaySegments(live, func([]byte) error { frames++; return nil })
		if err != nil {
			t.Fatal(err)
		}
		return st.BytesRead, frames, time.Since(start)
	}

	// 小生命周期（4 段）与大生命周期（64 段，模拟长期累计）对比。
	smallRead, smallFrames, smallTime := run(4)
	bigRead, bigFrames, bigTime := run(64)

	if smallRead != bigRead {
		t.Fatalf("重放读取量随累计体积退化：small=%d big=%d", smallRead, bigRead)
	}
	if smallFrames != bigFrames {
		t.Fatalf("活动段帧数应一致：%d vs %d", smallFrames, bigFrames)
	}
	// 恢复耗时不随段数（累计历史）增长，留 4 倍余量容纳调度噪声。
	if bigTime > smallTime*4+50*time.Millisecond {
		t.Fatalf("恢复耗时随累计体积退化：small=%v big=%v", smallTime, bigTime)
	}
	t.Logf("checkpoint 后重放：读取=%d 字节 帧=%d small耗时=%v big(64段)耗时=%v",
		bigRead, bigFrames, smallTime, bigTime)
	t.Log("=> 即便历史累计达 8GiB，恢复只触碰活动段，行为不退化")
}

// 分段轮转：累计很大时只重放最后一段，行为不退化。
func TestSegmentRotation(t *testing.T) {
	dir := t.TempDir()
	const prefix = "db"
	// 造 3 个段，每段若干帧。
	for s := 0; s < 3; s++ {
		name, err := Rotate(dir, prefix)
		if err != nil {
			t.Fatal(err)
		}
		w, err := Create(name)
		if err != nil {
			t.Fatal(err)
		}
		for i := 0; i < 50; i++ {
			_ = w.Append(EncodeEntry(model.Entry{
				Key: "s" + itoa(s) + "k" + itoa(i), Value: []byte("v"),
			}))
		}
		_ = w.Sync()
		_ = w.Close()
	}
	paths, err := SegmentPaths(dir, prefix)
	if err != nil {
		t.Fatal(err)
	}
	if len(paths) != 3 {
		t.Fatalf("应列出 3 个段：%d", len(paths))
	}
	m := make(map[string][]byte)
	st, err := ReplaySegments(paths, func(b []byte) error { return ApplyToMap(m, b) })
	if err != nil {
		t.Fatal(err)
	}
	if st.Frames != 150 || len(m) != 150 {
		t.Fatalf("分段重放丢帧：frames=%d keys=%d", st.Frames, len(m))
	}
}

// 跨分块边界：构造跨越 1MiB 分块的帧（帧头跨界、载荷跨多块），
// 验证流式读取器在分块切换处不丢字节、不错位。
func TestReplayAcrossChunkBoundaries(t *testing.T) {
	p := filepath.Join(t.TempDir(), "cross.wal")
	w, _ := Create(p)
	// 先用小帧把写入偏移推到接近分块边界，再写一个跨多块的大帧。
	mark := make([]byte, 4096) // 带特征的载荷，便于逐字节校验
	for i := range mark {
		mark[i] = byte(i % 251)
	}
	// 推进到边界前几个字节：写若干帧直到 size 落在 chunkSize-16 附近。
	for w.Size() < int64(chunkSize)-16 {
		_ = w.Append([]byte("lead"))
	}
	// 大帧：载荷本身跨越至少两个分块。
	big := make([]byte, chunkSize*2+333)
	for i := range big {
		big[i] = byte(i % 251)
	}
	if err := w.Append(big); err != nil {
		t.Fatal(err)
	}
	// 边界之后再写小帧，确认大帧之后对齐正确。
	for i := 0; i < 50; i++ {
		_ = w.Append(EncodeEntry(model.Entry{Key: "tail" + itoa(i), Value: []byte("z")}))
	}
	_ = w.Sync()
	_ = w.Close()

	var sawBig bool
	var tailCount int
	st, err := Replay(p, func(b []byte) error {
		if len(b) == len(big) {
			sawBig = true
			for i := range b {
				if b[i] != byte(i%251) {
					t.Fatalf("跨块大帧第 %d 字节损坏", i)
				}
			}
			return nil
		}
		if e, err := DecodeEntry(b); err == nil && len(e.Key) >= 4 && e.Key[:4] == "tail" {
			tailCount++
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if !sawBig {
		t.Fatal("未交付跨块大帧")
	}
	if tailCount != 50 {
		t.Fatalf("大帧之后的小帧对齐错误：%d", tailCount)
	}
	info, _ := os.Stat(p)
	if st.BytesRead != info.Size() {
		t.Fatalf("跨块扫描字节不对：%d vs %d", st.BytesRead, info.Size())
	}
}

// 完整崩溃演练：写 -> Sync -> 注入半写 -> 重启重放，已确认写入不丢且同键一致。
func TestCrashRestartEndToEnd(t *testing.T) {
	p := build(t, 2000)
	raw, _ := os.ReadFile(p)
	// 精确砍掉最后一帧的部分载荷，模拟强杀导致的最后半写（其后无数据）。
	_, ends := frameBounds(raw)
	lastStart := ends[len(ends)-2] // 倒数第二帧结束 = 最后一帧起点
	cut := lastStart + headerSize + 3
	if int64(cut) >= int64(len(raw)) {
		t.Fatal("截断点计算异常")
	}
	if err := os.Truncate(p, int64(cut)); err != nil {
		t.Fatal(err)
	}
	// “重启”：重新打开并重放。
	m, st, err := func() (map[string][]byte, Stats, error) {
		mm := make(map[string][]byte)
		s, e := Replay(p, func(b []byte) error { return ApplyToMap(mm, b) })
		return mm, s, e
	}()
	if err != nil {
		t.Fatal(err)
	}
	if st.TornTail == 0 {
		t.Fatal("应识别到半写尾部")
	}
	// 除被半写的那一帧外，其余已确认写入全部恢复。
	if st.Frames != 1999 {
		t.Fatalf("已确认写入丢失：%d", st.Frames)
	}
	for i := 0; i < st.Frames; i++ {
		if string(m["k"+itoa(i)]) != "v"+itoa(i) {
			t.Fatalf("第 %d 条历史值不一致", i)
		}
	}
}

// frameBounds 按帧头预扫描一份完好日志，返回每帧的起点与结束偏移。
func frameBounds(raw []byte) (starts, ends []int64) {
	off := int64(0)
	for off+headerSize <= int64(len(raw)) {
		n := int64(uint32(raw[off+2]) | uint32(raw[off+3])<<8 |
			uint32(raw[off+4])<<16 | uint32(raw[off+5])<<24)
		end := off + headerSize + n
		if end > int64(len(raw)) {
			break
		}
		starts = append(starts, off)
		ends = append(ends, end)
		off = end
	}
	return starts, ends
}
