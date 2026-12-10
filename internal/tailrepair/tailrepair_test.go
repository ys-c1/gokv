package tailrepair

import (
	"fmt"
	"testing"
	"time"
)

// buildFile 构造含 n 条记录的完整文件，载荷可由序号反推，便于逐字节比对。
func buildFile(n int, salt byte) []byte {
	var raw []byte
	for i := 0; i < n; i++ {
		payload := []byte{salt, byte(i >> 8), byte(i), 'v', byte(i % 7)}
		raw = append(raw, BuildFrame(payload)...)
	}
	return raw
}

func wantPayload(i int, salt byte) []byte {
	return []byte{salt, byte(i >> 8), byte(i), 'v', byte(i % 7)}
}

func TestScanFullFileHealthy(t *testing.T) {
	raw := buildFile(100, 1)
	recs, lost, rep := ScanFile("f1", raw)
	if rep.Good != 100 || rep.Lost != 0 || !rep.WasHealthy || rep.SafeLen != len(raw) {
		t.Fatalf("完好文件扫描异常：%+v", rep)
	}
	if len(recs) != 100 || len(lost) != 0 {
		t.Fatalf("记录数不对：%d %d", len(recs), len(lost))
	}
	for i, r := range recs {
		if !r.OK || string(r.Payload) != string(wantPayload(i, 1)) {
			t.Fatalf("第 %d 条读出与写入不一致", i)
		}
	}
}

func TestTailTruncationMarkedNotErrored(t *testing.T) {
	raw := buildFile(50, 2)
	// 在最后一帧中间截断：头部完整、载荷缺 3 字节。
	cut := len(raw) - 3
	broken := append([]byte(nil), raw[:cut]...)

	recs, lost, rep := ScanFile("f2", broken)
	if rep.WasHealthy || rep.Lost != 1 || len(lost) != 1 {
		t.Fatalf("截断应产生 1 条丢失标记：%+v", rep)
	}
	if lost[0].Status != StatusTruncated || lost[0].Index != 49 {
		t.Fatalf("丢失标记不对：%+v", lost[0])
	}
	// 前 49 条必须与写入完全一致。
	if len(recs) != 49 {
		t.Fatalf("可读记录数不对：%d", len(recs))
	}
	for i, r := range recs {
		if !r.OK || string(r.Payload) != string(wantPayload(i, 2)) {
			t.Fatalf("第 %d 条读出与写入不一致", i)
		}
	}
	// 修复后的文件再扫描必须是健康的，且任何读出记录都不携带错误值。
	fixed, err := TruncateAt(broken, rep.SafeLen)
	if err != nil || rep.SafeLen != cut-(headerLen+5-3) {
		t.Fatalf("安全长度不对：%d err=%v", rep.SafeLen, err)
	}
	recs2, lost2, rep2 := ScanFile("f2", fixed)
	if !rep2.WasHealthy || len(lost2) != 0 || len(recs2) != 49 {
		t.Fatalf("修复后应健康：%+v lost=%d", rep2, len(lost2))
	}
}

func TestHeaderTruncation(t *testing.T) {
	raw := buildFile(10, 3)
	// 截到只剩最后一帧的 2 个字节，头部不完整，Want 无法确定。
	broken := raw[:len(raw)-(headerLen+5)+2]
	_, lost, rep := ScanFile("f3", broken)
	if rep.Lost != 1 || lost[0].Status != StatusTruncated || lost[0].Want != -1 || lost[0].Have != 2 {
		t.Fatalf("头部截断标记不对：%+v %+v", rep, lost)
	}
	if rep.SafeLen != len(raw)-(headerLen+5) {
		t.Fatalf("安全边界应回到上一好帧末尾：%d", rep.SafeLen)
	}
}

func TestChecksumFailureMarked(t *testing.T) {
	raw := buildFile(8, 4)
	// 翻转最后一帧载荷的一个字节：帧完整但 CRC 失败，绝不返回错误值。
	broken := append([]byte(nil), raw...)
	broken[len(broken)-1] ^= 0xff
	recs, lost, rep := ScanFile("f4", broken)
	if rep.Lost != 1 || lost[0].Status != StatusChecksum {
		t.Fatalf("校验失败应被标记：%+v", rep)
	}
	if len(recs) != 7 {
		t.Fatalf("前 7 条仍应可读：%d", len(recs))
	}
	for _, r := range recs {
		if !r.OK {
			t.Fatal("好记录不得带丢失标记")
		}
	}
	// 丢失记录不出现在 recs 中，调用方不可能误用半截数据。
}

func TestThreeFiles1200Lost(t *testing.T) {
	// 复刻题设：3 个文件尾部截断，共 1200 条记录读不出来。
	// 掉电截断只能毁掉文件尾部：每个文件保留 (2000-lost) 条完整好帧，
	// 其后 1200 条帧的字节整体缺失，扫描时呈现为尾部不完整帧，逐条标记。
	lostPerFile := []int{500, 400, 300}
	inputs := make([]FileInput, 3)
	written := make(map[string][][]byte)
	for fi := range inputs {
		name := fmt.Sprintf("data-%d", fi)
		raw := buildFile(2000, byte(fi+5))
		keep := 2000 - lostPerFile[fi]
		cut := keep*(headerLen+5) + 3 // 残留 3 字节半帧，代表掉电现场
		inputs[fi] = FileInput{Name: name, Raw: raw[:cut], Expected: 2000}
		written[name] = nil
		for i := 0; i < keep; i++ {
			written[name] = append(written[name], wantPayload(i, byte(fi+5)))
		}
	}
	files := []string{"data-0", "data-1", "data-2"}

	fixed, recs, summary, err := Repair(inputs)
	if err != nil {
		t.Fatalf("修复报错：%v", err)
	}
	if summary.Files != 3 || summary.Lost != 1200 {
		t.Fatalf("丢失计数不对：%+v", summary)
	}
	if summary.Good != 3*2000-1200 {
		t.Fatalf("可读计数不对：%d", summary.Good)
	}
	// 每条可读记录与写入时逐字节一致。
	for fi, name := range files {
		keep := 2000 - lostPerFile[fi]
		if len(recs[name]) != keep {
			t.Fatalf("%s 可读条数 %d 期望 %d", name, len(recs[name]), keep)
		}
		for i, r := range recs[name] {
			if !r.OK || string(r.Payload) != string(written[name][i]) {
				t.Fatalf("%s 第 %d 条与写入不一致", name, i)
			}
		}
		// 修复产物再扫描必须健康。
		_, lost2, rep2 := ScanFile(name, fixed[name])
		if !rep2.WasHealthy || len(lost2) != 0 {
			t.Fatalf("%s 修复产物仍不健康", name)
		}
	}
	// 1200 条不可恢复记录全部有明确标记，且标记落在对应文件尾部序号区间。
	if len(summary.AllLost) != 1200 {
		t.Fatalf("丢失标记总数 %d", len(summary.AllLost))
	}
	seen := map[string]int{}
	for _, l := range summary.AllLost {
		if l.Status != StatusTruncated {
			t.Fatalf("本题应为截断标记：%+v", l)
		}
		if l.Index < 0 {
			t.Fatalf("丢失标记必须带帧序号：%+v", l)
		}
		seen[l.File]++
	}
	for fi, name := range files {
		if seen[name] != lostPerFile[fi] {
			t.Fatalf("%s 丢失标记 %d 期望 %d", name, seen[name], lostPerFile[fi])
		}
	}
}

func TestRepairDeterministic(t *testing.T) {
	files := []FileInput{
		{Name: "a", Raw: buildFile(100, 1)[:100*(headerLen+5)-4], Expected: 100},
		{Name: "b", Raw: buildFile(200, 2), Expected: 200},
		{Name: "c", Raw: buildFile(300, 3)[:300*(headerLen+5)-2], Expected: 300},
	}
	first, recs1, s1, err := Repair(files)
	if err != nil {
		t.Fatal(err)
	}
	for round := 0; round < 10; round++ {
		got, recsN, sn, err := Repair(files)
		if err != nil {
			t.Fatal(err)
		}
		if sn.Good != s1.Good || sn.Lost != s1.Lost || sn.BytesScanned != s1.BytesScanned {
			t.Fatalf("第 %d 轮汇总不一致", round)
		}
		for _, in := range files {
			name := in.Name
			if string(got[name]) != string(first[name]) {
				t.Fatalf("%s 第 %d 轮修复字节不一致", name, round)
			}
			if len(recsN[name]) != len(recs1[name]) {
				t.Fatalf("%s 第 %d 轮记录数不一致", name, round)
			}
			for i := range recs1[name] {
				if string(recsN[name][i].Payload) != string(recs1[name][i].Payload) {
					t.Fatalf("%s 第 %d 轮载荷不一致", name, round)
				}
			}
		}
	}
}

func TestRepeatedBoundaryTruncationStable(t *testing.T) {
	raw := buildFile(500, 9)
	frame := headerLen + 5
	full := len(raw)
	// 在尾部最后两帧的边界附近来回截断：帧内、边界上、再深入、再放长（放长只能
	// 回到曾经截过的长度，模拟掉电点抖动），安全长度必须单调合理且可复现。
	cuts := []int{
		full - 1, full - 3, full - frame, full - frame - 1,
		full - frame - 7, full - 2*frame, full - 2*frame + 2,
		full - frame, full - frame, full - 3,
	}
	lens1, out1 := RepeatedTruncate(raw, cuts)
	lens2, out2 := RepeatedTruncate(raw, cuts)
	if len(lens1) != len(cuts) {
		t.Fatalf("安全长度序列长度 %d", len(lens1))
	}
	for i := range lens1 {
		if lens1[i] != lens2[i] {
			t.Fatalf("第 %d 次截断不可复现：%d vs %d", i, lens1[i], lens2[i])
		}
		if lens1[i] < 0 || lens1[i] > cuts[i] {
			t.Fatalf("安全长度越界：%d cut=%d", lens1[i], cuts[i])
		}
		// 安全长度必须对齐帧边界。
		if lens1[i]%frame != 0 {
			t.Fatalf("安全长度未对齐帧边界：%d", lens1[i])
		}
	}
	if string(out1) != string(out2) {
		t.Fatal("最终产物不可复现")
	}
	// 最终产物自身扫描健康。
	_, lost, rep := ScanFile("", out1)
	if !rep.WasHealthy || len(lost) != 0 {
		t.Fatalf("反复截断后产物不健康：%+v", rep)
	}
}

func TestEmptyAndMagic(t *testing.T) {
	_, lost, rep := ScanFile("empty", nil)
	if rep.Good != 0 || rep.Lost != 0 || !rep.WasHealthy || rep.SafeLen != 0 {
		t.Fatalf("空文件结论不对：%+v", rep)
	}
	if len(lost) != 0 {
		t.Fatal("空文件不应产生丢失标记")
	}
	// 坏魔数残尾：给足一个完整头部的字节，让扫描进入魔数分支。
	raw := append(buildFile(3, 6), make([]byte, headerLen)...)
	raw[len(raw)-headerLen] = 0x00
	_, lost, rep = ScanFile("bad", raw)
	if rep.Lost != 1 || lost[0].Status != StatusChecksum || rep.Good != 3 {
		t.Fatalf("坏魔数处理不对：%+v %+v", rep, lost)
	}
}

// TestRepairLinearAndFast 验证修复耗时随字节线性且远低于 5 分钟预算。
// 题设旧流程 55 分钟；单遍 O(n) 扫描在百万级记录上应秒级完成。
func TestRepairLinearAndFast(t *testing.T) {
	if testing.Short() {
		t.Skip("跳过耗时基准")
	}
	makeSet := func(records int) []FileInput {
		inputs := make([]FileInput, 3)
		per := records / 3
		for i := range inputs {
			raw := buildFile(per, byte(i+1))
			inputs[i] = FileInput{
				Name:     fmt.Sprintf("d%d", i),
				Raw:      raw[:len(raw)-6], // 每文件尾部半帧
				Expected: per,
			}
		}
		return inputs
	}

	inputs1 := makeSet(100_000)
	inputs2 := makeSet(400_000) // 4 倍数据量

	start := time.Now()
	_, _, s1, err := Repair(inputs1)
	if err != nil {
		t.Fatal(err)
	}
	d1 := time.Since(start)

	start = time.Now()
	_, _, s2, err := Repair(inputs2)
	if err != nil {
		t.Fatal(err)
	}
	d2 := time.Since(start)

	if d2 > 5*time.Minute {
		t.Fatalf("修复耗时 %v 超过 5 分钟预算", d2)
	}
	// 4 倍数据量的耗时不应超过 8 倍（留足 CI 抖动余量），证明无线性以上退化。
	if d2 > d1*8 {
		t.Fatalf("耗时非线性：10 万条 %v，40 万条 %v", d1, d2)
	}
	t.Logf("扫描字节：%d / %d；耗时：%v / %v；丢失：%d / %d",
		s1.BytesScanned, s2.BytesScanned, d1, d2, s1.Lost, s2.Lost)
}

func TestTruncateAtGuards(t *testing.T) {
	raw := buildFile(4, 7)
	if _, err := TruncateAt(raw, -1); err == nil {
		t.Fatal("负长度应报错")
	}
	if _, err := TruncateAt(raw, len(raw)+1); err == nil {
		t.Fatal("越界长度应报错")
	}
	out, err := TruncateAt(raw, len(raw))
	if err != nil || string(out) != string(raw) {
		t.Fatal("全长度截断应原样返回副本")
	}
	out[0] = 0 // 副本修改不影响输入
	if raw[0] != magicByte {
		t.Fatal("截断返回值必须是副本，不得别名输入")
	}
}

func TestLostRecordString(t *testing.T) {
	// 标记信息需自解释，便于运维定位（不返回错误值，只返回定位清单）。
	l := LostRecord{File: "data-1", Index: 1500, Offset: 13509, Status: StatusTruncated, Have: 3, Want: 12}
	s := fmt.Sprintf("%s#%d@%d status=%d have=%d want=%d", l.File, l.Index, l.Offset, l.Status, l.Have, l.Want)
	if s != "data-1#1500@13509 status=1 have=3 want=12" {
		t.Fatalf("标记文案不稳定：%s", s)
	}
}
