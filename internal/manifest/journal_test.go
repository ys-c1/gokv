package manifest

import (
	"encoding/binary"
	"hash/crc32"
	"os"
	"path/filepath"
	"testing"
)

func sampleRecord(seq int64, name string, n int64) Record {
	return Record{Seq: seq, Op: OpAdd, Level: 0, Name: name, Bytes: n}
}

func TestFrameRoundTrip(t *testing.T) {
	recs := []Record{
		sampleRecord(1, "a.sst", 10),
		{Seq: 2, Op: OpRemove, Level: 1, Name: "b-中文.sst", Bytes: 0},
		{Seq: 3, Op: OpAdd, Level: 2, Name: "c", Bytes: 1 << 40},
	}
	var raw []byte
	for _, r := range recs {
		fr, err := EncodeFrame(r)
		if err != nil {
			t.Fatalf("EncodeFrame(%+v): %v", r, err)
		}
		raw = append(raw, fr...)
	}
	st := ScanJournal(raw)
	if st.Torn != nil {
		t.Fatalf("完整日志不应有尾部损坏: %+v", st.Torn)
	}
	if len(st.Records) != len(recs) || st.GoodLen != int64(len(raw)) {
		t.Fatalf("扫描结果不对：records=%d good=%d raw=%d", len(st.Records), st.GoodLen, len(raw))
	}
	for i, got := range st.Records {
		if got != recs[i] {
			t.Fatalf("记录 %d 往返不一致：got %+v want %+v", i, got, recs[i])
		}
	}
}

func TestScanEmpty(t *testing.T) {
	st := ScanJournal(nil)
	if len(st.Records) != 0 || st.GoodLen != 0 || st.Torn != nil {
		t.Fatalf("空日志扫描异常：%+v", st)
	}
}

// 尾部半条记录：帧头声明的载荷比实际剩余多。
func TestScanTornHalfPayload(t *testing.T) {
	good, err := EncodeFrame(sampleRecord(1, "keep.sst", 100))
	if err != nil {
		t.Fatal(err)
	}
	half, err := EncodeFrame(sampleRecord(2, "half-record.sst", 200))
	if err != nil {
		t.Fatal(err)
	}
	cut := FrameHeaderSize + len(half[FrameHeaderSize:])/2 // 只写半条载荷
	raw := append(append([]byte(nil), good...), half[:cut]...)

	st := ScanJournal(raw)
	if st.Torn == nil || st.Torn.Reason != "short-payload" {
		t.Fatalf("应识别 short-payload 半记录，got %+v", st.Torn)
	}
	if st.Torn.At != int64(len(good)) || st.GoodLen != int64(len(good)) {
		t.Fatalf("一致边界应是好帧末尾 %d，got at=%d good=%d", len(good), st.Torn.At, st.GoodLen)
	}
	if len(st.Records) != 1 || st.Records[0].Name != "keep.sst" {
		t.Fatalf("一致前缀应只有 keep.sst，got %+v", st.Records)
	}
}

// 尾部连帧头都写了一半。
func TestScanTornShortHeader(t *testing.T) {
	good, _ := EncodeFrame(sampleRecord(1, "k.sst", 1))
	raw := append(append([]byte(nil), good...), []byte("MF")...)
	st := ScanJournal(raw)
	if st.Torn == nil || st.Torn.Reason != "short-header" {
		t.Fatalf("应识别 short-header，got %+v", st.Torn)
	}
	if st.GoodLen != int64(len(good)) {
		t.Fatalf("goodLen=%d want %d", st.GoodLen, len(good))
	}
}

// 完整帧但 CRC 不匹配（尾部坏记录）。
func TestScanBadCRCStopsAtBoundary(t *testing.T) {
	good, _ := EncodeFrame(sampleRecord(1, "good.sst", 1))
	bad, _ := EncodeFrame(sampleRecord(2, "bad.sst", 2))
	bad[FrameHeaderSize] ^= 0xff // 破坏载荷一个字节但不改 CRC
	raw := append(append([]byte(nil), good...), bad...)
	st := ScanJournal(raw)
	if st.Torn == nil || st.Torn.Reason != "bad-crc" {
		t.Fatalf("应识别 bad-crc，got %+v", st.Torn)
	}
	if st.GoodLen != int64(len(good)) || len(st.Records) != 1 {
		t.Fatalf("坏帧之前的一致前缀应保留：good=%d recs=%d", st.GoodLen, len(st.Records))
	}
}

// 魔数错误的尾部字节也在边界停止，而不是panic或无限循环。
func TestScanBadMagic(t *testing.T) {
	raw := []byte("garbage-tail-bytes")
	st := ScanJournal(raw)
	if st.Torn == nil || st.Torn.Reason != "bad-magic" || st.GoodLen != 0 {
		t.Fatalf("异常魔数处理错误：%+v", st)
	}
}

func TestTruncateJournalRemovesHalfTail(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "manifest.log")
	good, _ := EncodeFrame(sampleRecord(1, "k.sst", 1))
	half, _ := EncodeFrame(sampleRecord(2, "x.sst", 2))
	raw := append(append([]byte(nil), good...), half[:len(half)/2]...)
	if err := os.WriteFile(path, raw, 0o644); err != nil {
		t.Fatal(err)
	}
	st, err := LoadJournal(path)
	if err != nil {
		t.Fatal(err)
	}
	if st.Torn == nil {
		t.Fatal("前置：应检测到半记录")
	}
	if err := TruncateJournal(path, st.GoodLen); err != nil {
		t.Fatal(err)
	}
	after, err := LoadJournal(path)
	if err != nil {
		t.Fatal(err)
	}
	if after.Torn != nil || len(after.Records) != 1 || after.Size != st.GoodLen {
		t.Fatalf("截断后日志应为干净的一致前缀：%+v", after)
	}
}

func TestSafeName(t *testing.T) {
	bad := []string{"", "../x", "a/b", `a\b`, "..", "a\x00b", "x\ny"}
	for _, n := range bad {
		if SafeName(n) == nil {
			t.Fatalf("名字 %q 应被拒绝", n)
		}
	}
	good := []string{"a.sst", "level-000.sst", "中文文件.sst", ".hidden", "x-y_z.1"}
	for _, n := range good {
		if err := SafeName(n); err != nil {
			t.Fatalf("名字 %q 应合法：%v", n, err)
		}
	}
}

func TestEncodePayloadRejectsBadRecord(t *testing.T) {
	if _, err := EncodeFrame(Record{Seq: 0, Op: OpAdd, Name: "x"}); err == nil {
		t.Fatal("Seq<=0 应报错")
	}
	if _, err := EncodeFrame(Record{Seq: 1, Op: 99, Name: "x"}); err == nil {
		t.Fatal("非法 Op 应报错")
	}
	if _, err := EncodeFrame(Record{Seq: 1, Op: OpAdd, Name: "../x"}); err == nil {
		t.Fatal("穿越文件名应报错")
	}
}

// 手工构造一个长度字段撒谎的帧，验证不会越界切片。
func TestScanLyingLengthNoPanic(t *testing.T) {
	var fr [12]byte
	copy(fr[0:4], FrameMagic)
	binary.LittleEndian.PutUint32(fr[4:8], 0xffffffff)
	binary.LittleEndian.PutUint32(fr[8:12], crc32.ChecksumIEEE(nil))
	st := ScanJournal(fr[:])
	if st.Torn == nil || st.Torn.Reason != "short-payload" {
		t.Fatalf("撒谎长度应判定为 short-payload：%+v", st.Torn)
	}
}
