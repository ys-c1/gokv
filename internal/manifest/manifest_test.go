package manifest

import (
	"encoding/binary"
	"hash/crc32"
	"os"
	"path/filepath"
	"testing"
)

func sampleEdits() []Edit {
	return []Edit{
		{Kind: KindFlush, Flush: &FileEdit{ID: 1, Level: 0, Path: "1.sst", MinKey: "a", MaxKey: "z", Records: 3, Bytes: 100, MaxSeq: 3}},
		{Kind: KindCompact, Inputs: []uint64{1}, Outputs: []FileEdit{{ID: 2, Level: 1, Path: "2.sst", Records: 3, Bytes: 90, MaxSeq: 3}}},
	}
}

func TestAppendReplay(t *testing.T) {
	p := filepath.Join(t.TempDir(), "MANIFEST")
	l, err := Open(p)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range sampleEdits() {
		if err := l.Append(e); err != nil {
			t.Fatal(err)
		}
	}
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	l2, err := Open(p)
	if err != nil {
		t.Fatal(err)
	}
	defer l2.Close()
	got, err := l2.Replay()
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 || got[0].Flush.ID != 1 || got[1].Outputs[0].ID != 2 {
		t.Fatalf("重放编辑不对: %+v", got)
	}
}

// 末尾撕裂帧（声明长度大于实际剩余）必须被静默截断。
func TestTornTailTolerated(t *testing.T) {
	p := filepath.Join(t.TempDir(), "MANIFEST")
	l, err := Open(p)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range sampleEdits() {
		if err := l.Append(e); err != nil {
			t.Fatal(err)
		}
	}
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	raw, _ := os.ReadFile(p)
	// 写一个声明 100 字节载荷、却只有 3 字节的帧头+残体。
	var hdr [8]byte
	binary.LittleEndian.PutUint32(hdr[0:4], 100)
	binary.LittleEndian.PutUint32(hdr[4:8], 0xdeadbeef)
	raw = append(raw, hdr[:]...)
	raw = append(raw, []byte{1, 2, 3}...)
	if err := os.WriteFile(p, raw, 0o644); err != nil {
		t.Fatal(err)
	}
	l3, _ := Open(p)
	defer l3.Close()
	got, err := l3.Replay()
	if err != nil {
		t.Fatalf("撕裂尾部应被容忍: %v", err)
	}
	if len(got) != 2 {
		t.Fatalf("撕裂后应仍有 2 条合法编辑，got %d", len(got))
	}
}

// 完整帧但 CRC 错误必须报损坏。
func TestBadCRCRejected(t *testing.T) {
	p := filepath.Join(t.TempDir(), "MANIFEST")
	l, err := Open(p)
	if err != nil {
		t.Fatal(err)
	}
	if err := l.Append(sampleEdits()[0]); err != nil {
		t.Fatal(err)
	}
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	raw, _ := os.ReadFile(p)
	body := []byte(`{"kind":"flush"}`)
	var hdr [8]byte
	binary.LittleEndian.PutUint32(hdr[0:4], uint32(len(body)))
	binary.LittleEndian.PutUint32(hdr[4:8], crc32.ChecksumIEEE(body)^0xff) // 错误 CRC
	raw = append(raw, hdr[:]...)
	raw = append(raw, body...)
	if err := os.WriteFile(p, raw, 0o644); err != nil {
		t.Fatal(err)
	}
	l4, _ := Open(p)
	defer l4.Close()
	if _, err := l4.Replay(); err == nil {
		t.Fatal("CRC 错误的完整帧应返回损坏")
	}
}
