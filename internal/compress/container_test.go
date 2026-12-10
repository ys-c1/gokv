package compress

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestContainerFileRoundTrip(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "data.cmp")

	sink, err := NewFileSink(path)
	if err != nil {
		t.Fatal(err)
	}
	p := NewPipeline(Options{BlockTarget: 512, Shards: 3, Policy: PolicyAuto, Sink: sink})
	want := make(map[string][]byte)
	for i := 0; i < 300; i++ {
		k := []byte(filepath.Join("dir", "key", string(rune('a'+i%26)), padID(i)))
		v := bytes.Repeat([]byte("container-value-"), i%20+1)
		want[string(k)] = append([]byte(nil), v...)
		if err := p.Write(k, v); err != nil {
			t.Fatal(err)
		}
	}
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}

	r, err := OpenContainer(path)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	blocks, records := 0, 0
	got := make(map[string][]byte)
	blocks, records, err = r.ForEachRecord(func(key, value []byte) error {
		got[string(key)] = append([]byte(nil), value...)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if blocks == 0 || records != len(want) {
		t.Fatalf("blocks=%d records=%d want=%d", blocks, records, len(want))
	}
	for k, v := range want {
		if !bytes.Equal(got[k], v) {
			t.Fatalf("container key %q 不一致", k)
		}
	}

	// 文件确实非空且以容器魔数开头。
	head := make([]byte, len(ContainerMagic))
	f, _ := os.Open(path)
	_, _ = f.Read(head)
	f.Close()
	if string(head) != ContainerMagic {
		t.Fatalf("容器头错误：%q", head)
	}
}

func TestContainerRejectsCorruption(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "bad.cmp")
	sink, err := NewFileSink(path)
	if err != nil {
		t.Fatal(err)
	}
	p := NewPipeline(Options{BlockTarget: 256, Shards: 1, Policy: PolicyLZ4, Sink: sink})
	for i := 0; i < 50; i++ {
		if err := p.Write([]byte("k"), bytes.Repeat([]byte("x"), 100)); err != nil {
			t.Fatal(err)
		}
	}
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}

	// 追加垃圾并破坏一个帧的 CRC：读应明确报错而不是给出错误内容。
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	raw[len(raw)-1] ^= 0xFF
	if err := os.WriteFile(path, raw, 0o644); err != nil {
		t.Fatal(err)
	}
	r, err := OpenContainer(path)
	if err != nil {
		t.Fatal(err) // 容器头没坏
	}
	defer r.Close()
	_, _, err = r.ForEachRecord(func([]byte, []byte) error { return nil })
	if !errors.Is(err, ErrCorrupt) {
		t.Fatalf("损坏容器应返回 ErrCorrupt，got %v", err)
	}

	// 坏容器头。
	badPath := filepath.Join(dir, "magic.cmp")
	if err := os.WriteFile(badPath, []byte("NOTMAGIC1xxxx"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := OpenContainer(badPath); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("坏魔数应报错，got %v", err)
	}
}

func padID(i int) string {
	const digits = "0123456789"
	out := make([]byte, 6)
	for j := 5; j >= 0; j-- {
		out[j] = digits[i%10]
		i /= 10
	}
	return string(out)
}
