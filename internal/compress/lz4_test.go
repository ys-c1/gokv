package compress

import (
	"bytes"
	"math/rand"
	"testing"
)

// TestLZ4KnownVectors 用固定答案钉住编码器的线格式，
// 这些字节与 liblz4 1.10 对同样输入的产物一致（开发期用 liblz4
// 交叉验证过全部随机语料；这里只保留不依赖外部工具的向量）。
func TestLZ4KnownVectors(t *testing.T) {
	c := lz4Codec{}

	// 8 个相同字节：不足 MFLIMIT 搜索范围，规范编码器直接写 8 个字面量。
	enc, err := c.Encode(bytes.Repeat([]byte{'a'}, 8))
	if err != nil {
		t.Fatal(err)
	}
	want := []byte{0x80, 'a', 'a', 'a', 'a', 'a', 'a', 'a', 'a'}
	if !bytes.Equal(enc, want) {
		t.Fatalf("8a 编码不符：got %v want %v", enc, want)
	}

	// 800 个 a：1 个字面量 + offset=1 的长匹配（794）+ 末尾 5 个字面量。
	enc, err = c.Encode(bytes.Repeat([]byte{'a'}, 800))
	if err != nil {
		t.Fatal(err)
	}
	want = []byte{
		0x1F, 'a', 0x01, 0x00,
		0xFF, 0xFF, 0xFF, 0x0A,
		0x50, 'a', 'a', 'a', 'a', 'a',
	}
	if !bytes.Equal(enc, want) {
		t.Fatalf("800a 编码不符：got %v want %v", enc, want)
	}
}

func TestLZ4RoundTripCorpus(t *testing.T) {
	c := lz4Codec{}
	rng := rand.New(rand.NewSource(7))
	patterns := [][]byte{
		nil,
		{},
		[]byte("a"),
		bytes.Repeat([]byte{'a'}, 5),
		bytes.Repeat([]byte{'a'}, 12),
		bytes.Repeat([]byte{'a'}, 100),
		bytes.Repeat([]byte("the quick brown fox. "), 50),
		bytes.Repeat([]byte{0}, 70000), // 超过 64KiB 偏移表场景（单偏移仍为 1）
	}
	for _, p := range patterns {
		enc, err := c.Encode(p)
		if err != nil {
			t.Fatalf("encode %d bytes: %v", len(p), err)
		}
		dec, err := c.Decode(enc, len(p))
		if err != nil {
			t.Fatalf("decode %d bytes (enc %d): %v", len(p), len(enc), err)
		}
		if !bytes.Equal(dec, p) {
			t.Fatalf("round trip mismatch for %d-byte pattern", len(p))
		}
	}

	// 随机与混合语料，多个尺寸。
	for _, size := range []int{1, 2, 3, 4, 5, 11, 12, 13, 63, 64, 255, 256, 4096, 10000} {
		raw := make([]byte, size)
		_, _ = rng.Read(raw)
		enc, err := c.Encode(raw)
		if err != nil {
			t.Fatal(err)
		}
		dec, err := c.Decode(enc, size)
		if err != nil {
			t.Fatalf("random size=%d: %v", size, err)
		}
		if !bytes.Equal(dec, raw) {
			t.Fatalf("random round trip mismatch size=%d", size)
		}
	}
}

func TestLZ4DecoderRejectsCorruption(t *testing.T) {
	c := lz4Codec{}
	raw := bytes.Repeat([]byte("compressible-record-payload-0123456789"), 40)
	enc, err := c.Encode(raw)
	if err != nil {
		t.Fatal(err)
	}

	// 截断。
	if _, err := c.Decode(enc[:len(enc)-1], len(raw)); err == nil {
		t.Fatal("截断的 LZ4 流应当报错")
	}
	// 翻位：codec 层可能报结构错，也可能解出长度正确但内容错误；
	// 完整性由块帧 CRC 兜底（见 block_test）。这里要求两者至少其一被发现。
	bad := append([]byte(nil), enc...)
	bad[len(bad)/2] ^= 0xFF
	dec, err := c.Decode(bad, len(raw))
	if err == nil && bytes.Equal(dec, raw) {
		t.Fatal("翻转字节后竟完整还原，校验缺失")
	}
	// 宣称长度不对。
	if _, err := c.Decode(enc, len(raw)+1); err == nil {
		t.Fatal("rawLen 不符应当报错")
	}
	// 非法 offset=0 的手工流：token=0x00 后直接给 offset 0。
	malformed := []byte{0x10, 'x', 0x00, 0x00} // 1 literal 'x', offset 0
	if _, err := c.Decode(malformed, 4); err == nil {
		t.Fatal("offset=0 必须报错")
	}
}

func TestLZ4Bound(t *testing.T) {
	for _, n := range []int{0, 1, 100, 1 << 16, 1 << 20} {
		b := LZ4Bound(n)
		if b < n+16 {
			t.Fatalf("bound(%d)=%d 太小", n, b)
		}
	}
}
