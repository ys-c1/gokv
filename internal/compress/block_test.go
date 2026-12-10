package compress

import (
	"bytes"
	"errors"
	"math/rand"
	"testing"
)

func TestCodecsRoundTrip(t *testing.T) {
	rng := rand.New(rand.NewSource(11))
	corpus := [][]byte{
		nil,
		[]byte(""),
		[]byte("hello compress world"),
		bytes.Repeat([]byte("abcdefgh-"), 64),
		make([]byte, 10000),
	}
	rnd := make([]byte, 5000)
	_, _ = rng.Read(rnd)
	corpus = append(corpus, rnd)

	for _, id := range []CodecID{CodecNone, CodecFlate, CodecLZ4} {
		c, err := CodecByID(id)
		if err != nil {
			t.Fatal(err)
		}
		for i, raw := range corpus {
			enc, err := c.Encode(raw)
			if err != nil {
				t.Fatalf("%s case %d encode: %v", c.Name(), i, err)
			}
			dec, err := c.Decode(enc, len(raw))
			if err != nil {
				t.Fatalf("%s case %d decode: %v", c.Name(), i, err)
			}
			if !bytes.Equal(dec, raw) {
				t.Fatalf("%s case %d round trip mismatch", c.Name(), i)
			}
		}
	}
}

func TestCodecUnknownID(t *testing.T) {
	if _, err := CodecByID(CodecID(99)); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("未知 codec 应返回 ErrCorrupt，got %v", err)
	}
}

func TestBlockFrameRoundTripAndCRC(t *testing.T) {
	raw := []byte("record-frame-batch-" + string(bytes.Repeat([]byte{'x'}, 200)))
	for _, id := range []CodecID{CodecNone, CodecFlate, CodecLZ4} {
		c, _ := CodecByID(id)
		frame, err := EncodeBlock(c, raw)
		if err != nil {
			t.Fatal(err)
		}
		b, err := DecodeBlock(frame)
		if err != nil {
			t.Fatalf("codec %d decode: %v", id, err)
		}
		if b.Codec != id || b.RawLen != len(raw) || !bytes.Equal(b.Raw, raw) {
			t.Fatalf("codec %d 块内容不符", id)
		}

		// 翻转载荷字节 → CRC 必须拦住。
		bad := append([]byte(nil), frame...)
		bad[len(bad)-1] ^= 0x01
		if _, err := DecodeBlock(bad); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("codec %d 载荷翻位应报 ErrCorrupt，got %v", id, err)
		}
		// 翻转帧头里的 codec 编号 → CRC 覆盖帧头，必须拦住。
		badHead := append([]byte(nil), frame...)
		badHead[5] ^= 0xFF
		if _, err := DecodeBlock(badHead); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("codec %d 帧头翻位应报 ErrCorrupt，got %v", id, err)
		}
		// 截断。
		if _, err := DecodeBlock(frame[:len(frame)-3]); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("codec %d 截断应报 ErrCorrupt，got %v", id, err)
		}
	}

	// 坏 magic。
	frame, _ := EncodeBlock(registry[CodecLZ4], raw)
	frame[0] = 'X'
	if _, err := DecodeBlock(frame); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("坏 magic 应报错，got %v", err)
	}
}

func TestAutoPolicySelection(t *testing.T) {
	// 高熵块：Auto 应探测后直通 None。
	rng := rand.New(rand.NewSource(3))
	randomBlock := make([]byte, 4096)
	_, _ = rng.Read(randomBlock)
	frame, used, fallback, err := EncodeBlockAuto(PolicyAuto, randomBlock)
	if err != nil {
		t.Fatal(err)
	}
	if !fallback || used != CodecNone {
		t.Fatalf("随机块应直通 None：used=%d fallback=%v", used, fallback)
	}
	b, err := DecodeBlock(frame)
	if err != nil || !bytes.Equal(b.Raw, randomBlock) {
		t.Fatalf("直通块读回失败：%v", err)
	}

	// 高重复块：Auto 应选 LZ4 且显著缩小。
	compressible := bytes.Repeat([]byte("evt-key-000001|type=click|ts=1700000000|"), 120)
	frame, used, fallback, err = EncodeBlockAuto(PolicyAuto, compressible)
	if err != nil {
		t.Fatal(err)
	}
	if fallback || used != CodecLZ4 {
		t.Fatalf("可压缩块应使用 LZ4：used=%d fallback=%v", used, fallback)
	}
	if len(frame) >= len(compressible) {
		t.Fatalf("可压缩块未缩小：frame=%d raw=%d", len(frame), len(compressible))
	}
	b, err = DecodeBlock(frame)
	if err != nil || !bytes.Equal(b.Raw, compressible) {
		t.Fatalf("压缩块读回失败：%v", err)
	}

	// 显式策略。
	for _, p := range []Policy{PolicyNone, PolicyLZ4, PolicyFlate} {
		frame, used, _, err := EncodeBlockAuto(p, compressible)
		if err != nil {
			t.Fatalf("policy %d: %v", p, err)
		}
		b, err := DecodeBlock(frame)
		if err != nil || !bytes.Equal(b.Raw, compressible) || b.Codec != map[Policy]CodecID{
			PolicyNone: CodecNone, PolicyLZ4: CodecLZ4, PolicyFlate: CodecFlate,
		}[p] {
			t.Fatalf("policy %d 往返失败 used=%d", p, used)
		}
	}
}

func TestRecordFraming(t *testing.T) {
	records := [][2][]byte{
		{[]byte("k1"), []byte("v1")},
		{[]byte("evt-00000001"), bytes.Repeat([]byte{'z'}, 300)},
		{[]byte(""), []byte("empty key not allowed by pipeline but framing supports")},
	}
	var block []byte
	for _, r := range records {
		block = AppendRecordFrame(block, r[0], r[1])
	}
	got := 0
	err := ForEachRecord(block, func(key, value []byte) error {
		if !bytes.Equal(key, records[got][0]) || !bytes.Equal(value, records[got][1]) {
			t.Fatalf("record %d 不符", got)
		}
		got++
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if got != len(records) {
		t.Fatalf("只解析出 %d 条", got)
	}

	// 畸形帧：key 长度宣称 10 但后面只有 2 字节。
	truncated := []byte{10, 0, 0, 0, 'a', 'b'}
	if err := ForEachRecord(truncated, func([]byte, []byte) error { return nil }); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("畸形记录帧应报错，got %v", err)
	}
}
