package compress

import (
	"bytes"
	"fmt"
	"math/rand"
	"testing"
)

// 基准使用与验收程序同构的负载：结构化短记录帧块。
func benchBlock(size int, seed int64, random bool) []byte {
	rng := rand.New(rand.NewSource(seed))
	raw := make([]byte, size)
	if random {
		_, _ = rng.Read(raw)
		return raw
	}
	piece := []byte("evt-00000123|user=u-8842|type=click|ts=1700000000|payload=")
	for i := range raw {
		if i%len(piece) == 0 {
			copy(raw[i:], piece)
		} else {
			raw[i] = piece[i%len(piece)]
		}
	}
	return raw
}

func BenchmarkLZ4Encode_4K_Compressible(b *testing.B) {
	src := benchBlock(4096, 1, false)
	c := lz4Codec{}
	b.SetBytes(int64(len(src)))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := c.Encode(src); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkLZ4Encode_4K_Random(b *testing.B) {
	src := benchBlock(4096, 2, true)
	c := lz4Codec{}
	b.SetBytes(int64(len(src)))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := c.Encode(src); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkFlateSpeedEncode_4K(b *testing.B) {
	src := benchBlock(4096, 1, false)
	c := newFlateCodec()
	b.SetBytes(int64(len(src)))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := c.Encode(src); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkLegacyPerRecord 复现修复前路径：每条 220B 记录单独 gzip level9
// 并新建 writer/buffer。这是题面 58μs/条、CPU 92% 的对照基准。
func BenchmarkLegacyPerRecord_220B(b *testing.B) {
	rec := bytes.Repeat([]byte(`{"event":"click","user_id":8842,"ts":1700000000,"path":"/api/v1/items/`), 4)
	rec = rec[:220]
	l := NewLegacyCompressor()
	b.SetBytes(int64(len(rec)))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := l.CompressRecord(rec); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkPipelineWrite_Auto(b *testing.B) {
	p := NewPipeline(Options{BlockTarget: 4096, Shards: 8, Policy: PolicyAuto, Sink: discardSink{}})
	key := []byte("evt-00000001")
	val := benchBlock(220, 5, false)
	b.SetBytes(int64(len(key) + len(val)))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := p.Write(key, val); err != nil {
			b.Fatal(err)
		}
	}
	_ = p.Close()
}

func BenchmarkPipelineWrite_Auto_Parallel(b *testing.B) {
	p := NewPipeline(Options{BlockTarget: 4096, Shards: 16, Policy: PolicyAuto, Sink: discardSink{}})
	val := benchBlock(220, 5, false)
	b.SetBytes(int64(len(val) + 12))
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			key := []byte(fmt.Sprintf("evt-%08d", i%100000))
			i++
			if err := p.Write(key, val); err != nil {
				b.Fatal(err)
			}
		}
	})
	_ = p.Close()
}
