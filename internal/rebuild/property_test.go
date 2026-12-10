package rebuild

import (
	"bytes"
	"context"
	"math/rand"
	"testing"
)

// TestRandomLengthAndArityRoundTrip 用固定种子的随机条带（块数 1..6、
// 长度 0..120KiB 并刻意穿插字/扇区/分块边界附近值）验证：任意长度与
// 块数下，快速路径、逐字节参照与流式小分块重建都与原始块逐字节一致，
// 且 Restore 返回的完整组全部通过 CRC。
func TestRandomLengthAndArityRoundTrip(t *testing.T) {
	rng := rand.New(rand.NewSource(20261211))
	chunks := []int{1, 2, 3, 7, 8, 63, 64, 65, 4095, 4096, 4097, DefaultChunkSize}
	boundary := []int{0, 1, 7, 8, 9, 4095, 4096, 4097, 65535, 65536, 65537}

	for iter := 0; iter < 120; iter++ {
		n := 1 + rng.Intn(6)
		size := rng.Intn(120 << 10)
		if rng.Intn(3) == 0 {
			size = boundary[rng.Intn(len(boundary))]
		}
		miss := rng.Intn(n)
		seed := uint64(0x9e3779b9) + uint64(iter)*0x100000001b3

		originals := make([][]byte, n)
		for i := 0; i < n; i++ {
			originals[i] = PatternBytes(i, size, seed)
		}
		g, err := Encode(originals)
		if err != nil {
			t.Fatalf("iter=%d Encode n=%d size=%d: %v", iter, n, size, err)
		}

		got, err := g.Rebuild(miss)
		if err != nil {
			t.Fatalf("iter=%d Rebuild miss=%d: %v", iter, miss, err)
		}
		if !bytes.Equal(got, originals[miss]) {
			t.Fatalf("iter=%d fast mismatch n=%d size=%d miss=%d", iter, n, size, miss)
		}
		slow, err := SlowRebuild(g, miss)
		if err != nil {
			t.Fatalf("iter=%d SlowRebuild: %v", iter, err)
		}
		if !bytes.Equal(slow, originals[miss]) {
			t.Fatalf("iter=%d slow mismatch", iter)
		}
		b, err := g.RebuildVerified(miss)
		if err != nil || !VerifyBlock(b) {
			t.Fatalf("iter=%d verified rebuild err=%v verify=%v", iter, err, VerifyBlock(b))
		}

		restored, err := g.Restore(miss)
		if err != nil {
			t.Fatalf("iter=%d Restore: %v", iter, err)
		}
		for i := 0; i < n; i++ {
			if !bytes.Equal(restored[i], originals[i]) {
				t.Fatalf("iter=%d restored block %d mismatch", iter, i)
			}
		}

		chunk := chunks[rng.Intn(len(chunks))]
		src := NewPatternStripe(n, int64(size), seed)
		var out bytes.Buffer
		sum, written, err := StreamRebuild(context.Background(), src, miss, n, int64(size), &out, chunk)
		if err != nil {
			t.Fatalf("iter=%d StreamRebuild chunk=%d: %v", iter, chunk, err)
		}
		if written != int64(size) || !bytes.Equal(out.Bytes(), originals[miss]) {
			t.Fatalf("iter=%d stream mismatch chunk=%d written=%d size=%d", iter, chunk, written, size)
		}
		if sum != g.Checksum[miss] {
			t.Fatalf("iter=%d stream crc=%08x want=%08x", iter, sum, g.Checksum[miss])
		}
	}
}
