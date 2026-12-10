package walreplay

import (
	"os"
	"path/filepath"
	"testing"

	"gokv/internal/model"
)

// BenchmarkReplay 度量密集日志的重放吞吐与每次操作分配。
// 期望 allocs/op 不随帧数增长（流式、有界内存）。
func BenchmarkReplay(b *testing.B) {
	for _, n := range []int{1000, 100000} {
		p := filepath.Join(b.TempDir(), "bench.wal")
		w, err := Create(p)
		if err != nil {
			b.Fatal(err)
		}
		for i := 0; i < n; i++ {
			e := model.Entry{Key: "key" + itoa(i), Value: []byte("value" + itoa(i))}
			if err := w.Append(EncodeEntry(e)); err != nil {
				b.Fatal(err)
			}
		}
		if err := w.Sync(); err != nil {
			b.Fatal(err)
		}
		if err := w.Close(); err != nil {
			b.Fatal(err)
		}
		info, _ := os.Stat(p)
		b.Run(itoa(n), func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(info.Size())
			for i := 0; i < b.N; i++ {
				var got int
				st, err := Replay(p, func([]byte) error { got++; return nil })
				if err != nil || st.Frames != n || got != n {
					b.Fatalf("重放不一致：frames=%d got=%d err=%v", st.Frames, got, err)
				}
			}
		})
	}
}
