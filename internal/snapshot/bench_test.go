package snapshot

import (
	"fmt"
	"testing"
)

// BenchmarkSnapshotCreate 测量快照创建+释放的开销（O(1) 位点登记）。
func BenchmarkSnapshotCreate(b *testing.B) {
	s := NewStore()
	for i := 0; i < 2000; i++ {
		_, _ = s.Put(fmt.Sprintf("k-%05d", i), []byte("v"))
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		v, err := s.Snapshot()
		if err != nil {
			b.Fatal(err)
		}
		if err := v.Release(); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkViewGet 测量固定视图上的点查（二分版本链 + 复制值）。
func BenchmarkViewGet(b *testing.B) {
	s := NewStore()
	for i := 0; i < 2000; i++ {
		_, _ = s.Put(fmt.Sprintf("k-%05d", i), []byte("value-bytes"))
	}
	v, err := s.Snapshot()
	if err != nil {
		b.Fatal(err)
	}
	defer v.Release()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_, _ = v.Get(fmt.Sprintf("k-%05d", i%2000))
	}
}

// BenchmarkConcurrentWritesAndSnapshot 模拟持续写入下的快照创建竞争。
func BenchmarkConcurrentWritesAndSnapshot(b *testing.B) {
	s := NewStore()
	for i := 0; i < 1000; i++ {
		_, _ = s.Put(fmt.Sprintf("k-%05d", i), []byte("v"))
	}
	stop := make(chan struct{})
	go func() {
		n := 0
		for {
			select {
			case <-stop:
				return
			default:
				n++
				_, _ = s.Put(fmt.Sprintf("hot-%03d", n%64), []byte("x"))
			}
		}
	}()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		v, err := s.Snapshot()
		if err != nil {
			b.Fatal(err)
		}
		_ = v.Release()
	}
	close(stop)
}
