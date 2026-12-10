package expire

import (
	"fmt"
	"testing"
)

// BenchmarkGetLive 测量未过期键的读延迟，约束为不超过 8ms。
func BenchmarkGetLive(b *testing.B) {
	s, _ := newTestStore(b, DefaultConfig())
	for i := 0; i < 10_000; i++ {
		if err := s.Put(fmt.Sprintf("k%05d", i), []byte("value")); err != nil {
			b.Fatal(err)
		}
	}
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			if _, err := s.Get(fmt.Sprintf("k%05d", i%10_000)); err != nil {
				b.Fatal(err)
			}
			i++
		}
	})
}

// BenchmarkGetExpired 测量过期键的读路径开销（判过期 + 计数）。
func BenchmarkGetExpired(b *testing.B) {
	s, c := newTestStore(b, DefaultConfig())
	for i := 0; i < 10_000; i++ {
		_ = s.Put(fmt.Sprintf("k%05d", i), []byte("value"))
	}
	c.t += 60_001 // 全部到期但未被物理清扫
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			if _, err := s.Get(fmt.Sprintf("k%05d", i%10_000)); err == nil {
				b.Fatal("过期键必须返回 ErrNotFound")
			}
			i++
		}
	})
}

// BenchmarkSweep 测量一轮全量清扫的均摊成本。
func BenchmarkSweep(b *testing.B) {
	for n := 0; n < b.N; n++ {
		b.StopTimer()
		s, c := newTestStore(b, DefaultConfig())
		for i := 0; i < 10_000; i++ {
			_ = s.Put(fmt.Sprintf("k%05d", i), []byte("value"))
		}
		c.t += 60_000 + 5_001
		b.StartTimer()
		if _, err := s.Sweep(); err != nil {
			b.Fatal(err)
		}
	}
}
