package stats

import (
	"math"
	"sync"
	"testing"

	"gokv/internal/ioaccount"
)

func TestAmplification(t *testing.T) {
	s := &Stats{}
	s.AddUser(100)
	s.AddDiskWrite(300)
	s.AddDiskRead(50)
	s.AddOp(true)
	s.AddOp(true)
	if got := s.WriteAmplification(); got != 3 {
		t.Fatalf("写放大应为 3：%v", got)
	}
	if got := s.ReadAmplification(); got != 25 {
		t.Fatalf("读放大应为 25：%v", got)
	}
	empty := &Stats{}
	if empty.WriteAmplification() != 0 || empty.ReadAmplification() != 0 {
		t.Fatal("空统计应返回 0")
	}
}

func TestAddReadWriteConsistent(t *testing.T) {
	s := &Stats{}
	s.AddWrite(100, 470)
	s.AddRead(340)
	snap := s.Snap()
	if snap.UserBytes != 100 || snap.DiskWriteBytes != 470 || snap.WriteOps != 1 {
		t.Fatalf("写快照不对：%+v", snap)
	}
	if snap.DiskReadBytes != 340 || snap.ReadOps != 1 {
		t.Fatalf("读快照不对：%+v", snap)
	}
	if got := s.WriteAmplification(); math.Abs(got-4.7) > 1e-9 {
		t.Fatalf("写放大应为 4.7：%v", got)
	}
	if got := s.ReadAmplification(); math.Abs(got-340) > 1e-9 {
		t.Fatalf("读放大应为 340：%v", got)
	}
}

func TestConcurrentStatsComplete(t *testing.T) {
	s := &Stats{}
	const goroutines, per = 16, 4000
	var wg sync.WaitGroup
	wg.Add(goroutines)
	for i := 0; i < goroutines; i++ {
		go func() {
			defer wg.Done()
			for j := 0; j < per; j++ {
				s.AddWrite(4, 8)
			}
		}()
	}
	wg.Wait()
	want := ioaccount.Snap{
		UserBytes:      int64(4 * per * goroutines),
		DiskWriteBytes: int64(8 * per * goroutines),
		WriteOps:       int64(per * goroutines),
	}
	if got := s.Snap(); got != want {
		t.Fatalf("并发写统计不对：\n got %+v\nwant %+v", got, want)
	}
}

func TestMonotonicAndNoWrap(t *testing.T) {
	s := &Stats{}
	prev := s.Snap()
	for i := 0; i < 100; i++ {
		s.AddUser(1)
		s.AddDiskWrite(2)
		cur := s.Snap()
		if !ioaccount.Covers(prev, cur) {
			t.Fatalf("快照倒退：%+v -> %+v", prev, cur)
		}
		prev = cur
	}
	// 接近边界处继续累加必须饱和，不能回绕成负数。
	s.AddUser(math.MaxInt64)
	s.AddUser(math.MaxInt64)
	if got := s.Snap().UserBytes; got != math.MaxInt64 {
		t.Fatalf("应饱和为 MaxInt64：%d", got)
	}
	if !s.Saturated() {
		t.Fatal("应报告饱和")
	}
}

func TestNegativeAndZeroIgnored(t *testing.T) {
	s := &Stats{}
	s.AddUser(-5)
	s.AddDiskWrite(-5)
	s.AddDiskRead(-5)
	s.AddWrite(-1, 5)
	if got := s.Snap(); got != (ioaccount.Snap{}) {
		t.Fatalf("负值/零值不应改动计数：%+v", got)
	}
}
