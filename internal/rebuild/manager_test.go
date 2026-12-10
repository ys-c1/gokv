package rebuild

import (
	"errors"
	"sync"
	"testing"
)

// TestAcceptance_ConcurrentRebuildCounts 验证并发重建时计数精确：
// 大量合法 + 非法提交混合，Wait 后 Started/Succeeded/Failed/InFlight
// 必须与实际结果一一对应，且每个成功结果都通过 CRC 校验。
func TestAcceptance_ConcurrentRebuildCounts(t *testing.T) {
	const groups = 4
	gs := make([]*Group, groups)
	for gi := 0; gi < groups; gi++ {
		g, err := Encode(makeBlocks(4, 4096, byte(gi+1)))
		if err != nil {
			t.Fatal(err)
		}
		gs[gi] = g
	}

	m := NewManager()
	const validPerGroup = 32
	const invalid = 16
	type job struct {
		g    *Group
		miss int
		ok   bool
	}
	var jobs []job
	for i := 0; i < groups*validPerGroup; i++ {
		jobs = append(jobs, job{g: gs[i%groups], miss: i % 4, ok: true})
	}
	for i := 0; i < invalid; i++ {
		jobs = append(jobs, job{g: gs[i%groups], miss: 99, ok: false})
	}

	chs := make([]<-chan Result, len(jobs))
	for i, j := range jobs {
		chs[i] = m.Submit(j.g, j.miss)
	}
	m.Wait()

	c := m.Counters()
	wantStarted := int64(len(jobs))
	wantSucceeded := int64(groups * validPerGroup)
	wantFailed := int64(invalid)
	if c.Started != wantStarted {
		t.Errorf("Started=%d want %d", c.Started, wantStarted)
	}
	if c.Succeeded != wantSucceeded {
		t.Errorf("Succeeded=%d want %d", c.Succeeded, wantSucceeded)
	}
	if c.Failed != wantFailed {
		t.Errorf("Failed=%d want %d", c.Failed, wantFailed)
	}
	if c.InFlight != 0 {
		t.Errorf("Wait 后 InFlight=%d want 0", c.InFlight)
	}
	if c.Succeeded+c.Failed != c.Started {
		t.Errorf("计数不守恒：%d+%d != %d", c.Succeeded, c.Failed, c.Started)
	}

	for i, ch := range chs {
		r := <-ch
		j := jobs[i]
		if j.ok {
			if r.Err != nil {
				t.Fatalf("合法任务 %d 意外失败：%v", i, r.Err)
			}
			if !VerifyBlock(r.Block) {
				t.Fatalf("任务 %d 结果 CRC 校验失败", i)
			}
			wantSum := j.g.Checksum[j.miss]
			if r.Block.Sum != wantSum {
				t.Fatalf("任务 %d CRC=%08x want %08x", i, r.Block.Sum, wantSum)
			}
		} else {
			if r.Err == nil {
				t.Fatalf("非法任务 %d 应返回错误", i)
			}
			if !errors.Is(r.Err, ErrBadIndex) {
				t.Fatalf("非法任务 %d 应是 ErrBadIndex， got %v", i, r.Err)
			}
		}
	}
}

// TestConcurrentSameStripeSameBlock 让多个 goroutine 同时重建同一条带
// 的同一个块：Group 只读、输出各自独立，结果必须全部正确且计数精确。
func TestConcurrentSameStripeSameBlock(t *testing.T) {
	g, err := Encode(makeBlocks(4, 8192, 0xAB))
	if err != nil {
		t.Fatal(err)
	}
	want := append([]byte(nil), g.Data[1]...) // Encode 保存的原始块副本
	m := NewManager()
	const n = 64
	chs := make([]<-chan Result, n)
	for i := 0; i < n; i++ {
		chs[i] = m.Submit(g, 1)
	}
	m.Wait()
	c := m.Counters()
	if c.Started != n || c.Succeeded != n || c.Failed != 0 || c.InFlight != 0 {
		t.Fatalf("同带并发计数错误：%+v", c)
	}
	for i, ch := range chs {
		r := <-ch
		if r.Err != nil {
			t.Fatalf("并发重建 %d 失败：%v", i, r.Err)
		}
		if string(r.Block.Data) != string(want) {
			t.Fatalf("并发重建 %d 内容与原始不一致", i)
		}
	}
}

// TestManagerConcurrentSubmit 与上面的 Submit 自身并发不同：调用方多
// goroutine 同时提交，原子计数不得丢失或重复。
func TestManagerConcurrentSubmit(t *testing.T) {
	g, _ := Encode(makeBlocks(2, 128, 2))
	m := NewManager()
	var wg sync.WaitGroup
	const goroutines = 32
	const per = 25
	for k := 0; k < goroutines; k++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < per; i++ {
				_ = m.Submit(g, i%2)
			}
		}()
	}
	wg.Wait()
	m.Wait()
	c := m.Counters()
	want := int64(goroutines * per)
	if c.Started != want || c.Succeeded != want || c.Failed != 0 || c.InFlight != 0 {
		t.Fatalf("并发提交计数错误：%+v want Started/Succeeded=%d", c, want)
	}
}
