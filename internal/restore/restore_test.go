package restore

import (
	"bytes"
	"fmt"
	"runtime"
	"sync"
	"testing"
	"time"
)

// 构造一条链：LSN 100 全量 + 40 个增量点，并返回源端最终状态。
func incidentChain() ([]Point, map[string][]byte) {
	src := make(map[string][]byte)
	points := make([]Point, 0, 41)
	full := Point{LSN: 100, Full: true, Bytes: 10 << 30}
	for i := 0; i < 100; i++ {
		k := fmt.Sprintf("k%04d", i)
		v := []byte(fmt.Sprintf("v0-%04d", i))
		full.Records = append(full.Records, Record{Key: k, Value: v})
		src[k] = v
	}
	points = append(points, full)
	for i := 0; i < 40; i++ {
		p := Point{LSN: 200 + i, Bytes: 256 << 20} // 合计约 20GB
		for j := 0; j < 10; j++ {
			k := fmt.Sprintf("k%04d", (i*10+j)%100)
			v := []byte(fmt.Sprintf("v%d-%04d", i+1, j))
			p.Records = append(p.Records, Record{Key: k, Value: v})
			src[k] = v
		}
		points = append(points, p)
	}
	return points, src
}

func equalState(a, b map[string][]byte) bool {
	if len(a) != len(b) {
		return false
	}
	for k, va := range a {
		vb, ok := b[k]
		if !ok || !bytes.Equal(va, vb) {
			return false
		}
	}
	return true
}

// 恢复点选对：最近一次全量 + 其后全部增量，恢复到最新状态。
func TestPlanSelectsLatestChain(t *testing.T) {
	points, _ := incidentChain()
	// 乱序输入也应处理。
	for i, j := 0, len(points)-1; i < j; i, j = i+1, j-1 {
		points[i], points[j] = points[j], points[i]
	}
	chain, err := Plan(points)
	if err != nil {
		t.Fatal(err)
	}
	if len(chain) != 41 {
		t.Fatalf("链长应为 41（1 全量 + 40 增量），得 %d", len(chain))
	}
	if !chain[0].Full || chain[0].LSN != 100 {
		t.Fatalf("链首应为 LSN 100 的全量点，得 %+v", chain[0])
	}
	for i := 1; i < len(chain); i++ {
		if chain[i].Full || chain[i].LSN != 200+i-1 {
			t.Fatalf("链中第 %d 点不对：%+v", i, chain[i])
		}
	}
}

// 多个全量点时选最近的一个。
func TestPlanMultipleFulls(t *testing.T) {
	ps := []Point{
		{LSN: 1, Full: true},
		{LSN: 2},
		{LSN: 3, Full: true},
		{LSN: 4},
	}
	chain, err := Plan(ps)
	if err != nil {
		t.Fatal(err)
	}
	if len(chain) != 2 || chain[0].LSN != 3 {
		t.Fatalf("应从最近全量点 LSN 3 开始，得 %+v", chain)
	}
}

// 没有全量点这一边界：明确拒绝，不退化。
func TestPlanNoFullPoint(t *testing.T) {
	for _, ps := range [][]Point{nil, {}, {{LSN: 1}}, {{LSN: 1}, {LSN: 2}}} {
		if _, err := Plan(ps); err != ErrNoFullPoint {
			t.Fatalf("应拒绝：%v", err)
		}
	}
	r := NewRestorer(0, 0)
	if _, err := r.Restore([]Point{{LSN: 1}}); err != ErrNoFullPoint {
		t.Fatalf("链首非全量应拒绝：%v", err)
	}
}

// 恢复后数据与源一致，校验和确定。
func TestRestoreMatchesSource(t *testing.T) {
	points, src := incidentChain()
	chain, err := Plan(points)
	if err != nil {
		t.Fatal(err)
	}
	r := NewRestorer(1<<20, 30*time.Minute)
	res, err := r.Restore(chain)
	if err != nil {
		t.Fatal(err)
	}
	if !equalState(res.State, src) {
		t.Fatal("恢复结果与源不一致")
	}
	if res.Records != 100+40*10 {
		t.Fatalf("记录数不对：%d", res.Records)
	}
	r2 := NewRestorer(1<<20, 30*time.Minute)
	res2, err := r2.Restore(chain)
	if err != nil {
		t.Fatal(err)
	}
	if res.Sum != res2.Sum {
		t.Fatal("同一条链两次恢复校验和应一致")
	}
}

// 耗时不超过 30 分钟：按 12MB/s 吞吐核算，20GB 应在预算内；预算收紧则报错。
func TestRestoreBudget(t *testing.T) {
	points, _ := incidentChain() // 逻辑合计约 20GB
	chain, err := Plan(points)
	if err != nil {
		t.Fatal(err)
	}
	const throughput = 12 << 20 // 12MB/s，20GB 约 28 分钟
	newClocked := func(budget time.Duration) *Restorer {
		r := NewRestorer(1<<20, budget)
		start := time.Unix(0, 0)
		r.SetClock(func() time.Time {
			// 先算单字节耗时再乘，避免 字节数*1e9 溢出 int64。
			return start.Add(time.Duration(r.Metrics.Bytes.Load()) * (time.Second / throughput))
		})
		return r
	}
	res, err := newClocked(30 * time.Minute).Restore(chain)
	if err != nil {
		t.Fatal(err)
	}
	if res.Elapsed > 30*time.Minute {
		t.Fatalf("恢复耗时超预算：%v", res.Elapsed)
	}
	if _, err := newClocked(10 * time.Minute).Restore(chain); err != ErrBudgetExceeded {
		t.Fatalf("预算不足应报 ErrBudgetExceeded，得 %v", err)
	}
}

// 内存有界：回放缓冲峰值不超过上限（单条记录除外）。
func TestRestoreMemoryBound(t *testing.T) {
	const maxBatch = 1 << 20 // 1MB，上限语义与 1GB 相同
	var points []Point
	big := 0
	for i := 0; i < 8; i++ {
		p := Point{LSN: i, Full: i == 0}
		for j := 0; j < 8; j++ {
			v := make([]byte, 128<<10) // 128KB
			big = 128 << 10
			p.Records = append(p.Records, Record{Key: fmt.Sprintf("k%d-%d", i, j), Value: v})
		}
		points = append(points, p)
	}
	r := NewRestorer(maxBatch, 0)
	if _, err := r.Restore(points); err != nil {
		t.Fatal(err)
	}
	if peak := r.Metrics.MaxBatch.Load(); peak > maxBatch+int64(big) {
		t.Fatalf("缓冲峰值超限：%d > %d", peak, maxBatch+int64(big))
	}
	if r.Metrics.MaxBatch.Load() == 0 {
		t.Fatal("应记录缓冲峰值")
	}
}

// 并发恢复时计数正确。
func TestConcurrentRestore(t *testing.T) {
	points, src := incidentChain()
	chain, err := Plan(points)
	if err != nil {
		t.Fatal(err)
	}
	r := NewRestorer(1<<20, 0)
	const n = 16
	var wg sync.WaitGroup
	errs := make(chan error, n)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			res, err := r.Restore(chain)
			if err != nil {
				errs <- err
				return
			}
			if !equalState(res.State, src) {
				errs <- fmt.Errorf("并发恢复结果与源不一致")
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	perChain := int64(100 + 40*10)
	if got := r.Metrics.Restores.Load(); got != n {
		t.Fatalf("恢复次数应为 %d，得 %d", n, got)
	}
	if got := r.Metrics.Records.Load(); got != n*perChain {
		t.Fatalf("记录计数应为 %d，得 %d", n*perChain, got)
	}
	if got := r.Metrics.Points.Load(); got != n*41 {
		t.Fatalf("点计数应为 %d，得 %d", n*41, got)
	}
}

// 长期运行不异常：反复恢复，无 goroutine 泄漏，计数持续累加。
func TestLongRunning(t *testing.T) {
	points, src := incidentChain()
	chain, err := Plan(points)
	if err != nil {
		t.Fatal(err)
	}
	r := NewRestorer(1<<20, 0)
	before := runtime.NumGoroutine()
	const rounds = 200
	for i := 0; i < rounds; i++ {
		res, err := r.Restore(chain)
		if err != nil {
			t.Fatal(err)
		}
		if !equalState(res.State, src) {
			t.Fatalf("第 %d 轮恢复结果与源不一致", i)
		}
	}
	if got := r.Metrics.Restores.Load(); got != rounds {
		t.Fatalf("恢复次数应为 %d，得 %d", rounds, got)
	}
	if after := runtime.NumGoroutine(); after > before+2 {
		t.Fatalf("疑似 goroutine 泄漏：%d -> %d", before, after)
	}
}
