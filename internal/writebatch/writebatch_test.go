package writebatch

import (
	"fmt"
	"runtime"
	"sync"
	"testing"
	"time"

	"gokv/internal/model"
)

func TestCommitAtomic(t *testing.T) {
	dst := map[string][]byte{"a": []byte("1")}
	b := &Batch{}
	_ = b.Put("b", []byte("2"))
	_ = b.Delete("a")
	n, err := b.Commit(dst)
	if err != nil || n != 2 {
		t.Fatalf("提交失败：%d %v", n, err)
	}
	if _, ok := dst["a"]; ok || string(dst["b"]) != "2" {
		t.Fatalf("结果不对：%v", dst)
	}
	if _, err := (&Batch{}).Commit(dst); err != model.ErrBadOption {
		t.Fatal("空批应报错")
	}
}

// 500 条里混 1 条空键：整批不生效，目标原样不动，重试结果相同。
func TestInvalidOpRejectsWholeBatch(t *testing.T) {
	s := NewStore()
	b := NewBatch("bad-1")
	for i := 0; i < MaxBatch-1; i++ {
		if err := b.Put(fmt.Sprintf("k%03d", i), []byte("v")); err != nil {
			t.Fatal(err)
		}
	}
	b.ops = append(b.ops, Op{Key: ""}) // 绕过 Put 复检混入的非法项
	if b.Len() != MaxBatch {
		t.Fatalf("批次应为 %d 条，实际 %d", MaxBatch, b.Len())
	}
	for retry := 0; retry < 3; retry++ {
		n, err := s.Commit(b)
		if err != model.ErrBadOption || n != 0 {
			t.Fatalf("第 %d 次提交应整批拒绝：%d %v", retry, n, err)
		}
		if s.Len() != 0 {
			t.Fatalf("有非法项时整批不应生效，现有 %d 键", s.Len())
		}
	}
	st := s.Stats()
	if st.Applied != 0 || st.Rejected != 3 {
		t.Fatalf("计数不对：%+v", st)
	}

	// 旧的 map 提交路径同样原子。
	dst := map[string][]byte{"orig": []byte("0")}
	if _, err := b.Commit(dst); err != model.ErrBadOption {
		t.Fatal("map 提交应整批拒绝")
	}
	if len(dst) != 1 || string(dst["orig"]) != "0" {
		t.Fatalf("拒绝后 dst 被动过：%v", dst)
	}
}

// 重试同一批次：第二次提交写入 0 条，状态只生效一次。
func TestRetryIdempotent(t *testing.T) {
	s := NewStore()
	b := NewBatch("batch-1")
	for i := 0; i < MaxBatch; i++ {
		_ = b.Put(fmt.Sprintf("k%03d", i), []byte("v1"))
	}
	n, err := s.Commit(b)
	if err != nil || n != MaxBatch {
		t.Fatalf("首次提交：%d %v", n, err)
	}
	for retry := 0; retry < 5; retry++ {
		n, err := s.Commit(b)
		if err != nil || n != 0 {
			t.Fatalf("第 %d 次重试应写入 0 条：%d %v", retry, n, err)
		}
	}
	st := s.Stats()
	if st.Applied != MaxBatch || st.Duplicates != 5 {
		t.Fatalf("重复写入不为 0：%+v", st)
	}
	if s.Len() != MaxBatch {
		t.Fatalf("键数应为 %d，实际 %d", MaxBatch, s.Len())
	}
	v, ok := s.Get("k000")
	if !ok || string(v) != "v1" {
		t.Fatalf("读到的不一致：%q %v", v, ok)
	}
}

// 500 条提交耗时不超 20ms。
func TestCommitLatency(t *testing.T) {
	s := NewStore()
	b := NewBatch("lat-1")
	for i := 0; i < MaxBatch; i++ {
		_ = b.Put(fmt.Sprintf("k%03d", i), make([]byte, 128))
	}
	start := time.Now()
	if _, err := s.Commit(b); err != nil {
		t.Fatal(err)
	}
	if d := time.Since(start); d > 20*time.Millisecond {
		t.Fatalf("提交耗时 %v 超过 20ms", d)
	}
}

// 并发提交：计数精确、同 ID 只生效一次、读到的是整批结果。
func TestConcurrentCommit(t *testing.T) {
	s := NewStore()
	const workers = 16
	const batchesPerWorker = 25
	const opsPerBatch = 20

	var wg sync.WaitGroup
	// 并发读者：凡是能读到的键，值必须是整批写入的形态。
	stop := make(chan struct{})
	var rwg sync.WaitGroup
	rwg.Add(1)
	go func() {
		defer rwg.Done()
		for {
			select {
			case <-stop:
				return
			default:
				if v, ok := s.Get("w00-b000-k00"); ok && len(v) == 0 {
					t.Error("读到空值，一致性被破坏")
				}
				runtime.Gosched()
			}
		}
	}()

	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < batchesPerWorker; i++ {
				b := NewBatch(fmt.Sprintf("w%02d-b%03d", w, i))
				for j := 0; j < opsPerBatch; j++ {
					_ = b.Put(fmt.Sprintf("w%02d-b%03d-k%02d", w, i, j), []byte("x"))
				}
				n, err := s.Commit(b)
				if err != nil || n != opsPerBatch {
					t.Errorf("提交失败：%d %v", n, err)
				}
				// 并发重试同 ID：只能生效一次。
				s.Commit(b)
				s.Commit(b)
			}
		}(w)
	}
	wg.Wait()
	close(stop)
	rwg.Wait()

	want := int64(workers * batchesPerWorker * opsPerBatch)
	st := s.Stats()
	if st.Applied != want {
		t.Fatalf("生效条数应为 %d，实际 %d", want, st.Applied)
	}
	if st.Commits != workers*batchesPerWorker {
		t.Fatalf("提交批次数不对：%+v", st)
	}
	if st.Duplicates != int64(workers*batchesPerWorker*2) {
		t.Fatalf("去重计数不对：%+v", st)
	}
	if int64(s.Len()) != want {
		t.Fatalf("键数应为 %d，实际 %d", want, s.Len())
	}
}

// 边界：恰好 500 条可提交，501 条拒绝；长期运行去重窗口有界。
func TestBoundaryAndLongRun(t *testing.T) {
	s := NewStore()

	over := NewBatch("over")
	for i := 0; i < MaxBatch+1; i++ {
		_ = over.Put(fmt.Sprintf("o%03d", i), []byte("v"))
	}
	if _, err := s.Commit(over); err != model.ErrFull {
		t.Fatalf("501 条应报容量错误，实际 %v", err)
	}
	if s.Len() != 0 {
		t.Fatal("超限批次不应生效")
	}

	// 长期运行：反复提交 500 条满批，键复用，状态与内存必须有界。
	const rounds = 5000
	for r := 0; r < rounds; r++ {
		b := NewBatch(fmt.Sprintf("round-%d", r))
		for i := 0; i < MaxBatch; i++ {
			_ = b.Put(fmt.Sprintf("k%03d", i), []byte(fmt.Sprintf("r%d", r)))
		}
		if _, err := s.Commit(b); err != nil {
			t.Fatalf("第 %d 轮提交失败：%v", r, err)
		}
	}
	if s.Len() != MaxBatch {
		t.Fatalf("长期运行后键数应为 %d，实际 %d", MaxBatch, s.Len())
	}
	if len(s.seen) > dedupCap || len(s.order) > dedupCap {
		t.Fatalf("去重窗口无界：seen=%d order=%d", len(s.seen), len(s.order))
	}
	st := s.Stats()
	if st.Commits != rounds || st.Applied != rounds*MaxBatch {
		t.Fatalf("长期运行计数不对：%+v", st)
	}
	v, _ := s.Get("k000")
	if string(v) != fmt.Sprintf("r%d", rounds-1) {
		t.Fatalf("读到的不是最新一致值：%q", v)
	}
}

func BenchmarkCommit500(b *testing.B) {
	s := NewStore()
	ops := make([]Op, MaxBatch)
	for j := range ops {
		ops[j] = Op{Key: fmt.Sprintf("k%03d", j), Value: make([]byte, 128)}
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		nb := &Batch{id: fmt.Sprintf("bench-%d", i), ops: ops}
		if _, err := s.Commit(nb); err != nil {
			b.Fatal(err)
		}
	}
}
