package prefetch

import (
	"errors"
	"sync"
	"testing"
)

// scriptedSource 按块号脚本化返回错误/内容，用于故障路径测试。
type scriptedSource struct {
	mu         sync.Mutex
	failOnce   map[int64]bool // 第一次读该块报错，之后恢复
	failAlways map[int64]bool
}

func newScriptedSource() *scriptedSource {
	return &scriptedSource{failOnce: map[int64]bool{}, failAlways: map[int64]bool{}}
}

func (s *scriptedSource) ReadBlock(id int64) ([]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.failAlways[id] {
		return nil, ErrBlockNotFound
	}
	if s.failOnce[id] {
		delete(s.failOnce, id)
		return nil, errors.New("模拟设备瞬时错误")
	}
	return make([]byte, 4096), nil
}

// TestDemandErrorReleasesInflight 验证按需读失败时，为本次规划的预取
// 候选释放 inflight 占用，不会留下永久去重标记。
func TestDemandErrorReleasesInflight(t *testing.T) {
	src := newScriptedSource()
	src.failOnce[11] = true // 第二次顺序读的需求块首次读取失败

	e, err := New(Config{Source: src, BudgetBytes: 1 << 20})
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()

	if _, err := e.Read(10); err != nil {
		t.Fatal(err)
	}
	// Read(11) 在锁内完成流识别（10→11 相邻）并规划候选 12、
	// 标记 inflight[12]，随后需求读设备失败。
	if _, err := e.Read(11); err == nil {
		t.Fatal("Read(11) 应返回设备错误")
	}

	e.mu.Lock()
	nInflight := len(e.inflight)
	_, busy12 := e.inflight[12]
	e.mu.Unlock()
	if nInflight != 0 || busy12 {
		t.Fatalf("需求读失败后 inflight 应清空，实际 len=%d busy12=%v", nInflight, busy12)
	}

	// 设备恢复后重试成功，引擎继续正常工作，计数恒等式成立。
	if _, err := e.Read(11); err != nil {
		t.Fatalf("重试 Read(11) 应成功：%v", err)
	}
	if _, err := e.Read(12); err != nil {
		t.Fatalf("Read(12) 应成功：%v", err)
	}
	st := e.Stats()
	if !st.InvariantOK() {
		t.Fatalf("故障恢复后恒等式不成立：%+v", st)
	}
}

// TestPrefetchErrorCounted 预取块读失败只计 PrefetchErrors，
// 不发放 issued、不破坏恒等式，读路径不受影响。
func TestPrefetchErrorCounted(t *testing.T) {
	src := newScriptedSource()
	src.failAlways[202] = true // 顺序流 200→201 触发的下一块 202 永远失败

	e, err := New(Config{Source: src, BudgetBytes: 1 << 20})
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()

	if _, err := e.Read(200); err != nil {
		t.Fatal(err)
	}
	if _, err := e.Read(201); err != nil { // 识别流，同步预取 202（失败）
		t.Fatal(err)
	}
	if _, err := e.Read(203); err != nil { // 无关跳变，正常按需读
		t.Fatal(err)
	}

	st := e.Stats()
	if st.PrefetchErrors != 1 {
		t.Fatalf("PrefetchErrors 应为 1，实际 %d", st.PrefetchErrors)
	}
	if st.PrefetchIssued != 0 {
		t.Fatalf("失败的预取不应计入 issued，实际 %d", st.PrefetchIssued)
	}
	if st.Errors < 1 {
		t.Fatalf("Errors 应至少包含预取失败，实际 %d", st.Errors)
	}
	if !st.InvariantOK() {
		t.Fatalf("预取失败后恒等式不成立：%+v", st)
	}
	e.mu.Lock()
	leaked := len(e.inflight)
	e.mu.Unlock()
	if leaked != 0 {
		t.Fatalf("预取失败后 inflight 未清理：%d", leaked)
	}
}

// TestNewRejectsNilSource 配置校验。
func TestNewRejectsNilSource(t *testing.T) {
	if _, err := New(Config{}); err == nil {
		t.Fatal(" nil Source 应返回错误")
	}
}

// TestWriteWithoutWriter 底层设备不支持写时返回明确错误。
func TestWriteWithoutWriter(t *testing.T) {
	e, err := New(Config{Source: readOnlySource{}, BudgetBytes: 1 << 20})
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	if err := e.Write(1, []byte("x")); !errors.Is(err, ErrWriteNotSupported) {
		t.Fatalf("应返回 ErrWriteNotSupported，实际 %v", err)
	}
}

type readOnlySource struct{}

func (readOnlySource) ReadBlock(int64) ([]byte, error) { return make([]byte, 64), nil }
