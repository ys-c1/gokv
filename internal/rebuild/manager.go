package rebuild

import (
	"sync"
	"sync/atomic"
)

// Counters 是并发重建的计数快照，字段全部为单调计数/瞬时仪表。
type Counters struct {
	// Started 已提交的重建总数。
	Started int64
	// Succeeded 校验通过的重建数。
	Succeeded int64
	// Failed 返回错误（含下标非法、校验失败）的重建数。
	Failed int64
	// InFlight 当前仍在执行的重建数。
	InFlight int64
}

// Result 是一次异步重建的结果；Err 非空时 Block 为零值。
type Result struct {
	Block Block
	Err   error
}

// Manager 统计并发重建。所有计数通过 atomic 操作更新，可被多个
// goroutine 同时 Submit，且可在 -race 下使用。
type Manager struct {
	started   atomic.Int64
	succeeded atomic.Int64
	failed    atomic.Int64
	inFlight  atomic.Int64
	wg        sync.WaitGroup
}

// NewManager 创建空的重建计数器。
func NewManager() *Manager { return &Manager{} }

// Submit 提交一次后台重建并立即累加 Started/InFlight，返回容量为 1 的
// 结果通道。Wait 返回后所有提交均已结束，InFlight 归零。
func (m *Manager) Submit(g *Group, miss int) <-chan Result {
	ch := make(chan Result, 1)
	m.started.Add(1)
	m.inFlight.Add(1)
	m.wg.Add(1)
	go func() {
		defer m.wg.Done()
		defer m.inFlight.Add(-1)
		b, err := g.RebuildVerified(miss)
		if err != nil {
			m.failed.Add(1)
			ch <- Result{Err: err}
			return
		}
		m.succeeded.Add(1)
		ch <- Result{Block: b}
	}()
	return ch
}

// Wait 阻塞直到所有已 Submit 的重建完成。
func (m *Manager) Wait() { m.wg.Wait() }

// Counters 返回当前计数的一致快照（各字段独立原子读取）。
func (m *Manager) Counters() Counters {
	return Counters{
		Started:   m.started.Load(),
		Succeeded: m.succeeded.Load(),
		Failed:    m.failed.Load(),
		InFlight:  m.inFlight.Load(),
	}
}
