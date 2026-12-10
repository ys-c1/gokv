// Package prefetch 的 engine.go 是自适应预取引擎：把顺序流识别、
// 利用率反馈的动态深度、字节预算 LRU、并发计数与一致性失效串成一条读路径。
package prefetch

import (
	"errors"
	"fmt"
	"sync"
	"sync/atomic"

	"gokv/internal/model"
)

var (
	// ErrClosed 表示引擎已 Close 后仍被使用。
	ErrClosed = errors.New("prefetch: 引擎已关闭")
	// ErrWriteNotSupported 表示底层 Source 没有实现 BlockWriter。
	ErrWriteNotSupported = errors.New("prefetch: 底层块设备不支持写")
)

// EventType 是 Observer 事件类型。
type EventType int

const (
	// EventDemand 一次按需读完成（Hit 表示是否命中已有缓存）。
	EventDemand EventType = iota
	// EventPrefetchIssued 一个预取块成功读入并进入缓存。
	EventPrefetchIssued
	// EventPrefetchUsed 一个预取块首次被按需读消费。
	EventPrefetchUsed
	// EventPrefetchWasted 一个未被消费的预取块被淘汰或失效。
	EventPrefetchWasted
)

// Event 是引擎向外汇报的计数事件，供独立记账/验证器使用。
type Event struct {
	Type     EventType
	ID       int64
	Hit      bool
	Multiple []int64
}

// Observer 接收引擎事件。回调在引擎内部锁内触发，实现方不得回调 Engine，
// 否则可能死锁；只做原子计数或自有锁保护的记录即可。
type Observer func(Event)

// Config 是引擎配置。
type Config struct {
	// Source 是必填的块设备抽象。
	Source BlockSource
	// Policy 为 nil 时使用 AdaptivePolicy（参数取 Adaptive）。
	Policy Policy
	// Adaptive 仅在 Policy==nil 时生效。
	Adaptive AdaptiveConfig

	// BudgetBytes 是缓存（按需块 + 预取块合计）的账面字节上限，
	// 默认 200MiB，对应题面“常驻内存不超过 200MB”。
	BudgetBytes int64

	// Async=true 时预取在固定数量 worker 上后台执行，按需 Read 不等
	// 预取 I/O；false（默认）时预取在 Read 调用内同步完成，计数立即可见、
	// 便于确定性测试。低顺序度下自适应深度收敛到 1，同步额外开销也很小。
	Async   bool
	Workers int // Async 模式的后台 worker 数，默认 2

	// MaxBlockID 限制预取候选上界（设备块数-1）；0 表示不限制，
	// 越界块由 Source 返回错误并计入 PrefetchErrors。
	MaxBlockID int64

	// Observer 可选的独立事件记账。
	Observer Observer
}

// Stats 是引擎的一致快照（调用 Stats 时在同一把锁内读取）。
type Stats struct {
	Reads  int64 // 按需读请求数
	Hits   int64 // 命中缓存的按需读数
	Misses int64 // 未命中、需要读设备的按需读数
	Writes int64 // 写穿透次数
	Errors int64 // 读设备/校验等错误总数

	DemandBytes   int64 // 按需路径从设备读入的字节数
	PrefetchBytes int64 // 预取路径从设备读入的字节数

	PrefetchIssued int64 // 成功入缓存的预取块实例数
	PrefetchUsed   int64 // 被按需消费过的预取块数（每块只计一次）
	PrefetchWasted int64 // 未消费即被淘汰/失效的预取块数
	PrefetchErrors int64 // 预取读设备失败次数
	Evictions      int64 // 容量淘汰的缓存条目数
	Invalidations  int64 // 显式失效的块数

	Depth         int     // 策略当前深度
	Sequentiality float64 // 观测顺序度 EWMA

	ResidentBlocks         int   // 当前缓存条目数
	ResidentBytes          int64 // 当前缓存账面字节（含条目开销）
	PrefetchResidentBlocks int   // 当前常驻的预取来源块数
	PrefetchResidentBytes  int64
	UnusedResidentBlocks   int     // 常驻且尚未被消费的预取块数
	Utilization            float64 // PrefetchUsed / PrefetchIssued
}

// InvariantOK 校验预取块生命周期恒等式：
// 已发放 = 已使用 + 已浪费 + 仍在缓存中未使用。
func (s Stats) InvariantOK() bool {
	return s.PrefetchIssued == s.PrefetchUsed+s.PrefetchWasted+int64(s.UnusedResidentBlocks)
}

// UtilizationOrZero 返回利用率；没有预取时为 0。
func (s Stats) UtilizationOrZero() float64 { return s.Utilization }

// Engine 是并发安全的自适应预取引擎。
type Engine struct {
	cfg   Config
	cache *blockCache
	pol   Policy

	mu       sync.Mutex
	st       Stats
	inflight map[int64]struct{} // 已派发但尚未提交结局的预取块
	gen      map[int64]uint64   // 每块的写/失效代数，阻止迟到的旧预取覆盖新数据

	ch       chan int64
	pending  sync.WaitGroup // 已入队的异步预取块
	workerWG sync.WaitGroup
	stop     chan struct{}
	closed   atomic.Bool
}

// New 创建引擎并补齐默认配置。
func New(cfg Config) (*Engine, error) {
	if cfg.Source == nil {
		return nil, fmt.Errorf("%w: Source 不能为空", model.ErrBadOption)
	}
	if cfg.BudgetBytes <= 0 {
		cfg.BudgetBytes = 200 << 20
	}
	if cfg.Workers <= 0 {
		cfg.Workers = 2
	}
	pol := cfg.Policy
	if pol == nil {
		pol = NewAdaptivePolicy(cfg.Adaptive)
	}

	e := &Engine{
		cfg:      cfg,
		cache:    newBlockCache(cfg.BudgetBytes),
		pol:      pol,
		inflight: map[int64]struct{}{},
		gen:      map[int64]uint64{},
		stop:     make(chan struct{}),
	}
	if cfg.Async {
		e.ch = make(chan int64, 4096)
		for i := 0; i < cfg.Workers; i++ {
			e.workerWG.Add(1)
			go e.workerLoop()
		}
	}
	return e, nil
}

// Read 读取一个块：优先缓存（含预取成果），未命中则读设备并按自适应
// 策略触发后续预取。返回的字节是副本，调用方可安全持有/修改。
func (e *Engine) Read(id int64) ([]byte, error) {
	if e.closed.Load() {
		return nil, ErrClosed
	}
	if !validBlockID(id) {
		return nil, fmt.Errorf("%w: 块号不能为负: %d", model.ErrBadOption, id)
	}

	// 第一段锁：缓存快路径 + 顺序观测 + 规划 + 候选去重标记。
	e.mu.Lock()
	e.st.Reads++

	var hitData []byte
	hit := false
	if ent := e.cache.Get(id); ent != nil {
		if !e.cache.Verify(ent) {
			// CRC 失败说明缓存副本损坏：删掉坏项，走未命中重读。
			bad := e.cache.Delete(id)
			e.accountRemovedLocked([]*cacheEntry{bad}, false)
			e.st.Errors++
		} else {
			hit = true
			e.st.Hits++
			if ent.prefetch && !ent.used {
				e.cache.MarkUsed(ent)
				e.st.PrefetchUsed++
				e.pol.Record(true)
				e.emitLocked(Event{Type: EventPrefetchUsed, ID: id})
			}
			hitData = append([]byte(nil), ent.data...)
		}
	}
	if !hit {
		e.st.Misses++
	}
	gen := e.gen[id]

	// 无论命中与否都观测访问序列：顺序扫描的后续块往往由预取命中，
	// 跳过命中会让流识别在最关键的场景里失明。
	e.pol.Observe(id)
	cands := e.pol.Plan(id)
	todo := e.markCandidatesLocked(cands)
	e.emitLocked(Event{Type: EventDemand, ID: id, Hit: hit})
	e.mu.Unlock()

	// 命中路径：预取（同步模式下）在返回前完成，计数即时一致。
	if hit {
		e.dispatch(todo)
		return hitData, nil
	}

	// 未命中：慢 I/O 在锁外执行。
	data, err := e.cfg.Source.ReadBlock(id)
	if err != nil {
		// 本次读失败，后续预取不会派发：释放候选占用的 inflight 标记，
		// 否则这些块号会被永久去重，后续再也不会被预取。
		e.mu.Lock()
		e.st.Errors++
		for _, cid := range todo {
			delete(e.inflight, cid)
		}
		e.mu.Unlock()
		return nil, err
	}
	e.commitDemand(id, data, gen)
	e.dispatch(todo)
	return append([]byte(nil), data...), nil
}

// Write 写穿到底层设备并失效缓存中的旧副本（含可能在途的旧预取提交）。
// Source 必须实现 BlockWriter。
func (e *Engine) Write(id int64, data []byte) error {
	if e.closed.Load() {
		return ErrClosed
	}
	if !validBlockID(id) {
		return fmt.Errorf("%w: 块号不能为负: %d", model.ErrBadOption, id)
	}
	w, ok := e.cfg.Source.(BlockWriter)
	if !ok {
		return ErrWriteNotSupported
	}
	if err := w.WriteBlock(id, data); err != nil {
		e.mu.Lock()
		e.st.Errors++
		e.mu.Unlock()
		return err
	}
	e.Invalidate(id)
	e.mu.Lock()
	e.st.Writes++
	e.mu.Unlock()
	return nil
}

// Invalidate 显式失效若干块；同时抬高代数，使并发中拿着旧数据的预取
// 提交被丢弃，保证写后读到的一定是新数据。
func (e *Engine) Invalidate(ids ...int64) {
	if len(ids) == 0 {
		return
	}
	e.mu.Lock()
	removed := e.cache.Invalidate(ids)
	e.accountRemovedLocked(removed, false)
	for _, id := range ids {
		e.gen[id]++
	}
	e.st.Invalidations += int64(len(ids))
	e.mu.Unlock()
}

// Stats 返回一致的计数快照。
func (e *Engine) Stats() Stats {
	e.mu.Lock()
	defer e.mu.Unlock()
	s := e.st
	s.Depth = e.pol.Depth()
	s.Sequentiality = e.pol.Sequentiality()
	s.ResidentBlocks = e.cache.Len()
	s.ResidentBytes = e.cache.Bytes()
	s.PrefetchResidentBlocks = e.cache.PrefetchBlocks()
	s.PrefetchResidentBytes = e.cache.PrefetchBytes()
	s.UnusedResidentBlocks = e.cache.UnusedPrefetchBlocks()
	if s.PrefetchIssued > 0 {
		s.Utilization = float64(s.PrefetchUsed) / float64(s.PrefetchIssued)
	}
	return s
}

// ResidentBytes 返回当前缓存账面常驻字节。
func (e *Engine) ResidentBytes() int64 { return e.Stats().ResidentBytes }

// Depth 返回策略当前深度。
func (e *Engine) Depth() int { return e.pol.Depth() }

// Sequentiality 返回当前顺序度 EWMA。
func (e *Engine) Sequentiality() float64 { return e.pol.Sequentiality() }

// Drain 等待所有已入队的异步预取完成。同步模式下立即返回。
// 应在停止提交新读之后调用，用于收尾记账。
func (e *Engine) Drain() { e.pending.Wait() }

// Close 停止后台 worker。调用前应先 Drain。重复调用安全。
func (e *Engine) Close() error {
	if !e.closed.CompareAndSwap(false, true) {
		return nil
	}
	if e.cfg.Async {
		e.pending.Wait()
		close(e.stop)
		e.workerWG.Wait()
	}
	return nil
}

// --- 内部实现 ---

func (e *Engine) emitLocked(ev Event) {
	if e.cfg.Observer != nil {
		e.cfg.Observer(ev)
	}
}

// markCandidatesLocked 过滤已在缓存/在途/越界/重复的候选，并占用 inflight。
func (e *Engine) markCandidatesLocked(cands []int64) []int64 {
	todo := make([]int64, 0, len(cands))
	seen := make(map[int64]struct{}, len(cands))
	for _, id := range cands {
		if !validBlockID(id) {
			continue
		}
		if e.cfg.MaxBlockID > 0 && id > e.cfg.MaxBlockID {
			continue
		}
		if _, dup := seen[id]; dup {
			continue
		}
		seen[id] = struct{}{}
		if e.cache.Contains(id) {
			continue
		}
		if _, busy := e.inflight[id]; busy {
			continue
		}
		e.inflight[id] = struct{}{}
		todo = append(todo, id)
	}
	return todo
}

// accountRemovedLocked 把被移除条目的结局计入引擎计数与策略反馈。
// capacity=true 表示来自 LRU 容量淘汰。
func (e *Engine) accountRemovedLocked(ents []*cacheEntry, capacity bool) {
	for _, ent := range ents {
		if ent == nil {
			continue
		}
		if capacity {
			e.st.Evictions++
		}
		if ent.prefetch && !ent.used {
			e.st.PrefetchWasted++
			e.pol.Record(false)
			e.emitLocked(Event{Type: EventPrefetchWasted, ID: ent.id})
		}
	}
}

func (e *Engine) commitDemand(id int64, data []byte, gen uint64) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.closed.Load() {
		return
	}
	if e.gen[id] != gen {
		// 读设备期间发生了写/失效：这份数据可能已旧，不进缓存。
		return
	}
	if e.cache.Contains(id) {
		return
	}
	ev := e.cache.Add(id, data, false)
	e.accountRemovedLocked(ev, true)
	e.st.DemandBytes += int64(len(data))
}

// dispatch 把候选交给同步加载或后台队列。
func (e *Engine) dispatch(todo []int64) {
	if len(todo) == 0 {
		return
	}
	if !e.cfg.Async {
		for _, id := range todo {
			e.loadOne(id)
		}
		return
	}
	for _, id := range todo {
		e.pending.Add(1)
		select {
		case e.ch <- id:
		case <-e.stop:
			e.pending.Done()
			e.releaseInflight(id)
		default:
			// 队列积压到上限：预取是尽力而为，丢弃该候选并释放占用，
			// 不让预取反压拖慢按需读路径。
			e.pending.Done()
			e.releaseInflight(id)
		}
	}
}

func (e *Engine) releaseInflight(id int64) {
	e.mu.Lock()
	delete(e.inflight, id)
	e.mu.Unlock()
}

func (e *Engine) workerLoop() {
	defer e.workerWG.Done()
	for {
		select {
		case id := <-e.ch:
			e.loadOne(id)
			e.pending.Done()
		case <-e.stop:
			return
		}
	}
}

// loadOne 读一个预取块并提交进缓存。慢 I/O 在锁外。
func (e *Engine) loadOne(id int64) {
	data, err := e.cfg.Source.ReadBlock(id)

	e.mu.Lock()
	defer e.mu.Unlock()
	delete(e.inflight, id)

	if err != nil {
		e.st.PrefetchErrors++
		e.st.Errors++
		return
	}
	if e.closed.Load() {
		return
	}
	if e.cache.Contains(id) {
		return
	}
	ev := e.cache.Add(id, data, true)
	e.accountRemovedLocked(ev, true)
	e.st.PrefetchIssued++
	e.st.PrefetchBytes += int64(len(data))
	e.emitLocked(Event{Type: EventPrefetchIssued, ID: id})
}
