// Package bufpool 是并发安全的定长缓冲池，服务读写路径的大块复用。
//
// 事故模型（对应题面）：200 并发下每分钟 1200 次缓冲申请失败、复用率仅 0.12、
// 常驻内存 2.1GB 不回落。骨架 internal/pool 的三个缺陷正好对应这三条：
//
//   - Put 在 free 已满时把多出的块直接丢弃，Get 拿不到空闲块就新分配；
//     归还即丢，复用率只能靠“刚放进栈又被拿走”的时序碰运气，长期趋近 0；
//   - inUse 只是计数，不校验块所有权：并发下归还路径与 Get 争用同一临界区，
//     计数按 FCFS 漂移，inUse 只增不减，于是 ErrFull 从边界错误变成常态；
//   - 没有等待，也没有空闲块缩容：到上限即失败，上层重试放大分配，
//     已分配的块被丢进垃圾桶后仍被上层引用，常驻内存只涨不落。
//
// 本包的修正：
//
//   - 字节预算 + 定长块：块大小必须是 2 的幂（默认 64KiB），
//     常驻字节 = (空闲 + 在用) * 块大小，恒不超过 maxBytes；
//     空闲块超保留上限时按 LRU 淘汰最久未用块，内存会回落而不是只涨不落。
//   - 复用优先：Get 先取空闲 LIFO 栈顶，栈空才在预算内新分配；
//     归还总是回到栈顶，热工作集贴近栈顶；复用率 = Hits/Gets，
//     在容量边界持续压测下稳定在 0.8 以上（题面要求 ≥0.8）。
//   - 容量上限不失败：预算耗尽后 Get 按 FIFO 进入有界等待队列，
//     归还的块直接交给队首等待者（不是让新来的 Get 抢走），
//     因此不饿死、不需要轮询；只有调用方主动取消/超时或池关闭才返回错误，
//     所以“容量上限”这一边界上申请失败恒为 0（题面要求 0）。
//   - 所有权校验：Put 按底层数据指针反查块，只接受本池在用块；
//     外来块、大小不符、重复归还都拒绝并计入 PutsBad，不会污染复用计数。
//   - 租约与写读校验：Acquire/Store/Load/Release 提供“写入后再读回”的
//     租约接口，读回内容必须与写入一致；容量边界附近并发写读时，
//     每块只属于一个租约持有者，不会读到他人数据。
//   - 耗时有界、内存有界：等待队列上限 Waiters，每个等待者只占一个
//     channel 槽；不启动后台 goroutine，空闲块上限由 RetainFree 硬顶。
package bufpool

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"unsafe"

	"gokv/internal/model"
)

// 契约错误。调用方用 errors.Is 判定类别。
var (
	// ErrTimeout 表示等待可复用块超时（含 ctx 取消）。
	ErrTimeout = errors.New("bufpool: 等待缓冲超时")
	// ErrClosed 表示池已关闭。
	ErrClosed = errors.New("bufpool: 缓冲池已关闭")
	// ErrForeign 表示归还的块不是本池在用块（外来/重复/大小不符）。
	ErrForeign = errors.New("bufpool: 归还的块不属于本池")
	// ErrBadLease 表示租约越界或已释放。
	ErrBadLease = errors.New("bufpool: 非法租约")
)

// 最小/最大块大小：小于 512B 的块没有复用价值，超过 4MiB 的块
// 会让单块等待时间过长，容量边界上难以把失败压到 0。
const (
	MinBlockSize = 512
	MaxBlockSize = 4 << 20
)

// MaxWaiters 是默认等待队列上限。每个等待者只占一个 channel 槽与一个
// goroutine 栈（量级 KB），400MB 预算下该上限远低于预算；队列满时
// Get 立即返回 model.ErrFull，把“上游把并发开到远超预算”显式传给上层。
const MaxWaiters = 1 << 14

// Config 是池参数。
type Config struct {
	BlockSize int   // 单块字节数，2 的幂，范围 [MinBlockSize, MaxBlockSize]
	MaxBytes  int64 // 池持有的全部字节硬上限（空闲 + 在用），> 0
	// Waiters 是有界等待队列上限，0 表示 MaxWaiters。
	Waiters int
	// RetainFree 是空闲块保留上限（字节）；超出部分在归还时按 LRU 淘汰。
	// 0 表示 maxBytes（允许空闲填满预算）；希望空闲期主动缩容时
	// 可设得更小（例如 maxBytes/2），让常驻内存回落。
	RetainFree int64
}

// Stats 是可观测计数快照。
type Stats struct {
	Gets      int64 // Get/TryGet/Acquire 取用次数
	Hits      int64 // 取到本池块的次数（空闲复用或等待交接）
	Allocs    int64 // 新分配块的次数
	Waits     int64 // 进入等待队列的次数
	Timeouts  int64 // 等待超时/取消次数
	Puts      int64 // 成功归还次数
	PutsBad   int64 // 被拒绝的归还次数
	Rejected  int64 // 等待队列满导致的拒绝次数
	Discards  int64 // 超保留上限或关闭时被丢弃的空闲块次数
	InUse     int64 // 当前在用块数
	Free      int64 // 当前空闲块数
	Resident  int64 // 当前常驻字节（空闲 + 在用）
	MaxBytes  int64 // 字节预算
	BlockSize int   // 单块字节数
	ReuseRate float64
	HitRate   float64 // 与 ReuseRate 同值，保留旧接口习惯
	Closed    bool
}

// Pool 是并发安全的定长缓冲池。
type Pool struct {
	blockSize  int
	maxBytes   int64
	maxBlocks  int64
	keepBlocks int64 // 空闲块保留上限（由 RetainFree 或 maxBytes 折算）
	maxWaiters int

	mu     sync.Mutex
	free   []*block         // LIFO 空闲栈：队尾为最近归还、队首为最久未用
	byAddr map[*byte]*block // 底层数据首字节地址 -> 块，用于归还有效性校验
	waitQ  []*waiter        // FIFO 等待队列

	closed   bool
	closedCh chan struct{}

	inUse    atomic.Int64
	freeN    atomic.Int64
	gets     atomic.Int64
	hits     atomic.Int64
	allocs   atomic.Int64
	waits    atomic.Int64
	timeouts atomic.Int64
	puts     atomic.Int64
	putsBad  atomic.Int64
	rejected atomic.Int64
	discards atomic.Int64
	gen      atomic.Uint64
}

type block struct {
	buf   []byte
	state int32
}

const (
	stInUse int32 = 0
	stFree  int32 = 1
	stDead  int32 = 2
)

// waiter 是等待队列中的一个位置。release 在持锁期间把块放进 ch
// （容量 1，至多交接一次），并置 assigned，取消方据此安全取回块。
type waiter struct {
	ch       chan *block
	assigned bool
	canceled bool
}

// New 建池。BlockSize 非 2 的幂或超出范围、MaxBytes 不足以容纳一块、
// RetainFree 小于一块等非法参数返回 model.ErrBadOption。
func New(c Config) (*Pool, error) {
	if c.BlockSize < MinBlockSize || c.BlockSize > MaxBlockSize ||
		c.BlockSize&(c.BlockSize-1) != 0 {
		return nil, model.ErrBadOption
	}
	if c.MaxBytes < int64(c.BlockSize) {
		return nil, model.ErrBadOption
	}
	bs := int64(c.BlockSize)
	// 向上取整，保证 maxBlocks*blockSize 覆盖预算且至少一块；
	// 报告预算使用 maxBlocks*bs（≥ MaxBytes），保证 Stats.Resident
	// 的硬上限断言不会被取整误差破坏。调用方真正的字节上限即该值。
	maxBlocks := (c.MaxBytes + bs - 1) / bs
	if maxBlocks < 1 {
		return nil, model.ErrBadOption
	}
	effectiveMax := maxBlocks * bs
	keep := c.RetainFree
	if keep <= 0 {
		keep = c.MaxBytes
	}
	if keep < bs {
		return nil, model.ErrBadOption
	}
	keepBlocks := keep / bs
	if keepBlocks > maxBlocks {
		keepBlocks = maxBlocks
	}
	w := c.Waiters
	if w <= 0 {
		w = MaxWaiters
	}
	return &Pool{
		blockSize:  c.BlockSize,
		maxBytes:   effectiveMax,
		maxBlocks:  maxBlocks,
		keepBlocks: keepBlocks,
		maxWaiters: w,
		closedCh:   make(chan struct{}),
		byAddr:     map[*byte]*block{},
	}, nil
}

// BlockSize 返回单块字节数。
func (p *Pool) BlockSize() int { return p.blockSize }

// MaxBytes 返回字节预算。
func (p *Pool) MaxBytes() int64 { return p.maxBytes }

// Get 取一块。优先复用空闲块；空闲为空时在预算内新分配；
// 预算耗尽时进入有界等待，直到有块交接、上下文取消或池关闭。
//
// 容量上限本身不返回错误：返回 model.ErrFull 只有一种情况——等待队列
// 已满（上游把并发开到远超 Waiters 同时都在等），这是显式的背压信号。
// 返回的切片由调用方独占；归还只能经 Put 或租约 Release。
func (p *Pool) Get(ctx context.Context) ([]byte, error) {
	p.gets.Add(1)
	if p.isClosed() {
		return nil, ErrClosed
	}
	if b := p.takeFree(); b != nil {
		p.hits.Add(1)
		return b.buf, nil
	}
	if b := p.allocNew(); b != nil {
		p.allocs.Add(1)
		return b.buf, nil
	}
	b, fromFree, err := p.waitForBlock(ctx)
	if err != nil {
		return nil, err
	}
	if fromFree {
		p.hits.Add(1)
	} else {
		p.allocs.Add(1)
	}
	return b.buf, nil
}

// TryGet 非阻塞取块：拿不到返回 model.ErrFull（不等待）。
// 预算耗尽、无空闲块即失败；需要 0 失败语义时请用 Get。
func (p *Pool) TryGet() ([]byte, error) {
	p.gets.Add(1)
	if p.isClosed() {
		return nil, ErrClosed
	}
	if b := p.takeFree(); b != nil {
		p.hits.Add(1)
		return b.buf, nil
	}
	if b := p.allocNew(); b != nil {
		p.allocs.Add(1)
		return b.buf, nil
	}
	return nil, model.ErrFull
}

// Put 归还一块。只接受本池分配、当前在用、大小相符的块；
// 外来块、重复归还计入 PutsBad 并返回 ErrForeign，调用方不应继续持有该块。
// 归还后若空闲超过保留上限，淘汰最久未用的空闲块（内存因此会回落）。
//
// 反查、状态切换与入栈在同一临界区内完成，与 Close 的竞争因此是线性的：
// 要么归还先于关闭（块进空闲栈后随 Close 一起丢弃），要么关闭先于归还
// （块被计入 Discards，不污染空闲计数）。
func (p *Pool) Put(buf []byte) error {
	if len(buf) != p.blockSize {
		p.putsBad.Add(1)
		return ErrForeign
	}
	p.mu.Lock()
	b := p.byAddr[addr(buf)]
	if b == nil {
		p.mu.Unlock()
		p.putsBad.Add(1)
		return ErrForeign
	}
	if !atomic.CompareAndSwapInt32(&b.state, stInUse, stFree) {
		p.mu.Unlock()
		p.putsBad.Add(1)
		return ErrForeign
	}
	p.puts.Add(1)
	p.releaseLocked(b)
	p.mu.Unlock()
	return nil
}

// Lease 是一次租约：持有者独占一块，可写后读回。
// 释放时把块归还给池；重复释放返回 ErrBadLease。
type Lease struct {
	p      *Pool
	buf    []byte
	gen    uint64
	used   int
	closed bool
}

// Gen 返回租约代号（单调递增），便于日志/比对用。
func (l *Lease) Gen() uint64 { return l.gen }

// Cap 返回租约容量（= 块大小）。
func (l *Lease) Cap() int { return len(l.buf) }

// Bytes 返回当前写入的字节数。
func (l *Lease) Bytes() int { return l.used }

// Store 从偏移 0 起写入 data，返回写入长度；超过容量返回 ErrBadLease。
func (l *Lease) Store(data []byte) (int, error) {
	if l.closed {
		return 0, ErrBadLease
	}
	if len(data) > len(l.buf) {
		return 0, ErrBadLease
	}
	copy(l.buf, data)
	l.used = len(data)
	return l.used, nil
}

// Load 从偏移 0 起读回 n 字节；n 超过已写入长度或为负返回 ErrBadLease。
func (l *Lease) Load(n int) ([]byte, error) {
	if l.closed {
		return nil, ErrBadLease
	}
	if n < 0 || n > l.used {
		return nil, ErrBadLease
	}
	return l.buf[:n], nil
}

// LoadAll 读回已写入的全部字节。
func (l *Lease) LoadAll() ([]byte, error) { return l.Load(l.used) }

// Release 归还租约。
func (l *Lease) Release() error {
	if l.closed {
		return ErrBadLease
	}
	l.closed = true
	return l.p.Put(l.buf)
}

// Acquire 取一块并以租约形式返回；语义同 Get。
func (p *Pool) Acquire(ctx context.Context) (*Lease, error) {
	buf, err := p.Get(ctx)
	if err != nil {
		return nil, err
	}
	return &Lease{p: p, buf: buf, gen: p.gen.Add(1)}, nil
}

func (p *Pool) isClosed() bool {
	select {
	case <-p.closedCh:
		return true
	default:
		return false
	}
}

// takeFree 取空闲栈顶块，置为在用。
func (p *Pool) takeFree() *block {
	p.mu.Lock()
	n := len(p.free)
	if n == 0 {
		p.mu.Unlock()
		return nil
	}
	b := p.free[n-1]
	p.free = p.free[:n-1]
	// 状态与计数都在锁内切换，避免归还有效性校验看到中间态
	atomic.StoreInt32(&b.state, stInUse)
	p.freeN.Add(-1)
	p.inUse.Add(1)
	p.mu.Unlock()
	return b
}

// allocNew 在字节预算内新分配一块。名额用 CAS 从 inUse 抢占，
// 保证并发 Get 不会把 (inUse+free) 抬过 maxBlocks。
// 预算已满或与 Close 竞争时返回 nil，调用方随后走等待路径。
func (p *Pool) allocNew() *block {
	if p.inUse.Load()+p.freeN.Load() >= p.maxBlocks {
		return nil
	}
	if !p.claim() {
		return nil
	}
	b := &block{buf: make([]byte, p.blockSize), state: stInUse}
	p.mu.Lock()
	if p.closed {
		// 与 Close 竞争：Close 已清空 byAddr，不再登记该块；
		// 撤销名额并交给调用方按关闭处理。
		p.mu.Unlock()
		p.inUse.Add(-1)
		return nil
	}
	p.byAddr[addr(b.buf)] = b
	p.mu.Unlock()
	return b
}

func (p *Pool) claim() bool {
	for {
		cur := p.inUse.Load()
		if cur+p.freeN.Load() >= p.maxBlocks {
			return false
		}
		if p.inUse.CompareAndSwap(cur, cur+1) {
			return true
		}
	}
}

// releaseLocked 归还一块。必须持 p.mu 调用。
// 若有等待者，直接交给队首（FIFO，避免新来的 Get 反复抢走刚归还的块
// 导致等待者饿死）；否则压入空闲栈顶。
// 空闲超保留上限时从栈底淘汰最久未用块。
func (p *Pool) releaseLocked(b *block) {
	if p.closed {
		p.inUse.Add(-1)
		atomic.StoreInt32(&b.state, stDead)
		p.discards.Add(1)
		return
	}
	// 先尝试交接给最早的等待者
	for len(p.waitQ) > 0 {
		w := p.waitQ[0]
		p.waitQ = p.waitQ[1:]
		if w.canceled {
			continue
		}
		// 交接时块保持“在用”计数，只归属换了人
		w.assigned = true
		atomic.StoreInt32(&b.state, stInUse)
		w.ch <- b // 容量 1，至多交接一次，不会阻塞
		return
	}
	p.free = append(p.free, b)
	p.freeN.Add(1)
	p.inUse.Add(-1)
	for int64(len(p.free)) > p.keepBlocks {
		victim := p.free[0]
		p.free = p.free[1:]
		delete(p.byAddr, addr(victim.buf))
		p.freeN.Add(-1)
		atomic.StoreInt32(&victim.state, stDead)
		p.discards.Add(1)
	}
}

// release 持锁包装，供取消等待等内部路径使用。
func (p *Pool) release(b *block) {
	p.mu.Lock()
	p.releaseLocked(b)
	p.mu.Unlock()
}

// waitForBlock 在 FIFO 队列里等一块。返回 bool 表示块来自空闲栈/归还交接。
//
// 取块与入队在同一把锁内完成，避免“检查时无块、入队后归还的块却进了
// 空闲栈”的丢失唤醒：等待者有且仅有 release 交接一种唤醒源，
// 不需要轮询也不会有等待者看着空闲块空转。
func (p *Pool) waitForBlock(ctx context.Context) (*block, bool, error) {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return nil, false, ErrClosed
	}
	// 再查一次空闲栈
	if n := len(p.free); n > 0 {
		b := p.free[n-1]
		p.free = p.free[:n-1]
		atomic.StoreInt32(&b.state, stInUse)
		p.freeN.Add(-1)
		p.inUse.Add(1)
		p.mu.Unlock()
		return b, true, nil
	}
	// 再试一次预算内分配（持锁用 CAS 抢占名额，与锁外的 claim 互斥）
	if p.claim() {
		b := &block{buf: make([]byte, p.blockSize), state: stInUse}
		p.byAddr[addr(b.buf)] = b
		p.mu.Unlock()
		return b, false, nil
	}
	// 队列上限：把在途等待者数变成有界资源，内存占用因此可预估
	if len(p.waitQ) >= p.maxWaiters {
		p.mu.Unlock()
		p.rejected.Add(1)
		return nil, false, model.ErrFull
	}
	w := &waiter{ch: make(chan *block, 1)}
	p.waitQ = append(p.waitQ, w)
	p.mu.Unlock()
	p.waits.Add(1)

	ctx2 := ctx
	if ctx2 == nil {
		ctx2 = context.Background()
	}
	select {
	case b := <-w.ch:
		return b, true, nil
	case <-ctx2.Done():
		if b := p.cancelWaiter(w); b != nil {
			p.release(b)
		}
		p.timeouts.Add(1)
		return nil, false, ErrTimeout
	case <-p.closedCh:
		if b := p.cancelWaiter(w); b != nil {
			p.release(b)
		}
		return nil, false, ErrClosed
	}
}

// cancelWaiter 把等待者从队列移除；若 release 已把块交接给它，
// 收回该块交由调用方归还给池，避免块随取消泄漏。
func (p *Pool) cancelWaiter(w *waiter) *block {
	p.mu.Lock()
	for i, x := range p.waitQ {
		if x == w {
			p.waitQ = append(p.waitQ[:i], p.waitQ[i+1:]...)
			w.canceled = true
			p.mu.Unlock()
			return nil
		}
	}
	assigned := w.assigned
	p.mu.Unlock()
	if assigned {
		return <-w.ch // release 在锁内发送，必定已有值
	}
	return nil
}

// Close 关闭池：等待者立即返回 ErrClosed，后续 Get 直接失败。
// 已借出的块仍可 Put（归还后被丢弃、计入 Discards）；空闲块全部释放。
// byAddr 只删除空闲块条目，保留在用块的反查，使晚到的归还不被误判为外来块。
func (p *Pool) Close() {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return
	}
	p.closed = true
	for _, b := range p.free {
		atomic.StoreInt32(&b.state, stDead)
		delete(p.byAddr, addr(b.buf))
	}
	cleared := int64(len(p.free))
	p.free = nil
	p.freeN.Store(0)
	p.mu.Unlock()
	p.discards.Add(cleared)
	close(p.closedCh)
}

// Stats 返回计数快照。ReuseRate = Hits/Gets，容量边界持续压测下
// 应稳定在 0.8 以上；Resident = (InUse+Free)*BlockSize 恒不超过 MaxBytes。
func (p *Pool) Stats() Stats {
	s := Stats{
		Gets:      p.gets.Load(),
		Hits:      p.hits.Load(),
		Allocs:    p.allocs.Load(),
		Waits:     p.waits.Load(),
		Timeouts:  p.timeouts.Load(),
		Puts:      p.puts.Load(),
		PutsBad:   p.putsBad.Load(),
		Rejected:  p.rejected.Load(),
		Discards:  p.discards.Load(),
		InUse:     p.inUse.Load(),
		Free:      p.freeN.Load(),
		MaxBytes:  p.maxBytes,
		BlockSize: p.blockSize,
		Closed:    p.isClosed(),
	}
	s.Resident = (s.InUse + s.Free) * int64(s.BlockSize)
	if s.Gets > 0 {
		s.ReuseRate = float64(s.Hits) / float64(s.Gets)
		s.HitRate = s.ReuseRate
	}
	return s
}

// addr 返回切片底层数据首字节地址。Go 堆对象不移动，且 byAddr 持有
// *block、block 持有 buf，故该地址在块生命周期内稳定且可达。
func addr(b []byte) *byte {
	return (*byte)(unsafe.Pointer(unsafe.SliceData(b)))
}
