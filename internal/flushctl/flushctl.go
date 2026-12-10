// Package flushctl 按内存字节水位调度内存表刷盘与写入背压。
//
// 故障背景：旧实现按“写入条数”而非“占用字节”判定水位，软水位不刷盘、
// 硬水位不背压，内存一路涨到 1.9GB；背压放开后又快速回弹。本模块的纪律：
//
//   - 水位只看字节：每次 Put/Delete 都按 key+value 长度记账，覆盖写先减旧值；
//   - 过软水位后在 SoftDelay 内由内部协调 goroutine 自动冻结并异步刷盘，
//     不依赖外部驱动，因此背压状态下也能自愈，不会自锁；
//   - 刷盘期间仍可写；总占用（活跃表 + 冻结表）到达硬水位之前写入线程阻塞，
//     冻结表刷完释放后自动唤醒；
//   - 单条记录超过“硬水位 + 单表上限”直接报错，保证总占用永不超过该上限；
//   - 读按 活跃表 → 最新冻结表 → 最旧冻结表 的顺序查，墓碑不复活，刷盘不影响一致性。
package flushctl

import (
	"sync"
	"time"

	"gokv/internal/memtable"
	"gokv/internal/model"
	"gokv/internal/watermark"
)

// Clock 是可注入的时钟，默认用 time 包；测试可换假时钟做确定性验证。
type Clock interface {
	Now() time.Time
}

type realClock struct{}

func (realClock) Now() time.Time { return time.Now() }

// Flusher 把一个冻结内存表的有序记录（含墓碑）落到 SSTable。
// 调用由 Controller 保证串行化；返回错误会让后续写入全部失败。
type Flusher func(entries []model.Entry) error

// Store 是已落盘数据的点查接口。返回 (值,nil) 表示命中；
// (nil,ErrNotFound) 表示持久层没有该 key（不区分是否被墓碑遮蔽，
// 墓碑的遮蔽由 Flusher 落盘、compaction 清理，控制器在内存层兜底）。
type Store interface {
	Get(key string) ([]byte, error)
}

// Option 是 Controller 配置。
type Option struct {
	Soft      int64         // 软水位（字节）：超过后在 SoftDelay 内刷盘
	Hard      int64         // 硬水位（字节）：总占用到此之前写入阻塞
	TableSize int           // 单个内存表字节上限
	SoftDelay time.Duration // 过软水位后允许的刷盘延迟；0 表示立即
	Clock     Clock         // 可选，默认真实时钟
	Store     Store         // 可选，落盘数据的点查后端
}

// frozen 是一张等待刷盘的不可变内存表，连同它携带的墓碑。
type frozen struct {
	t          *memtable.Table
	tombstones map[string]bool
}

// Controller 是水位驱动的刷盘/背压控制器，并发安全。
type Controller struct {
	mu        sync.Mutex
	cond      *sync.Cond // 广播给刷盘 goroutine、协调 goroutine 与背压写入者
	lv        watermark.Level
	tableSize int
	softDelay time.Duration
	clock     Clock

	active   *memtable.Table
	activeTb map[string]bool // 活跃表墓碑，随冻结一起转走
	frozenL  []*frozen       // 索引 0 最旧，末尾最新
	used     int64           // 活跃表 + 所有冻结表的字节总数

	flusher   Flusher
	store     Store // 可选；nil 时刷盘后的 key 不再可点查
	flushSeq  int   // 已完成的刷盘次数；WaitFlush 靠它 + cond 等待
	flushErr  error
	closing   bool
	softSince time.Time // 活跃表过软水位的时刻；零值表示未过

	maxObserved int64 // 观测到的最大总占用，供测试与自检
	wg          sync.WaitGroup
}

// New 建控制器并启动后台 goroutine。flusher 为 nil 时返回参数错误。
func New(opt Option, flusher Flusher) (*Controller, error) {
	lv := watermark.Level{Soft: opt.Soft, Hard: opt.Hard}
	if _, err := watermark.Decide(lv, 0); err != nil {
		return nil, err
	}
	if opt.TableSize <= 0 || opt.SoftDelay < 0 || flusher == nil {
		return nil, model.ErrBadOption
	}
	// 单表上限不得小于软水位，否则表先于软水位写满，既不能轮转也无法刷盘。
	if int64(opt.TableSize) < opt.Soft {
		return nil, model.ErrBadOption
	}
	clk := opt.Clock
	if clk == nil {
		clk = realClock{}
	}
	c := &Controller{
		lv:        lv,
		tableSize: opt.TableSize,
		softDelay: opt.SoftDelay,
		clock:     clk,
		active:    memtable.New(opt.TableSize),
		activeTb:  map[string]bool{},
		flusher:   flusher,
		store:     opt.Store,
	}
	c.cond = sync.NewCond(&c.mu)
	c.wg.Add(2)
	go c.flushLoop()
	go c.coordinator()
	return c, nil
}

// coordinator 负责软水位纪律：过软水位且软延迟到期就冻结活跃表。
// 它在内部自驱，写入者被硬水位堵住时仍能靠它释放内存，杜绝自锁。
func (c *Controller) coordinator() {
	defer c.wg.Done()
	c.mu.Lock()
	defer c.mu.Unlock()
	for {
		for !c.closing && !c.softDueLocked() {
			c.waitDeadlineLocked()
		}
		if c.closing {
			return
		}
		c.freezeLocked()
	}
}

// softDueLocked 判断活跃表是否已过软水位且软延迟到期。
func (c *Controller) softDueLocked() bool {
	if c.active.Len() == 0 && len(c.activeTb) == 0 {
		return false
	}
	if int64(c.active.Bytes()) < c.lv.Soft || c.softSince.IsZero() {
		return false
	}
	return c.clock.Now().Sub(c.softSince) >= c.softDelay
}

// waitDeadlineLocked 等待到下一个软延迟截止点，或被写入/关闭提前唤醒。
func (c *Controller) waitDeadlineLocked() {
	if c.softSince.IsZero() {
		c.cond.Wait()
		return
	}
	deadline := c.softSince.Add(c.softDelay)
	until := deadline.Sub(c.clock.Now())
	if until <= 0 {
		return
	}
	timer := time.AfterFunc(until, func() {
		c.mu.Lock()
		c.cond.Broadcast()
		c.mu.Unlock()
	})
	defer timer.Stop()
	c.cond.Wait()
}

// flushLoop 串行刷盘，保证同一时刻只有一个冻结表在落盘。
func (c *Controller) flushLoop() {
	defer c.wg.Done()
	for {
		c.mu.Lock()
		for len(c.frozenL) == 0 && !c.closing {
			c.cond.Wait()
		}
		if c.closing && len(c.frozenL) == 0 {
			c.mu.Unlock()
			return
		}
		f := c.frozenL[0]
		c.mu.Unlock()

		err := c.flusher(f.t.Snapshot())

		c.mu.Lock()
		if err != nil {
			// 熔断：保留现场（冻结表不摘除），拒绝后续写入，等 Close 收场。
			c.flushErr = err
			c.cond.Broadcast()
			for !c.closing {
				c.cond.Wait()
			}
			c.mu.Unlock()
			return
		}
		c.frozenL = c.frozenL[1:]
		c.used -= int64(f.t.Bytes())
		c.flushSeq++
		c.observeLocked()
		// 成功时放行背压，并唤醒协调 goroutine 评估下一张表的软延迟。
		c.cond.Broadcast()
		c.mu.Unlock()
	}
}

// Put 写入一条记录。总占用接近硬水位时阻塞，等刷盘释放内存后继续。
func (c *Controller) Put(key string, val []byte) error {
	if key == "" {
		return model.ErrBadOption
	}
	size := int64(len(key) + len(val))
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.flushErr != nil {
		return c.flushErr // 熔断后不再接纳写入
	}
	if err := c.waitRoomLocked(size); err != nil {
		return err
	}
	old := c.active.Bytes()
	if err := c.active.Put(key, val); err != nil {
		return err
	}
	c.used += int64(c.active.Bytes() - old)
	delete(c.activeTb, key) // 新值覆盖墓碑
	c.noteSoftLocked()
	// SoftDelay=0 时写入路径立即冻结，无需等协调 goroutine 被调度。
	if c.softDueLocked() {
		c.freezeLocked()
	}
	c.observeLocked()
	return nil
}

// Delete 写墓碑，墓碑按 key 长度计入字节。
func (c *Controller) Delete(key string) error {
	if key == "" {
		return model.ErrBadOption
	}
	size := int64(len(key))
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.flushErr != nil {
		return c.flushErr // 熔断后不再接纳写入
	}
	if err := c.waitRoomLocked(size); err != nil {
		return err
	}
	old := c.active.Bytes()
	c.active.Delete(key)
	c.used += int64(c.active.Bytes() - old)
	c.activeTb[key] = true
	c.noteSoftLocked()
	if c.softDueLocked() {
		c.freezeLocked()
	}
	c.observeLocked()
	return nil
}

// waitRoomLocked 在硬水位之前挂起写入：先记账再决定，绝不允许写后越过硬水位。
func (c *Controller) waitRoomLocked(need int64) error {
	limit := c.lv.Hard + int64(c.tableSize)
	if need > limit {
		return model.ErrBadOption // 单条记录比总内存上限还大，无法接纳
	}
	for c.used+need > c.lv.Hard {
		if c.flushErr != nil {
			return c.flushErr
		}
		if c.closing {
			return model.ErrFull
		}
		c.cond.Wait()
	}
	return c.flushErr
}

// noteSoftLocked 标记活跃表越过软水位的时刻；跌回软水位以下则清零。
func (c *Controller) noteSoftLocked() {
	if int64(c.active.Bytes()) >= c.lv.Soft {
		if c.softSince.IsZero() {
			c.softSince = c.clock.Now()
		}
	} else {
		c.softSince = time.Time{}
	}
}

// FlushNow 立即冻结活跃表并安排刷盘；空表返回 false。
// 用于显式刷盘（优雅关闭前、手动 compaction 前等）。
func (c *Controller) FlushNow() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.active.Len() == 0 && len(c.activeTb) == 0 {
		return false
	}
	c.freezeLocked()
	return true
}

// freezeLocked 把活跃表转为冻结表并换一张空表。
func (c *Controller) freezeLocked() {
	c.frozenL = append(c.frozenL, &frozen{t: c.active, tombstones: c.activeTb})
	c.active = memtable.New(c.tableSize)
	c.activeTb = map[string]bool{}
	c.softSince = time.Time{}
	c.cond.Broadcast() // 唤醒刷盘 goroutine 与协调 goroutine
}

// Get 点查：活跃表 → 最新冻结表 → 最旧冻结表 → 持久层，刷盘期间结果一致。
func (c *Controller) Get(key string) ([]byte, error) {
	c.mu.Lock()
	if v, err := c.active.Get(key); err == nil {
		c.mu.Unlock()
		return v, nil
	}
	if c.activeTb[key] {
		c.mu.Unlock()
		return nil, model.ErrNotFound
	}
	for i := len(c.frozenL) - 1; i >= 0; i-- {
		f := c.frozenL[i]
		if f.tombstones[key] {
			c.mu.Unlock()
			return nil, model.ErrNotFound
		}
		if v, err := f.t.Get(key); err == nil {
			c.mu.Unlock()
			return v, nil
		}
	}
	store := c.store
	c.mu.Unlock()

	if store == nil {
		return nil, model.ErrNotFound
	}
	return store.Get(key)
}

// Bytes 返回当前总占用（活跃表 + 冻结表）。
func (c *Controller) Bytes() int64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.used
}

// MaxObserved 返回生命周期内观测到的最大总占用。
func (c *Controller) MaxObserved() int64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.maxObserved
}

// FrozenCount 返回等待/正在刷盘的冻结表数量。
func (c *Controller) FrozenCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.frozenL)
}

// FlushCount 返回已完成刷盘的内存表数量。
func (c *Controller) FlushCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.flushSeq
}

// WaitFlush 阻塞到至少再完成一次刷盘（或刷盘出错/控制器关闭）。
func (c *Controller) WaitFlush() {
	c.mu.Lock()
	defer c.mu.Unlock()
	base := c.flushSeq
	for c.flushSeq == base && c.flushErr == nil && !c.closing {
		c.cond.Wait()
	}
}

// Close 先把活跃表冻结落盘，再等待后台 goroutine 退出；刷盘失败时返回该错误。
func (c *Controller) Close() error {
	c.mu.Lock()
	if c.flushErr == nil && (c.active.Len() > 0 || len(c.activeTb) > 0) {
		c.freezeLocked() // 优雅关闭：活跃表也要落盘，不能丢
	}
	c.closing = true
	c.cond.Broadcast()
	for len(c.frozenL) > 0 && c.flushErr == nil {
		c.cond.Wait()
	}
	err := c.flushErr
	c.mu.Unlock()
	c.wg.Wait() // 等刷盘与协调 goroutine 退出
	return err
}

// observeLocked 记录内存峰值。
func (c *Controller) observeLocked() {
	if c.used > c.maxObserved {
		c.maxObserved = c.used
	}
}

// wake 唤醒协调 goroutine 重新评估软延迟截止时间（注入时钟推进时使用）。
func (c *Controller) wake() {
	c.mu.Lock()
	c.cond.Broadcast()
	c.mu.Unlock()
}
