// Package groupcommit 做组提交合并。
//
// Committer 是自适应组提交器：目标组大小按到达速率 EWMA 收敛到
// 速率×延迟预算，避免"固定上限+固定超时"在负载变化时产生的小组/
// 大组双峰抖动；累积与刷盘流水化，等待与写盘重叠；整组持久化后
// 才推进可见水位，并发读只观察水位以下序号，保证一致前缀。
package groupcommit

import (
	"errors"
	"sync"
	"time"
)

// Request 是一次提交请求。
type Request struct {
	ID    int
	Bytes int
}

// Plan 把请求切成组，返回每组包含的请求数与总字节。
func Plan(reqs []Request, maxBytes int) ([]int, []int, error) {
	if maxBytes <= 0 {
		return nil, nil, errBad()
	}
	var counts, bytesOut []int
	curN, curB := 0, 0
	for _, r := range reqs {
		if r.Bytes < 0 {
			return nil, nil, errBad()
		}
		if curB+r.Bytes > maxBytes && curN > 0 {
			counts = append(counts, curN)
			bytesOut = append(bytesOut, curB)
			curN, curB = 0, 0
		}
		curN++
		curB += r.Bytes
	}
	if curN > 0 {
		counts = append(counts, curN)
		bytesOut = append(bytesOut, curB)
	}
	return counts, bytesOut, nil
}

// ErrClosed 表示提交器已关闭。
var ErrClosed = errors.New("组提交器已关闭")

// Metrics 是提交器观测快照。
type Metrics struct {
	Groups      int64 // 已刷盘组数
	Commits     int64 // 已刷盘请求数
	TargetBytes int   // 当前自适应目标组字节
	PendBytes   int   // 在途未刷盘字节（含当前累积组）
}

// Committer 自适应组提交器，并发安全。
type Committer struct {
	maxBytes int           // 组字节硬上限
	budget   time.Duration // 单组最长等待（延迟预算）
	minGroup int           // 目标组字节下限
	flush    func([][]byte) error

	mu       sync.Mutex
	cond     sync.Cond
	cur      *group
	seq      uint64 // 已分配序号
	target   int
	rate     float64 // 到达速率 EWMA（字节/秒）
	lastSeal time.Time
	pend     int
	maxPend  int
	closed   bool

	flushCh chan *group
	flushWg sync.WaitGroup
	groups  int64
	commits int64
	visMu   sync.RWMutex
	visible uint64 // 已持久化的最大序号（一致读水位）
}

type group struct {
	payloads [][]byte
	bytes    int
	lastSeq  uint64
	done     chan struct{}
	err      error
	timer    *time.Timer
}

// NewCommitter 建提交器。maxBytes 为组字节硬上限，budget 为单组
// 最长等待时间，flush 负责把一整组载荷落盘（需持久化后才返回）。
func NewCommitter(maxBytes int, budget time.Duration, flush func([][]byte) error) (*Committer, error) {
	if maxBytes <= 0 || budget <= 0 || flush == nil {
		return nil, errBad()
	}
	minGroup := maxBytes / 256
	if minGroup < 4096 {
		minGroup = 4096
	}
	if minGroup > maxBytes {
		minGroup = maxBytes
	}
	c := &Committer{
		maxBytes: maxBytes,
		budget:   budget,
		minGroup: minGroup,
		flush:    flush,
		target:   minGroup,
		maxPend:  4 * maxBytes,
		flushCh:  make(chan *group, 1024),
	}
	c.cond.L = &c.mu
	c.flushWg.Add(1)
	go c.flushLoop()
	return c, nil
}

// Submit 提交一条载荷，阻塞到所在组持久化后返回其序号。
// 在途字节超过背压上限时阻塞让路，防止长期运行内存膨胀。
func (c *Committer) Submit(p []byte) (uint64, error) {
	if len(p) == 0 {
		return 0, errBad()
	}
	c.mu.Lock()
	for !c.closed && c.pend >= c.maxPend {
		c.cond.Wait()
	}
	if c.closed {
		c.mu.Unlock()
		return 0, ErrClosed
	}
	// 达到硬上限的大请求独占一组，不与存量混排，避免边界空转。
	if len(p) >= c.maxBytes && c.cur != nil && c.cur.bytes > 0 {
		c.sealLocked(false)
	}
	if c.cur == nil {
		c.cur = &group{done: make(chan struct{})}
		g := c.cur
		c.cur.timer = time.AfterFunc(c.budget, func() {
			c.mu.Lock()
			if c.cur == g {
				c.sealLocked(false)
			}
			c.mu.Unlock()
		})
	}
	g := c.cur
	g.payloads = append(g.payloads, p)
	g.bytes += len(p)
	c.seq++
	g.lastSeq = c.seq
	seq := c.seq
	c.pend += len(p)
	if g.bytes >= c.target {
		c.sealLocked(true)
	}
	c.mu.Unlock()

	<-g.done
	return seq, g.err
}

// Visible 返回已持久化的最大序号。读者只观察 <= Visible 的序号，
// 即看到一致的前缀，不会读到半组。
func (c *Committer) Visible() uint64 {
	c.visMu.RLock()
	defer c.visMu.RUnlock()
	return c.visible
}

// Metrics 返回观测快照。
func (c *Committer) Metrics() Metrics {
	c.mu.Lock()
	defer c.mu.Unlock()
	return Metrics{
		Groups:      c.groups,
		Commits:     c.commits,
		TargetBytes: c.target,
		PendBytes:   c.pend,
	}
}

// Close 封存当前组并等待全部落盘后退出刷盘循环。
func (c *Committer) Close() error {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return ErrClosed
	}
	c.closed = true
	if c.cur != nil {
		c.sealLocked(false)
	}
	c.cond.Broadcast()
	c.mu.Unlock()
	close(c.flushCh)
	c.flushWg.Wait()
	return nil
}

// sealLocked 封存当前组送入刷盘流水线。bySize 为真表示组因攒满
// 目标字节而封存（需求积压），此时用实测速率 EWMA 上调目标：
// 目标 = 速率 × 延迟预算，夹在 [minGroup, maxBytes]。超时封存的组
// 含有空闲等待，速率被稀释，只可能是负载不足，不参与调整——
// 目标只升不降，避免双峰负载下目标来回振荡放大组大小波动。
func (c *Committer) sealLocked(bySize bool) {
	g := c.cur
	c.cur = nil
	g.timer.Stop()
	now := time.Now()
	if bySize && !c.lastSeal.IsZero() && g.bytes > 0 {
		if dur := now.Sub(c.lastSeal).Seconds(); dur > 0 {
			inst := float64(g.bytes) / dur
			if c.rate == 0 {
				c.rate = inst
			} else {
				c.rate = 0.7*c.rate + 0.3*inst
			}
			tgt := int(c.rate * c.budget.Seconds())
			if tgt < c.minGroup {
				tgt = c.minGroup
			}
			if tgt > c.maxBytes {
				tgt = c.maxBytes
			}
			c.target = tgt
		}
	}
	c.lastSeal = now
	c.flushCh <- g
}

func (c *Committer) flushLoop() {
	defer c.flushWg.Done()
	for g := range c.flushCh {
		g.err = c.flush(g.payloads)
		c.mu.Lock()
		c.pend -= g.bytes
		c.groups++
		c.commits += int64(len(g.payloads))
		c.cond.Broadcast()
		c.mu.Unlock()
		c.visMu.Lock()
		c.visible = g.lastSeq
		c.visMu.Unlock()
		close(g.done)
	}
}

type badErr struct{}

func (badErr) Error() string { return "参数非法" }
func errBad() error          { return badErr{} }
