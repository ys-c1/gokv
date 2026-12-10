// Package unlink 实现打开句柄与删除解耦的空间回收。
//
// 语义对齐 POSIX unlink：删除只摘目录项，已打开的句柄仍可一致读取；
// 最后一个句柄关闭后立即回收空间。回收有时间上限（默认 5 秒），
// 后台清扫器作为兜底，保证即使立即回收路径失效也不会长期残留。
package unlink

import (
	"errors"
	"sync"
	"time"

	"gokv/internal/model"
)

// 默认回收上限与兜底扫描间隔。
const (
	DefaultGrace = 5 * time.Second
)

var (
	// ErrClosed 表示存储已关闭。
	ErrClosed = errors.New("存储已关闭")
	// ErrDeleted 表示文件已被删除，不能再打开。
	ErrDeleted = errors.New("文件已删除")
)

// node 是一个文件的内部状态，指针一经返回给句柄即不再改写。
type node struct {
	name  string
	data  []byte
	size  int64
	refs  int32         // 打开句柄数，atomic 访问
	ready chan struct{} // 关闭后触发回收
	mu    sync.RWMutex  // 护 data
}

// Store 是支持 unlink 语义的文件表，并发安全。
type Store struct {
	mu      sync.Mutex
	files   map[string]*node
	pending map[*node]time.Time // 已删且仍有句柄：到期时刻
	reaped  map[string]int64    // 已回收：name -> 字节数
	closed  bool

	grace    time.Duration
	sweep    time.Duration
	now      func() time.Time
	wake     chan struct{}
	stopOnce sync.Once
	done     chan struct{}
}

// Option 调整 Store 行为。
type Option func(*Store)

// WithGrace 设置最后句柄关闭后的回收上限，<=0 用默认值。
func WithGrace(d time.Duration) Option {
	return func(s *Store) {
		if d > 0 {
			s.grace = d
		}
	}
}

// WithSweep 设置兜底清扫间隔，<=0 取 grace/2。
func WithSweep(d time.Duration) Option {
	return func(s *Store) {
		if d > 0 {
			s.sweep = d
		}
	}
}

// WithClock 注入时钟，便于确定性测试。
func WithClock(f func() time.Time) Option {
	return func(s *Store) {
		if f != nil {
			s.now = f
		}
	}
}

// New 建存储并启动后台清扫器。
func New(opts ...Option) *Store {
	s := &Store{
		files:   map[string]*node{},
		pending: map[*node]time.Time{},
		reaped:  map[string]int64{},
		grace:   DefaultGrace,
		now:     time.Now,
		wake:    make(chan struct{}, 1),
		done:    make(chan struct{}),
	}
	for _, o := range opts {
		o(s)
	}
	if s.sweep <= 0 {
		s.sweep = s.grace / 2
		if s.sweep <= 0 {
			s.sweep = s.grace
		}
	}
	go s.reaper()
	return s
}

// Create 建文件；已存在则截断重建（旧文件若仍被打开则先走回收）。
func (s *Store) Create(name string, data []byte) error {
	if name == "" {
		return model.ErrBadOption
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return ErrClosed
	}
	if old, ok := s.files[name]; ok {
		s.detachLocked(old)
	}
	n := &node{
		name:  name,
		data:  append([]byte(nil), data...),
		size:  int64(len(data)),
		ready: make(chan struct{}),
	}
	s.files[name] = n
	return nil
}

// Open 打开文件返回句柄。已删除（无目录项）的文件不能再打开。
func (s *Store) Open(name string) (*Handle, error) {
	if name == "" {
		return nil, model.ErrBadOption
	}
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil, ErrClosed
	}
	n, ok := s.files[name]
	if !ok {
		s.mu.Unlock()
		return nil, model.ErrNotFound
	}
	n.refs++
	s.mu.Unlock()
	return &Handle{n: n, store: s}, nil
}

// Unlink 请求删除：摘掉目录项。无句柄立即回收，有句柄转为待回收。
// 文件不存在视为已完成（幂等）。
func (s *Store) Unlink(name string) error {
	if name == "" {
		return model.ErrBadOption
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return ErrClosed
	}
	n, ok := s.files[name]
	if !ok {
		return nil
	}
	delete(s.files, name)
	if n.refs == 0 {
		s.reclaimLocked(n)
	} else {
		s.pending[n] = s.now().Add(s.grace)
		s.kick()
	}
	return nil
}

// Close 停止清扫器。未回收的僵尸文件按当前引用数立即回收其可回收部分，
// 仍有句柄的等句柄关闭时回收。
func (s *Store) Close() error {
	s.stopOnce.Do(func() {
		s.mu.Lock()
		s.closed = true
		close(s.wake)
		var due []*node
		for n := range s.pending {
			if n.refs == 0 {
				due = append(due, n)
			}
		}
		for _, n := range due {
			s.reclaimLocked(n)
		}
		s.mu.Unlock()
	})
	<-s.done
	return nil
}

// release 由句柄 Close 调用：减引用，归零且已删除则立即回收。
func (s *Store) release(n *node) {
	s.mu.Lock()
	if s.closed {
		// 关闭后仍允许句柄归还，避免计数泄漏。
		n.refs--
		s.mu.Unlock()
		return
	}
	n.refs--
	if n.refs < 0 {
		n.refs = 0
	}
	if n.refs == 0 {
		if _, pending := s.pending[n]; pending {
			s.reclaimLocked(n)
		}
	}
	s.mu.Unlock()
}

// detachLocked 处理同名重建：旧节点离开 files，按引用情况转 pending 或回收。
func (s *Store) detachLocked(n *node) {
	delete(s.files, n.name)
	if n.refs == 0 {
		s.reclaimLocked(n)
	} else {
		s.pending[n] = s.now().Add(s.grace)
		s.kick()
	}
}

// reclaimLocked 真正释放空间，调用方持锁。
func (s *Store) reclaimLocked(n *node) {
	delete(s.pending, n)
	s.reaped[n.name] += n.size
	n.size = 0
	n.data = nil
	if n.ready != nil {
		select {
		case <-n.ready:
		default:
			close(n.ready)
		}
	}
}

// kick 唤醒清扫器。
func (s *Store) kick() {
	select {
	case s.wake <- struct{}{}:
	default:
	}
}

// reaper 兜底回收：扫描到期的 pending 项。
// 正常路径在最后句柄关闭时已立即回收，这里只兜时间上限。
func (s *Store) reaper() {
	defer close(s.done)
	t := s.now
	timer := time.NewTimer(s.sweep)
	defer timer.Stop()
	for {
		select {
		case <-s.wake:
			// 有新 pending，重置扫描节奏
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			timer.Reset(s.sweep)
		case <-timer.C:
			s.sweepOnce(t())
			timer.Reset(s.sweep)
		}
		if s.isClosed() {
			return
		}
	}
}

func (s *Store) isClosed() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.closed
}

// sweepOnce 回收所有到期项；未到期但引用已归零的也立即收。
func (s *Store) sweepOnce(now time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for n, deadline := range s.pending {
		if n.refs == 0 || !now.Before(deadline) {
			s.reclaimLocked(n)
		}
	}
}

// Reclaimed 返回某文件累计回收字节数（同名重建会累加）。
func (s *Store) Reclaimed(name string) int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.reaped[name]
}

// Pending 返回待回收（已删且仍有句柄）条目数，即残留计数。
func (s *Store) Pending() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.pending)
}

// Live 返回目录中的文件数。
func (s *Store) Live() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.files)
}

// PendingBytes 返回待回收条目仍占用的字节数。
func (s *Store) PendingBytes() int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	var b int64
	for n := range s.pending {
		b += n.size
	}
	return b
}

// Refs 返回打开句柄总数，用于并发计数核对。
func (s *Store) Refs() int32 {
	s.mu.Lock()
	defer s.mu.Unlock()
	var r int32
	for _, n := range s.files {
		r += n.refs
	}
	for n := range s.pending {
		r += n.refs
	}
	return r
}

// WaitReclaimed 阻塞等待某文件的回收完成（测试与同步用），超时返回 false。
func (s *Store) WaitReclaimed(name string, timeout time.Duration) bool {
	s.mu.Lock()
	if _, ok := s.reaped[name]; ok {
		s.mu.Unlock()
		return true
	}
	var ch chan struct{}
	if n, ok := s.files[name]; ok {
		ch = n.ready
	} else {
		for n := range s.pending {
			if n.name == name {
				ch = n.ready
				break
			}
		}
	}
	s.mu.Unlock()
	if ch == nil {
		// 既不在 files 也不在 pending：查 reaped 决定
		s.mu.Lock()
		_, ok := s.reaped[name]
		s.mu.Unlock()
		return ok
	}
	if timeout <= 0 {
		<-ch
		return true
	}
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case <-ch:
		return true
	case <-timer.C:
		return false
	}
}

// Handle 是一个打开的文件句柄。
type Handle struct {
	n     *node
	store *Store
	once  sync.Once
}

// Read 返回文件内容的副本，删除后仍可经句柄一致读取。
func (h *Handle) Read() []byte {
	h.n.mu.RLock()
	defer h.n.mu.RUnlock()
	return append([]byte(nil), h.n.data...)
}

// Write 经句柄改写内容（模拟已打开文件的写）。
func (h *Handle) Write(data []byte) error {
	h.n.mu.Lock()
	defer h.n.mu.Unlock()
	h.n.data = append([]byte(nil), data...)
	h.n.size = int64(len(data))
	return nil
}

// Name 返回文件名。
func (h *Handle) Name() string { return h.n.name }

// Close 归还句柄，重复关闭只生效一次。
func (h *Handle) Close() {
	h.once.Do(func() { h.store.release(h.n) })
}
