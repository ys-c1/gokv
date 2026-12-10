package compress

import (
	"errors"
	"sync"
	"sync/atomic"
	"time"
)

// ErrClosed 在 Pipeline 关闭后继续写入时返回。
var ErrClosed = errors.New("compress: pipeline closed")

// FrameSink 接收每个已密封的块帧（线格式，含块帧头）。
// 实现必须并发安全：压缩 worker 可能并行调用。
type FrameSink interface {
	WriteFrame(frame []byte) error
}

// Options 配置压缩写入管线。
type Options struct {
	// BlockTarget 是单个分片累积多少原始记录帧字节后密封成块。
	// 块越小，单次压缩的延迟越低，但跨记录上下文越少、压缩率越低。
	// 默认 4096：在本题负载上兼顾 ≥1.8 倍压缩率与前台低延迟。
	BlockTarget int
	// Shards 是按 key 哈希划分的累积分片数；分片锁让并发写入互不串行。
	Shards int
	// Workers 是后台压缩 worker 数；块在 worker 上编码，前台 Write
	// 只做分帧与入队，压缩不占写入关键路径。默认 4。
	Workers int
	// QueueDepth 是待压缩块队列容量；满时 Write 产生背压。默认 256。
	QueueDepth int
	// Policy 选择块编码策略，默认 PolicyAuto（LZ4 探测 + 高熵直通）。
	Policy Policy
	// RetainBlocks 为 true 时在内存保留全部线帧，供并发读与进程内核对。
	// 长稳/大规模落盘场景应关闭并提供 Sink，内存只与分片缓冲和队列有关。
	RetainBlocks bool
	// Sink 可选，每个密封块写入一次（如 *FileSink）。
	Sink FrameSink
}

// DefaultOptions 返回题面验收使用的默认配置。
func DefaultOptions() Options {
	return Options{
		BlockTarget: 4096,
		Shards:      8,
		Workers:     4,
		QueueDepth:  256,
		Policy:      PolicyAuto,
	}
}

// Metrics 是管线的全部记账。所有字段都用原子操作更新，
// 并发写入与压缩 worker 下 Snapshot 读到的每个计数都是精确值。
type Metrics struct {
	Writes          int64 // 已接受的记录条数
	Errors          int64 // 密封/sink 失败次数
	LogicalBytes    int64 // 键+值的用户逻辑字节数
	FrameBytes      int64 // 记录分帧后的字节数（块原始载荷之和）
	Blocks          int64 // 密封块数
	RawBlockBytes   int64 // 块原始载荷字节合计
	CompressedBytes int64 // 线帧字节合计（块帧头+编码载荷），即实际占用
	SealNs          int64 // 块密封（编码+组帧+CRC）累计纳秒（worker 墙钟之和）
	CodecNone       int64
	CodecLZ4        int64
	CodecFlate      int64
	FallbackRaw     int64 // Auto 探测后直通的块数
}

// MetricsSnapshot 是某一时刻的计数拷贝。
type MetricsSnapshot struct {
	Writes          int64
	Errors          int64
	LogicalBytes    int64
	FrameBytes      int64
	Blocks          int64
	RawBlockBytes   int64
	CompressedBytes int64
	SealNs          int64
	CodecNone       int64
	CodecLZ4        int64
	CodecFlate      int64
	FallbackRaw     int64
}

// Snapshot 原子读取全部计数。
func (m *Metrics) Snapshot() MetricsSnapshot {
	return MetricsSnapshot{
		Writes:          atomic.LoadInt64(&m.Writes),
		Errors:          atomic.LoadInt64(&m.Errors),
		LogicalBytes:    atomic.LoadInt64(&m.LogicalBytes),
		FrameBytes:      atomic.LoadInt64(&m.FrameBytes),
		Blocks:          atomic.LoadInt64(&m.Blocks),
		RawBlockBytes:   atomic.LoadInt64(&m.RawBlockBytes),
		CompressedBytes: atomic.LoadInt64(&m.CompressedBytes),
		SealNs:          atomic.LoadInt64(&m.SealNs),
		CodecNone:       atomic.LoadInt64(&m.CodecNone),
		CodecLZ4:        atomic.LoadInt64(&m.CodecLZ4),
		CodecFlate:      atomic.LoadInt64(&m.CodecFlate),
		FallbackRaw:     atomic.LoadInt64(&m.FallbackRaw),
	}
}

type shard struct {
	mu  sync.Mutex
	buf []byte
}

// Pipeline 是压缩写路径：Write 把记录分帧追加到 key 所属分片，
// 分片攒满 BlockTarget 后把原始块交给后台 worker 池密封成压缩块，
// 块帧写入 Sink 并/或留存内存。计数器全部原子更新。
//
// 前台 Write 的关键路径只有分帧拷贝、分片锁与一次有界队列入队；
// 逐条压缩（旧路径 58μs/条的来源）被块级摊薄并移到后台。
type Pipeline struct {
	opts Options
	m    Metrics

	shards []*shard
	jobs   chan []byte
	wg     sync.WaitGroup

	closeMu sync.RWMutex
	closed  bool

	blocksMu sync.Mutex
	frames   [][]byte

	sealErrMu sync.Mutex
	sealErr   error
}

// NewPipeline 按 opts 建管线并启动压缩 worker；零值字段填默认。
func NewPipeline(opts Options) *Pipeline {
	def := DefaultOptions()
	if opts.BlockTarget <= 0 {
		opts.BlockTarget = def.BlockTarget
	}
	if opts.Shards <= 0 {
		opts.Shards = def.Shards
	}
	if opts.Shards > 1024 {
		opts.Shards = 1024
	}
	if opts.Workers <= 0 {
		opts.Workers = def.Workers
	}
	if opts.Workers > 64 {
		opts.Workers = 64
	}
	if opts.QueueDepth <= 0 {
		opts.QueueDepth = def.QueueDepth
	}
	p := &Pipeline{
		opts:   opts,
		shards: make([]*shard, opts.Shards),
		jobs:   make(chan []byte, opts.QueueDepth),
	}
	for i := range p.shards {
		p.shards[i] = &shard{buf: make([]byte, 0, opts.BlockTarget)}
	}
	if opts.RetainBlocks {
		p.frames = make([][]byte, 0, 64)
	}
	for i := 0; i < opts.Workers; i++ {
		p.wg.Add(1)
		go p.worker()
	}
	return p
}

// Workers 返回后台压缩 worker 数（占用率分母用）。
func (p *Pipeline) Workers() int { return p.opts.Workers }

// Metrics 返回计数器（调用 Snapshot 取一致快照）。
func (p *Pipeline) Metrics() *Metrics { return &p.m }

// Write 写入一条键值记录。成功返回 nil。
//
// 延迟构成：分帧拷贝 + 一次分片锁 + 向有界队列投递一个块
// （仅在分片攒满时）；压缩在 worker 上完成，不在本调用内。
func (p *Pipeline) Write(key, value []byte) error {
	if len(key) == 0 {
		return errors.New("compress: empty key")
	}
	if len(key) > MaxBlockRaw || len(value) > MaxBlockRaw {
		return ErrTooLarge
	}

	p.closeMu.RLock()
	defer p.closeMu.RUnlock()
	if p.closed {
		return ErrClosed
	}

	frame := EncodeRecordFrame(key, value)
	sh := p.shards[shardIndex(key, len(p.shards))]

	sh.mu.Lock()
	sh.buf = append(sh.buf, frame...)
	var rawBlock []byte
	if len(sh.buf) >= p.opts.BlockTarget {
		rawBlock = sh.buf
		sh.buf = make([]byte, 0, p.opts.BlockTarget)
	}
	sh.mu.Unlock()

	atomic.AddInt64(&p.m.Writes, 1)
	atomic.AddInt64(&p.m.LogicalBytes, int64(len(key)+len(value)))
	atomic.AddInt64(&p.m.FrameBytes, int64(len(frame)))

	if rawBlock != nil {
		// 队列满时这里阻塞形成背压；worker 持续消费，不会死锁。
		p.jobs <- rawBlock
	}
	return nil
}

// worker 是后台压缩循环。
func (p *Pipeline) worker() {
	defer p.wg.Done()
	for raw := range p.jobs {
		if err := p.seal(raw); err != nil {
			atomic.AddInt64(&p.m.Errors, 1)
			p.sealErrMu.Lock()
			if p.sealErr == nil {
				p.sealErr = err
			}
			p.sealErrMu.Unlock()
		}
	}
}

// seal 把一个分片攒出的原始块编码成线帧并发布（在 worker 上执行）。
func (p *Pipeline) seal(raw []byte) error {
	start := time.Now()
	frame, used, fallback, err := EncodeBlockAuto(p.opts.Policy, raw)
	sealNs := time.Since(start).Nanoseconds()
	if err != nil {
		return err
	}

	atomic.AddInt64(&p.m.SealNs, sealNs)
	atomic.AddInt64(&p.m.Blocks, 1)
	atomic.AddInt64(&p.m.RawBlockBytes, int64(len(raw)))
	atomic.AddInt64(&p.m.CompressedBytes, int64(len(frame)))
	switch used {
	case CodecNone:
		atomic.AddInt64(&p.m.CodecNone, 1)
		if fallback {
			atomic.AddInt64(&p.m.FallbackRaw, 1)
		}
	case CodecLZ4:
		atomic.AddInt64(&p.m.CodecLZ4, 1)
	case CodecFlate:
		atomic.AddInt64(&p.m.CodecFlate, 1)
	}

	if p.opts.Sink != nil {
		if err := p.opts.Sink.WriteFrame(frame); err != nil {
			return err
		}
	}
	if p.opts.RetainBlocks {
		p.blocksMu.Lock()
		p.frames = append(p.frames, frame)
		p.blocksMu.Unlock()
	}
	return nil
}

// Close 冲刷所有分片的残余块、等待全部压缩 worker 结束并关闭 Sink。
// 调用前必须停止所有 Write（与普通 io.Closer 的约定一致；closeMu
// 会等待在途 Write 的队列入队完成）。
func (p *Pipeline) Close() error {
	p.closeMu.Lock()
	defer p.closeMu.Unlock()
	if p.closed {
		return nil
	}
	p.closed = true

	// 把各分片残余块投递进队列（worker 仍在运行并排空）。
	for _, sh := range p.shards {
		sh.mu.Lock()
		raw := sh.buf
		sh.buf = nil
		sh.mu.Unlock()
		if len(raw) > 0 {
			p.jobs <- raw
		}
	}
	close(p.jobs)
	p.wg.Wait()

	var firstErr error
	p.sealErrMu.Lock()
	firstErr = p.sealErr
	p.sealErrMu.Unlock()

	if p.opts.Sink != nil {
		if c, ok := p.opts.Sink.(interface{ Close() error }); ok {
			if err := c.Close(); err != nil && firstErr == nil {
				firstErr = err
			}
		}
	}
	return firstErr
}

// SnapshotFrames 返回留存线帧的切片头拷贝；帧本身不可变，
// 调用方可并发 DecodeBlock。未开启 RetainBlocks 时返回 nil。
func (p *Pipeline) SnapshotFrames() [][]byte {
	p.blocksMu.Lock()
	defer p.blocksMu.Unlock()
	if len(p.frames) == 0 {
		return nil
	}
	out := make([][]byte, len(p.frames))
	copy(out, p.frames)
	return out
}

// shardIndex 用 FNV-1a 把 key 均匀映到分片。键的分布即使是
// k0000000… 这种前缀高度相似的形态也能散开（FNV 雪崩足够）。
func shardIndex(key []byte, n int) int {
	var h uint32 = 2166136261
	for _, b := range key {
		h ^= uint32(b)
		h *= 16777619
	}
	return int(h % uint32(n))
}
