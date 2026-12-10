package prefetch

import (
	"fmt"
	"math/rand"
	"sync"
	"sync/atomic"
	"time"
)

// synthSource 是按需生成定长块的块设备：不预分配大数据集，
// 任意块号都返回由块号决定的确定性内容，便于一致性比对与内存边界测试。
type synthSource struct {
	blockSize int
	latency   time.Duration
	reads     atomic.Int64
	writeMu   sync.Mutex
	written   map[int64][]byte
}

func newSynthSource(blockSize int, latency time.Duration) *synthSource {
	return &synthSource{blockSize: blockSize, latency: latency, written: map[int64][]byte{}}
}

// pattern 生成块 id 对应的确定性内容；前 8 字节写块号，其余填充固定模式，
// 这样任何缓存副本与设备直读都能逐字节比对。
func (s *synthSource) pattern(id int64) []byte {
	b := make([]byte, s.blockSize)
	for i := 0; i < 8 && i < s.blockSize; i++ {
		b[i] = byte(id >> (uint(8 * i)))
	}
	for i := 8; i < s.blockSize; i++ {
		b[i] = byte(0xA5) ^ byte(i&0xFF) ^ byte(id&0xFF)
	}
	return b
}

func (s *synthSource) ReadBlock(id int64) ([]byte, error) {
	s.reads.Add(1)
	if s.latency > 0 {
		time.Sleep(s.latency)
	}
	s.writeMu.Lock()
	if w, ok := s.written[id]; ok {
		s.writeMu.Unlock()
		return append([]byte(nil), w...), nil
	}
	s.writeMu.Unlock()
	return s.pattern(id), nil
}

func (s *synthSource) WriteBlock(id int64, data []byte) error {
	s.writeMu.Lock()
	s.written[id] = append([]byte(nil), data...)
	s.writeMu.Unlock()
	return nil
}

// memDevice 是预分配的内存块设备（用于并发读写一致性测试）。
type memDevice struct {
	mu          sync.RWMutex
	blocks      map[int64][]byte
	size        int
	readLatency time.Duration
	reads       atomic.Int64
	writes      atomic.Int64
}

func newMemDevice(nBlocks, blockSize int, seed int64) *memDevice {
	d := &memDevice{blocks: make(map[int64][]byte, nBlocks), size: blockSize}
	rng := rand.New(rand.NewSource(seed))
	for i := 0; i < nBlocks; i++ {
		b := make([]byte, blockSize)
		_, _ = rng.Read(b)
		d.blocks[int64(i)] = b
	}
	return d
}

func (d *memDevice) ReadBlock(id int64) ([]byte, error) {
	d.reads.Add(1)
	if d.readLatency > 0 {
		time.Sleep(d.readLatency)
	}
	d.mu.RLock()
	b, ok := d.blocks[id]
	d.mu.RUnlock()
	if !ok {
		return nil, fmt.Errorf("%w: id=%d", ErrBlockNotFound, id)
	}
	return append([]byte(nil), b...), nil
}

func (d *memDevice) WriteBlock(id int64, data []byte) error {
	d.writes.Add(1)
	d.mu.Lock()
	defer d.mu.Unlock()
	if _, ok := d.blocks[id]; !ok {
		return fmt.Errorf("%w: id=%d", ErrBlockNotFound, id)
	}
	d.blocks[id] = append([]byte(nil), data...)
	return nil
}

func (d *memDevice) directRead(id int64) ([]byte, error) {
	d.mu.RLock()
	b, ok := d.blocks[id]
	d.mu.RUnlock()
	if !ok {
		return nil, fmt.Errorf("%w: id=%d", ErrBlockNotFound, id)
	}
	return append([]byte(nil), b...), nil
}

// burstTrace 生成“低顺序度 + 突发顺序流”的访问序列：
// 每个回合以 sEp 概率开始一段长度均值约 meanRun 的同向顺序流，
// 否则发起一次均匀随机读。返回序列与实测相邻访问比例（顺序度）。
//
// 这正是题面 ρ=0.05 随机读负载的结构：绝大多数访问互不相邻，
// 少量顺序访问以短流形式出现——自适应预取只应在这些流里发力。
func burstTrace(n int, sEp float64, meanRun int, seed int64, universe int64) ([]int64, float64) {
	rng := rand.New(rand.NewSource(seed))
	trace := make([]int64, 0, n)
	for len(trace) < n {
		if rng.Float64() < sEp {
			// 几何长度：均值约 meanRun，截断到 [1,12]。
			L := 1 + int(rng.ExpFloat64()*float64(meanRun-1))
			if L < 1 {
				L = 1
			}
			if L > 12 {
				L = 12
			}
			cur := int64(rng.Int63n(universe-64)) + 32
			dir := int64(1)
			if rng.Float64() < 0.9 {
				dir = 1
			} else {
				dir = -1
			}
			for k := 0; k < L && len(trace) < n; k++ {
				trace = append(trace, cur)
				cur += dir
			}
		} else {
			trace = append(trace, rng.Int63n(universe))
		}
	}
	adj := 0
	for i := 1; i < len(trace); i++ {
		if a, b := trace[i-1], trace[i]; a-b == 1 || b-a == 1 {
			adj++
		}
	}
	return trace, float64(adj) / float64(len(trace)-1)
}

// atomicObserver 用原子计数独立记录引擎事件，用于和 Stats 交叉核对。
type atomicObserver struct {
	demand atomic.Int64
	hit    atomic.Int64
	issued atomic.Int64
	used   atomic.Int64
	wasted atomic.Int64
}

func (o *atomicObserver) on(ev Event) {
	switch ev.Type {
	case EventDemand:
		o.demand.Add(1)
		if ev.Hit {
			o.hit.Add(1)
		}
	case EventPrefetchIssued:
		o.issued.Add(1)
	case EventPrefetchUsed:
		o.used.Add(1)
	case EventPrefetchWasted:
		o.wasted.Add(1)
	}
}
