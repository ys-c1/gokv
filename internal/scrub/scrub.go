// Package scrub 做后台坏块校验：全量扫描不漏报、在线读让路、
// 分片并行控时长、读后校验与不可变块保证并发一致。
package scrub

import (
	"hash/crc32"
	"sort"
	"sync"
	"sync/atomic"

	"gokv/internal/model"
)

// Block 是不可变数据块：数据与校验和一起发布，发布后不再原地改写。
type Block struct {
	ID      int
	Data    []byte
	Sum     uint32
	Replica []byte // 冗余副本，可用于坏块重建
}

// NewBlock 计算校验和并复制一份数据，避免调用方后续修改影响块内容。
func NewBlock(id int, data []byte) Block {
	cp := append([]byte(nil), data...)
	return Block{ID: id, Data: cp, Sum: crc32.ChecksumIEEE(cp)}
}

// WithReplica 附上冗余副本（同样做防御性拷贝）。
func (b Block) WithReplica(r []byte) Block {
	b.Replica = append([]byte(nil), r...)
	return b
}

// Verify 重算校验和，任何字节翻转都能被发现，不存在“静默坏块”。
func (b Block) Verify() bool { return crc32.ChecksumIEEE(b.Data) == b.Sum }

// Corrupt 人为翻转字节且不改校验和，模拟介质坏块。
func Corrupt(b Block, pos int) Block {
	out := Block{ID: b.ID, Data: append([]byte(nil), b.Data...), Sum: b.Sum, Replica: append([]byte(nil), b.Replica...)}
	if pos >= 0 && pos < len(out.Data) {
		out.Data[pos] ^= 0xff
	}
	return out
}

// Store 用原子指针持有当前块集合。替换整块发布、绝不原地改写，
// 并发读者要么看到旧版本要么看到新版本，不会读到撕裂内容。
type Store struct {
	cur    atomic.Pointer[[]Block]
	nextID atomic.Int64
}

// NewStore 建存储并复制入参块。
func NewStore(bs []Block) *Store {
	cp := append([]Block(nil), bs...)
	s := &Store{}
	s.cur.Store(&cp)
	return s
}

// Snapshot 返回当前版本的块切片（只读，调用方不得修改）。
func (s *Store) Snapshot() []Block { return *s.cur.Load() }

// Replace 用新块原子替换同 ID 旧块，其余块保持不变；返回未找到的块 ID。
// 新块整体发布，读者不会看到半更新状态。
func (s *Store) Replace(nb Block) (int, bool) {
	for {
		oldPtr := s.cur.Load()
		old := *oldPtr
		next := append([]Block(nil), old...)
		idx := -1
		for i := range next {
			if next[i].ID == nb.ID {
				idx = i
				break
			}
		}
		if idx < 0 {
			return nb.ID, false
		}
		next[idx] = nb
		if s.cur.CompareAndSwap(oldPtr, &next) {
			return nb.ID, true
		}
	}
}

// Read 读块并强制校验：校验失败绝不返回错误内容，
// 有健康副本时重建返回，否则返回 model.ErrCorrupt。
func (s *Store) Read(id int) (Block, error) {
	for _, b := range s.Snapshot() {
		if b.ID != id {
			continue
		}
		if b.Verify() {
			return b, nil
		}
		if len(b.Replica) > 0 && crc32.ChecksumIEEE(b.Replica) == b.Sum {
			return Block{ID: b.ID, Data: append([]byte(nil), b.Replica...), Sum: b.Sum, Replica: append([]byte(nil), b.Replica...)}, nil
		}
		return Block{}, model.ErrCorrupt
	}
	return Block{}, model.ErrNotFound
}

// BadBlock 记录一处坏块。
type BadBlock struct {
	BlockID int
	Reason  string
}

// Report 是一次扫描的完整结果。坏块必须全量记录，不能只留第一个。
type Report struct {
	Scanned int
	Bad     []BadBlock
}

// Healthy 判断是否零坏块。
func (r Report) Healthy() bool { return len(r.Bad) == 0 }

// BadIDs 返回排序后的坏块 ID，便于断言零遗漏。
func (r Report) BadIDs() []int {
	ids := make([]int, 0, len(r.Bad))
	for _, b := range r.Bad {
		ids = append(ids, b.BlockID)
	}
	sort.Ints(ids)
	return ids
}

// Scan 全量扫描，不短路、不在首个坏块处停止——这是“坏块零遗漏”的关键。
// 每个块都校验，所有坏块逐一进报告。
func Scan(bs []Block) Report {
	r := Report{}
	for _, b := range bs {
		r.Scanned++
		if !b.Verify() {
			r.Bad = append(r.Bad, BadBlock{BlockID: b.ID, Reason: "checksum mismatch"})
		}
	}
	return r
}

// Cursor 是断点续扫的偏移量。
type Cursor struct{ At int }

// ScanFrom 从游标位置继续扫一个批次，返回报告与推进后的新游标。
// 中断重跑只补未扫区间，已确认的坏块记录由调用方与历史报告合并。
func ScanFrom(bs []Block, c Cursor, batch int) (Report, Cursor) {
	if batch <= 0 {
		batch = len(bs)
	}
	end := c.At + batch
	if end > len(bs) {
		end = len(bs)
	}
	r := Report{}
	for i := c.At; i < end; i++ {
		r.Scanned++
		if !bs[i].Verify() {
			r.Bad = append(r.Bad, BadBlock{BlockID: bs[i].ID, Reason: "checksum mismatch"})
		}
	}
	return r, Cursor{At: end}
}

// Merge 合并多份报告（分片结果或续扫历史），去重后按块 ID 排序。
func Merge(reports ...Report) Report {
	out := Report{}
	seen := map[int]bool{}
	for _, r := range reports {
		out.Scanned += r.Scanned
		for _, b := range r.Bad {
			if seen[b.BlockID] {
				continue
			}
			seen[b.BlockID] = true
			out.Bad = append(out.Bad, b)
		}
	}
	sort.Slice(out.Bad, func(i, j int) bool { return out.Bad[i].BlockID < out.Bad[j].BlockID })
	return out
}

// ScanPlan 是并行扫描计划。
type ScanPlan struct {
	Workers    int
	BytesEach  int
	EstSeconds int
	Feasible   bool
}

// MakePlan 按单 worker 吞吐估算并行度与时长。
// deadlineSec 内扫不完时 Feasible=false，调用方必须加 worker 而非降数据量。
func MakePlan(totalBytes, bytesPerSecPerWorker, deadlineSec int) (ScanPlan, error) {
	if totalBytes < 0 || bytesPerSecPerWorker <= 0 || deadlineSec <= 0 {
		return ScanPlan{}, model.ErrBadOption
	}
	need := totalBytes / bytesPerSecPerWorker
	if totalBytes%bytesPerSecPerWorker != 0 {
		need++
	}
	w := need / deadlineSec
	if need%deadlineSec != 0 {
		w++
	}
	if w < 1 {
		w = 1
	}
	each := totalBytes / w
	if totalBytes%w != 0 {
		each++
	}
	est := each / bytesPerSecPerWorker
	if each%bytesPerSecPerWorker != 0 {
		est++
	}
	return ScanPlan{Workers: w, BytesEach: each, EstSeconds: est, Feasible: est <= deadlineSec}, nil
}

// ShardScan 把块切片均分给 workers 个 goroutine 并行校验。
// 每个 worker 独立扫描自己的完整分片、不短路，结果合并后坏块一个不漏。
func ShardScan(bs []Block, workers int) (Report, error) {
	if workers <= 0 {
		return Report{}, model.ErrBadOption
	}
	if workers > len(bs) {
		workers = len(bs)
	}
	if workers == 0 {
		return Report{}, nil
	}
	parts := make([]Report, workers)
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		start := w * len(bs) / workers
		end := (w + 1) * len(bs) / workers
		wg.Add(1)
		go func(idx, lo, hi int) {
			defer wg.Done()
			parts[idx] = Scan(bs[lo:hi])
		}(w, start, end)
	}
	wg.Wait()
	return Merge(parts...), nil
}

// Scheduler 是前台优先的 IO 预算调度器：每个 tick 先满足在线读预留，
// 剩余预算才给后台校验；预算耗尽时后台必须让路（Yield 阻塞等待下一 tick）。
type Scheduler struct {
	budgetPerTick int
	reserve       int
	mu            sync.Mutex
	budget        int
	foreground    []int // 前台读耗时样本（模拟单位）
}

// NewScheduler 建调度器，reserve 为每 tick 给在线读保留的预算。
func NewScheduler(budgetPerTick, reserve int) (*Scheduler, error) {
	if budgetPerTick <= 0 || reserve < 0 || reserve > budgetPerTick {
		return nil, model.ErrBadOption
	}
	return &Scheduler{budgetPerTick: budgetPerTick, reserve: reserve, budget: budgetPerTick}, nil
}

// Foreground 模拟一次在线读消耗 n 个预算并记录耗时。
func (s *Scheduler) Foreground(n int) {
	s.mu.Lock()
	s.budget -= n
	s.foreground = append(s.foreground, n)
	s.mu.Unlock()
}

// Background 后台任务尝试申请 n 个预算；不足时本轮放弃（返回 false），
// 由 Yield 等下一 tick，绝不与在线读抢占。
func (s *Scheduler) Background(n int) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	avail := s.budget - s.reserve
	if n <= 0 || n > avail {
		return false
	}
	s.budget -= n
	return true
}

// Tick 补充下一周期预算。
func (s *Scheduler) Tick() {
	s.mu.Lock()
	s.budget = s.budgetPerTick
	s.mu.Unlock()
}

// ForegroundP99 返回在线读耗时的 p99（样本数即位置，向上取整）。
func (s *Scheduler) ForegroundP99() int {
	s.mu.Lock()
	samples := append([]int(nil), s.foreground...)
	s.mu.Unlock()
	if len(samples) == 0 {
		return 0
	}
	sort.Ints(samples)
	idx := len(samples) * 99 / 100
	if idx >= len(samples) {
		idx = len(samples) - 1
	}
	return samples[idx]
}
