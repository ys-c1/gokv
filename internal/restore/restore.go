// Package restore 全量+增量恢复：正确选点、流式回放、耗时与内存预算、并发计数。
//
// 事故背景：全量点之后挂了 40 个增量点，恢复时误选最早的点，丢了 6 小时
// 数据，且 20GB 增量回放了 90 分钟。本模块的约定：
//   - 恢复链 = 最近一次全量点 + 其后按 LSN 升序的全部增量点（恢复到最新状态）；
//   - 没有全量点明确拒绝，不退化成从最早增量点恢复；
//   - 回放缓冲有内存上限，单次恢复有耗时预算；
//   - 计数器并发安全，支持并发恢复与长期运行。
package restore

import (
	"errors"
	"hash/fnv"
	"sort"
	"sync/atomic"
	"time"
)

// 错误。
var (
	ErrNoFullPoint    = errors.New("restore: 没有全量备份点，拒绝恢复")
	ErrBudgetExceeded = errors.New("restore: 恢复耗时超过预算")
)

// Record 是一条键值记录。
type Record struct {
	Key   string
	Value []byte
}

// Point 是备份点：全量或增量，携带该点的记录与逻辑字节数。
type Point struct {
	LSN     int
	Full    bool
	Bytes   int64 // 逻辑大小（磁盘占用），用于吞吐与耗时核算
	Records []Record
}

// Plan 选出恢复链：最近一次全量点 + 其后按 LSN 升序的全部增量点。
// 输入可乱序；没有全量点时返回 ErrNoFullPoint，明确拒绝。
func Plan(points []Point) ([]Point, error) {
	sorted := make([]Point, len(points))
	copy(sorted, points)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i].LSN < sorted[j].LSN })
	lastFull := -1
	for i, p := range sorted {
		if p.Full {
			lastFull = i
		}
	}
	if lastFull < 0 {
		return nil, ErrNoFullPoint
	}
	return sorted[lastFull:], nil
}

// Metrics 是恢复计数，并发安全。
type Metrics struct {
	Restores atomic.Int64 // 完成的恢复次数
	Points   atomic.Int64 // 回放的备份点数
	Records  atomic.Int64 // 回放的记录数
	Bytes    atomic.Int64 // 回放的逻辑字节数
	MaxBatch atomic.Int64 // 回放缓冲峰值（实际占用内存）
}

// Restorer 流式回放恢复链。
type Restorer struct {
	maxBatch int64         // 回放缓冲内存上限（实际字节）
	budget   time.Duration // 单次恢复耗时预算，0 表示不限
	now      func() time.Time
	Metrics  Metrics
}

// NewRestorer maxBatch 是回放缓冲内存上限，budget 是单次恢复耗时上限。
func NewRestorer(maxBatch int64, budget time.Duration) *Restorer {
	return &Restorer{maxBatch: maxBatch, budget: budget, now: time.Now}
}

// SetClock 注入时钟，测试用。
func (r *Restorer) SetClock(now func() time.Time) { r.now = now }

// Result 是恢复结果。
type Result struct {
	State   map[string][]byte // 恢复出的最终状态
	Records int
	Bytes   int64
	Sum     uint64 // 按回放顺序的 FNV 校验和，同一条链结果确定
	Elapsed time.Duration
}

// Restore 回放恢复链。链首必须是全量点，否则返回 ErrNoFullPoint；
// 回放缓冲不超过 maxBatch（单条记录可超限）；超过 budget 返回 ErrBudgetExceeded。
func (r *Restorer) Restore(chain []Point) (Result, error) {
	if len(chain) == 0 || !chain[0].Full {
		return Result{}, ErrNoFullPoint
	}
	start := r.now()
	r.Metrics.Restores.Add(1)
	res := Result{State: make(map[string][]byte)}
	h := fnv.New64a()
	var buf int64
	// checkpoint 记录缓冲峰值、检查预算，然后清空缓冲。
	checkpoint := func() error {
		for {
			old := r.Metrics.MaxBatch.Load()
			if buf <= old || r.Metrics.MaxBatch.CompareAndSwap(old, buf) {
				break
			}
		}
		buf = 0
		if r.budget > 0 && r.now().Sub(start) > r.budget {
			return ErrBudgetExceeded
		}
		return nil
	}
	for _, p := range chain {
		r.Metrics.Points.Add(1)
		r.Metrics.Bytes.Add(p.Bytes)
		res.Bytes += p.Bytes
		for _, rec := range p.Records {
			buf += int64(len(rec.Key) + len(rec.Value))
			if r.maxBatch > 0 && buf >= r.maxBatch {
				if err := checkpoint(); err != nil {
					return Result{}, err
				}
			}
			v := make([]byte, len(rec.Value))
			copy(v, rec.Value)
			res.State[rec.Key] = v
			h.Write([]byte(rec.Key))
			h.Write(rec.Value)
			res.Records++
			r.Metrics.Records.Add(1)
		}
		if err := checkpoint(); err != nil {
			return Result{}, err
		}
	}
	res.Sum = h.Sum64()
	res.Elapsed = r.now().Sub(start)
	return res, nil
}
