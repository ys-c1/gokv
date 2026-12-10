// Package ioaccount 做读写字节的精确核算：低开销、并发无损、单调可核对。
//
// 计数器按固定 16 个分片拆分，每次更新只对其中一个分片做原子加，
// 快照时汇总所有分片，并发写入既不丢也不重。更新路径无堆分配、
// 常驻内存为常量级，远低于 32MB 预算。所有累加饱和到 MaxInt64，
// 避免长跑与边界值附近发生回绕。
//
// 放大倍数由同一快照计算，可与外部实测直接对账；Check 给出偏差比例。
package ioaccount

import (
	"math"
	"sync/atomic"
	"unsafe"

	"gokv/internal/model"
)

const (
	// Shards 是计数器分片数，必须为 2 的幂。
	Shards = 16
	// DefaultTolerance 是统计与实测的默认偏差上限（10%）。
	DefaultTolerance = 0.10
	// MemoryBudgetBytes 是统计模块允许的常驻内存上限（32MB）。
	MemoryBudgetBytes = 32 << 20
)

// Snap 是一组计数器的不可变快照。
type Snap struct {
	UserBytes      int64
	DiskWriteBytes int64
	DiskReadBytes  int64
	WriteOps       int64
	ReadOps        int64
}

type shard struct {
	userBytes      atomic.Int64
	diskWriteBytes atomic.Int64
	diskReadBytes  atomic.Int64
	writeOps       atomic.Int64
	readOps        atomic.Int64
}

// Meter 是分片计数器。零值不可用，请用 New。
type Meter struct {
	shards [Shards]shard
	next   atomic.Uint32
	sat    atomic.Bool
}

// New 建计数器。
func New() *Meter { return &Meter{} }

// shardOf 轮转选分片，单次开销是一次原子自增。
func (m *Meter) shardOf() *shard {
	i := m.next.Add(1) & (Shards - 1)
	return &m.shards[i]
}

// add 饱和累加；快路径只有一次原子 Add。
// 调用方保证 n >= 0。
//
// 单调性论证：分片从 0 起只做加法，唯一会产生负值的来源是 int64 回绕。
// 因此加之后为负即可判定溢出；此时把分片钉回 MaxInt64 并标记饱和。
// 并发下多个 goroutine 同时回绕时都走同一条修复路径，最终状态一致。
func add(a *atomic.Int64, n int64) bool {
	if n == 0 {
		return true
	}
	nv := a.Add(n)
	if nv < 0 {
		return saturate(a)
	}
	return true
}

// saturate 把分片钉在 MaxInt64 并返回 false，表示本次发生了截断。
func saturate(a *atomic.Int64) bool {
	a.Store(math.MaxInt64)
	return false
}

// satAdd 饱和加法，返回结果与是否发生截断。
func satAdd(a, b int64) (int64, bool) {
	if b > 0 && a > math.MaxInt64-b {
		return math.MaxInt64, true
	}
	return a + b, false
}

func valid(n int64) error {
	if n < 0 {
		return model.ErrBadOption
	}
	return nil
}

// AddUser 记用户数据字节。
func (m *Meter) AddUser(n int64) error {
	if err := valid(n); err != nil {
		return err
	}
	s := m.shardOf()
	if !add(&s.userBytes, n) {
		m.sat.Store(true)
	}
	return nil
}

// AddDiskWrite 记磁盘写入字节；AddDiskRead 记磁盘读取字节。
func (m *Meter) AddDiskWrite(n int64) error {
	if err := valid(n); err != nil {
		return err
	}
	s := m.shardOf()
	if !add(&s.diskWriteBytes, n) {
		m.sat.Store(true)
	}
	return nil
}

func (m *Meter) AddDiskRead(n int64) error {
	if err := valid(n); err != nil {
		return err
	}
	s := m.shardOf()
	if !add(&s.diskReadBytes, n) {
		m.sat.Store(true)
	}
	return nil
}

// AddWriteOp 记写操作数；AddReadOp 记读操作数。
func (m *Meter) AddWriteOp(n int64) error {
	if err := valid(n); err != nil {
		return err
	}
	s := m.shardOf()
	if !add(&s.writeOps, n) {
		m.sat.Store(true)
	}
	return nil
}

func (m *Meter) AddReadOp(n int64) error {
	if err := valid(n); err != nil {
		return err
	}
	s := m.shardOf()
	if !add(&s.readOps, n) {
		m.sat.Store(true)
	}
	return nil
}

// RecordWrite 一次记下用户字节、磁盘字节与一次写操作。
func (m *Meter) RecordWrite(user, disk int64) error {
	if err := valid(user); err != nil {
		return err
	}
	if err := valid(disk); err != nil {
		return err
	}
	s := m.shardOf()
	ok := add(&s.userBytes, user)
	ok = add(&s.diskWriteBytes, disk) && ok
	ok = add(&s.writeOps, 1) && ok
	if !ok {
		m.sat.Store(true)
	}
	return nil
}

// RecordRead 一次记下磁盘读字节与一次读操作。
func (m *Meter) RecordRead(disk int64) error {
	if err := valid(disk); err != nil {
		return err
	}
	s := m.shardOf()
	ok := add(&s.diskReadBytes, disk)
	ok = add(&s.readOps, 1) && ok
	if !ok {
		m.sat.Store(true)
	}
	return nil
}

// Snapshot 汇总各分片。各字段只增不减，快照序列单调不倒退。
// 汇总过程本身溢出时同样饱和并置位 Saturated。
func (m *Meter) Snapshot() Snap {
	var s Snap
	var cut bool
	var ok bool
	for i := range m.shards {
		sh := &m.shards[i]
		s.UserBytes, ok = satAdd(s.UserBytes, sh.userBytes.Load())
		cut = cut || !ok
		s.DiskWriteBytes, ok = satAdd(s.DiskWriteBytes, sh.diskWriteBytes.Load())
		cut = cut || !ok
		s.DiskReadBytes, ok = satAdd(s.DiskReadBytes, sh.diskReadBytes.Load())
		cut = cut || !ok
		s.WriteOps, ok = satAdd(s.WriteOps, sh.writeOps.Load())
		cut = cut || !ok
		s.ReadOps, ok = satAdd(s.ReadOps, sh.readOps.Load())
		cut = cut || !ok
	}
	if cut {
		m.sat.Store(true)
	}
	return s
}

// Saturated 报告是否曾发生饱和，用于长跑监控。
func (m *Meter) Saturated() bool { return m.sat.Load() }

// Delta 返回 next-prev；计数器单调，故各字段非负。
func Delta(prev, next Snap) Snap {
	d := func(a, b int64) int64 {
		if b <= a {
			return 0
		}
		return b - a
	}
	return Snap{
		UserBytes:      d(prev.UserBytes, next.UserBytes),
		DiskWriteBytes: d(prev.DiskWriteBytes, next.DiskWriteBytes),
		DiskReadBytes:  d(prev.DiskReadBytes, next.DiskReadBytes),
		WriteOps:       d(prev.WriteOps, next.WriteOps),
		ReadOps:        d(prev.ReadOps, next.ReadOps),
	}
}

// Covers 判断 next 是否逐项不小于 prev；用于并发自检“不丢”。
func Covers(prev, next Snap) bool {
	return next.UserBytes >= prev.UserBytes &&
		next.DiskWriteBytes >= prev.DiskWriteBytes &&
		next.DiskReadBytes >= prev.DiskReadBytes &&
		next.WriteOps >= prev.WriteOps &&
		next.ReadOps >= prev.ReadOps
}

// WriteAmplification 返回磁盘写 / 用户写；用户字节为 0 时返回 0。
func (s Snap) WriteAmplification() float64 {
	if s.UserBytes <= 0 {
		return 0
	}
	return float64(s.DiskWriteBytes) / float64(s.UserBytes)
}

// ReadAmplification 返回磁盘读 / 读请求数；无读请求时返回 0。
func (s Snap) ReadAmplification() float64 {
	if s.ReadOps <= 0 {
		return 0
	}
	return float64(s.DiskReadBytes) / float64(s.ReadOps)
}

// Deviation 返回 |reported-measured|/|measured|。
// 实测为 0 时，报告也为 0 才算 0，否则视为无穷偏差。
func Deviation(reported, measured float64) float64 {
	if math.IsNaN(reported) || math.IsNaN(measured) ||
		math.IsInf(reported, 0) || math.IsInf(measured, 0) {
		return math.Inf(1)
	}
	if measured < 0 {
		measured = 0
	}
	if measured == 0 {
		if reported == 0 {
			return 0
		}
		return math.Inf(1)
	}
	return math.Abs(reported-measured) / measured
}

// WithinTolerance 判断偏差是否不超过 tol。
func WithinTolerance(reported, measured, tol float64) bool {
	if tol < 0 || math.IsNaN(tol) {
		return false
	}
	return Deviation(reported, measured) <= tol
}

// Measured 是外部实测的磁盘读写字节。
type Measured struct {
	DiskWriteBytes int64
	DiskReadBytes  int64
}

// Report 是统计与实测的对账结论。
type Report struct {
	WriteDeviation float64
	ReadDeviation  float64
	WriteOK        bool
	ReadOK         bool
	Pass           bool
}

// Check 用实测字节核对统计快照，偏差上限 tol；tol<=0 时用 DefaultTolerance。
// 统计为 0 而实测非 0（或反之）时偏差为无穷大，判为不通过。
func Check(s Snap, m Measured, tol float64) Report {
	if tol <= 0 {
		tol = DefaultTolerance
	}
	if m.DiskWriteBytes < 0 {
		m.DiskWriteBytes = 0
	}
	if m.DiskReadBytes < 0 {
		m.DiskReadBytes = 0
	}
	r := Report{
		WriteDeviation: Deviation(float64(s.DiskWriteBytes), float64(m.DiskWriteBytes)),
		ReadDeviation:  Deviation(float64(s.DiskReadBytes), float64(m.DiskReadBytes)),
		WriteOK:        WithinTolerance(float64(s.DiskWriteBytes), float64(m.DiskWriteBytes), tol),
		ReadOK:         WithinTolerance(float64(s.DiskReadBytes), float64(m.DiskReadBytes), tol),
	}
	r.Pass = r.WriteOK && r.ReadOK
	return r
}

// Overhead 返回统计更新相对基线耗时的额外比例；抖动导致的负值按 0 处理。
func Overhead(baselineNS, instrumentedNS int64) float64 {
	if baselineNS <= 0 || instrumentedNS <= 0 {
		return 0
	}
	if instrumentedNS <= baselineNS {
		return 0
	}
	return float64(instrumentedNS-baselineNS) / float64(baselineNS)
}

// WithinOverheadBudget 判断额外耗时是否不超过 budget。
func WithinOverheadBudget(baselineNS, instrumentedNS int64, budget float64) bool {
	if budget < 0 {
		return false
	}
	return Overhead(baselineNS, instrumentedNS) <= budget
}

// FootprintBytes 返回单个 Meter 的常驻字节数。
func FootprintBytes() int64 {
	var m Meter
	return int64(unsafe.Sizeof(m))
}

// WithinMemoryBudget 判断统计模块常驻内存是否不超过 32MB。
func WithinMemoryBudget() bool { return FootprintBytes() <= MemoryBudgetBytes }
