package compacttune

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

// Hooks 是故障注入点：测试/子进程可在合并的关键阶段注入取消或强杀。
type Hooks struct {
	// CrashPhase 命中该阶段时调用 CrashFunc（子进程用它向自己发 SIGKILL）。
	CrashPhase string
	CrashFunc  func(phase string)
	// PhaseHook 在每个阶段边界调用；返回错误会中止本次合并（用于取消注入）。
	PhaseHook func(phase string) error
}

// Options 是引擎参数；零值由 DefaultOptions 补齐。
type Options struct {
	Dir                 string
	MemTableBytes       int64         // 活跃内存表字节上限，默认 2MiB
	BlockBytes          int           // SST 数据块目标大小，默认 32KiB
	L0Trigger           int           // tier0 文件数触发第一批归并，默认 4
	Fanout              int           // 同一 tier 文件数达到该值下沉，默认 4
	SABudget            float64       // 空间放大硬预算，默认 1.5
	SAAlarm             float64       // 超过该值触发全量回收，默认 1.35
	ThrottleBytesPerSec int64         // 合并写盘限速（令牌桶），0 不限；默认 48MiB/s
	Background          bool          // 是否启动后台维护循环
	Aggressive          bool          // 对比基线：每次维护都全量合并（复刻 6.8× 写放大）
	Hooks               Hooks
}

// DefaultOptions 返回带调优默认值的选项。
func DefaultOptions(dir string) Options {
	return Options{
		Dir:                 dir,
		MemTableBytes:       2 << 20,
		BlockBytes:          defaultBlockSz,
		L0Trigger:           4,
		Fanout:              4,
		SABudget:            1.5,
		SAAlarm:             1.35,
		ThrottleBytesPerSec: 48 << 20,
	}
}

// JobReport 描述一次合并/flush。
type JobReport struct {
	Kind        string
	Reason      string
	Inputs      int
	InputBytes  int64
	OutputID    uint64
	OutputBytes int64
	Records     int
	Tier        int
	Duration    time.Duration
}

// Metrics 是可观测快照。
type Metrics struct {
	UserBytes     int64            `json:"userBytes"`
	DiskWritten   int64            `json:"diskWritten"`
	OnDiskBytes   int64            `json:"onDiskBytes"`
	LiveBytes     int64            `json:"liveBytes"`
	WriteAmp      float64          `json:"writeAmp"`
	SpaceAmp      float64          `json:"spaceAmp"`
	RSSBytes      int64            `json:"rssBytes"`
	ManifestFiles int              `json:"manifestFiles"`
	TierCounts    map[int]int      `json:"tierCounts"`
	Seq           uint64           `json:"seq"`
	Flushes       int64            `json:"flushes"`
	Compactions   int64            `json:"compactions"`
	Reclaims      int64            `json:"reclaims"`
	FlushErrors   int64            `json:"flushErrors"`
	CompactErrors int64            `json:"compactErrors"`
	Compacting    bool             `json:"compacting"`
	LastError     string           `json:"lastError,omitempty"`
	Jobs          []JobReport      `json:"-"`
}

// VerifyReport 是全量校验结果。
type VerifyReport struct {
	Files   int `json:"files"`
	Blocks  int `json:"blocks"`
	Records int `json:"records"`
	WALFrames int `json:"walFrames"`
}

type flushGen struct {
	mem *memTable
	wal *walSegment
}

// Engine 是合并调优实验引擎。
type Engine struct {
	opts Options

	dir      string
	tblDir   string
	walDir   string

	writeMu sync.Mutex // 串行化前台写关键区与 mem/wal 代际切换
	mem     *memTable
	wal     *walSegment
	walGen  uint64

	manMu  sync.RWMutex
	manifest *Manifest

	seq         atomic.Uint64
	userBytes   atomic.Int64
	diskWritten atomic.Int64

	flushQ chan *flushGen
	maintMu sync.Mutex // 同一时刻只有一个维护执行者
	kick   chan struct{}

	bgCtx    context.Context
	bgCancel context.CancelFunc
	bgWG     sync.WaitGroup

	compacting   atomic.Bool
	flushes      atomic.Int64
	compactions  atomic.Int64
	reclaims     atomic.Int64
	flushErrors  atomic.Int64
	compactErrors atomic.Int64
	lastErr      atomic.String

	jobsMu sync.Mutex
	jobs   []JobReport

	throttle *throttler
	closed   atomic.Bool
}

// Open 打开/创建数据目录并完成崩溃恢复（清理孤儿临时文件、重放 WAL、
// 校验并加载 manifest）。
func Open(opts Options) (*Engine, error) {
	if opts.Dir == "" {
		return nil, errors.New("compacttune: 数据目录为空")
	}
	if opts.MemTableBytes <= 0 {
		opts.MemTableBytes = 2 << 20
	}
	if opts.L0Trigger <= 0 {
		opts.L0Trigger = 4
	}
	if opts.Fanout <= 0 {
		opts.Fanout = 4
	}
	if opts.SABudget <= 0 {
		opts.SABudget = 1.5
	}
	if opts.SAAlarm <= 0 || opts.SAAlarm >= opts.SABudget {
		opts.SAAlarm = opts.SABudget * 0.9
	}
	dir := opts.Dir
	if err := os.MkdirAll(filepath.Join(dir, "tables"), 0o755); err != nil {
		return nil, err
	}
	if err := os.MkdirAll(filepath.Join(dir, "wal"), 0o755); err != nil {
		return nil, err
	}
	e := &Engine{
		opts:     opts,
		dir:      dir,
		tblDir:   filepath.Join(dir, "tables"),
		walDir:   filepath.Join(dir, "wal"),
		flushQ:   make(chan *flushGen, 4096),
		kick:     make(chan struct{}, 1),
		throttle: newThrottler(opts.ThrottleBytesPerSec),
	}

	m, err := loadManifest(dir)
	if err != nil {
		return nil, err
	}
	e.manifest = m

	if err := e.gcOrphanTables(); err != nil {
		return nil, err
	}
	recoveryMem, walFrames, err := e.recoverWAL()
	if err != nil {
		return nil, err
	}
	// 恢复出的 WAL 记录先做成一张检查点表发布，再清空 WAL 段，
	// 保证恢复后状态同样只由 manifest 承载、崩溃窗口可重复恢复。
	if recoveryMem.len() > 0 {
		if err := e.checkpointRecoveryMem(recoveryMem); err != nil {
			return nil, fmt.Errorf("恢复检查点失败: %w", err)
		}
	}
	// 清理所有旧 WAL 段并新建活跃段。
	segs, _ := listWALSegments(dir)
	for _, p := range segs {
		_ = os.Remove(p)
	}
	e.walGen = 1
	wal, err := createWALSegment(walPath(dir, e.walGen), &e.diskWritten)
	if err != nil {
		return nil, err
	}
	e.wal = wal
	e.mem = newMemTable()
	_ = walFrames

	if opts.Background {
		e.startBackground()
	}
	return e, nil
}

// gcOrphanTables 删除 tables/ 下 manifest 未引用的文件（含 *.tmp 与强杀残留）。
func (e *Engine) gcOrphanTables() error {
	entries, err := os.ReadDir(e.tblDir)
	if err != nil {
		return err
	}
	e.manMu.RLock()
	referenced := e.manifest.referencedNames()
	e.manMu.RUnlock()
	for _, en := range entries {
		n := en.Name()
		if en.IsDir() {
			continue
		}
		if referenced[n] {
			continue
		}
		// 未被 manifest 引用的表/临时文件一律是上次崩溃的残留。
		if err := os.Remove(filepath.Join(e.tblDir, n)); err != nil && !os.IsNotExist(err) {
			return err
		}
	}
	return fsyncDir(e.tblDir)
}

// recoverWAL 修复并重放全部 WAL 段到一个内存表。
func (e *Engine) recoverWAL() (*memTable, int, error) {
	segs, err := listWALSegments(e.dir)
	if err != nil {
		return nil, 0, err
	}
	mem := newMemTable()
	frames := 0
	for _, p := range segs {
		seg, n, err := repairWAL(p, &e.diskWritten)
		if err != nil {
			return nil, frames, err
		}
		_ = seg.close()
		_, payloads, err := scanWAL(p)
		if err != nil {
			return nil, frames, err
		}
		for _, body := range payloads {
			rec, _, derr := decodeRecord(body)
			if derr != nil {
				return nil, frames, derr
			}
			mem.apply(rec)
			frames++
		}
		_ = n
	}
	return mem, frames, nil
}

// checkpointRecoveryMem 把恢复内存表写成 tier0 表并提交 manifest。
func (e *Engine) checkpointRecoveryMem(mem *memTable) error {
	recs := mem.sorted()
	return e.publishTable(recs, 0, "recovery", false)
}

// Put 写入一个键值；成功意味着 WAL 已落盘。
func (e *Engine) Put(key string, value []byte) error {
	return e.write(key, value, false)
}

// Delete 写入墓碑。
func (e *Engine) Delete(key string) error {
	return e.write(key, nil, true)
}

func (e *Engine) write(key string, value []byte, deleted bool) error {
	if e.closed.Load() {
		return ErrClosed
	}
	if key == "" {
		return errors.New("compacttune: key 不能为空")
	}
	e.writeMu.Lock()
	defer e.writeMu.Unlock()
	seq := e.seq.Add(1)
	rec := Record{Seq: seq, Key: key, Value: value, Deleted: deleted}
	frame := encodeRecord(rec)
	if err := e.wal.append(frame); err != nil {
		return err
	}
	if err := e.wal.sync(); err != nil {
		return err
	}
	e.mem.apply(rec)
	e.userBytes.Add(int64(len(key) + len(value)))
	if e.mem.byteSize() >= e.opts.MemTableBytes {
		gen := e.rotateMemLocked()
		select {
		case e.flushQ <- gen:
		default:
			// 队列满（维护严重滞后）时同步执行一次 flush 兜底。
			go func(g *flushGen) { _ = e.runFlush(context.Background(), g) }(gen)
		}
	}
	e.kickMaintenance()
	return nil
}

// rotateMemLocked 切换到新的空内存表与新 WAL 段，返回旧代际供 flush。
// 调用方必须持有 writeMu。
func (e *Engine) rotateMemLocked() *flushGen {
	old := &flushGen{mem: e.mem, wal: e.wal}
	e.walGen++
	wal, err := createWALSegment(walPath(e.dir, e.walGen), &e.diskWritten)
	if err != nil {
		// 极端情况下创建失败：保留旧段继续用，错误在下次写时暴露。
		// 这里不 panic；返回的旧 gen 仍可正常 flush。
		return old
	}
	e.wal = wal
	e.mem = newMemTable()
	return old
}

// Get 点查：内存表 + 全部表，取序列号最大的记录；墓碑/缺失返回 ErrNotFound。
func (e *Engine) Get(key string) ([]byte, error) {
	if e.closed.Load() {
		return nil, ErrClosed
	}
	best, ok := e.mem.lookup(key)
	if ok {
		if best.Deleted {
			return nil, ErrNotFound
		}
		return append([]byte(nil), best.Value...), nil
	}
	e.manMu.RLock()
	files := append([]FileMeta(nil), e.manifest.Files...)
	e.manMu.RUnlock()
	for i := len(files) - 1; i >= 0; i-- {
		r, err := OpenTable(filepath.Join(e.tblDir, files[i].Name))
		if err != nil {
			return nil, err
		}
		rec, found, err := r.Lookup(key)
		_ = r.Close()
		if err != nil {
			return nil, err
		}
		if found && rec.Seq > best.Seq {
			best = rec
			ok = true
		}
	}
	if !ok || best.Deleted {
		return nil, ErrNotFound
	}
	return append([]byte(nil), best.Value...), nil
}

// Scan 返回 [lo, hi) 内的活记录（跨内存表与全部表按序列号去重）。
func (e *Engine) Scan(lo, hi string) ([]Record, error) {
	if e.closed.Load() {
		return nil, ErrClosed
	}
	e.manMu.RLock()
	files := append([]FileMeta(nil), e.manifest.Files...)
	e.manMu.RUnlock()
	var cursors []recordCursor
	var readers []*TableReader
	for _, f := range files {
		r, err := OpenTable(filepath.Join(e.tblDir, f.Name))
		if err != nil {
			for _, rr := range readers {
				_ = rr.Close()
			}
			return nil, err
		}
		readers = append(readers, r)
		cursors = append(cursors, newTableCursor(r))
	}
	cursors = append(cursors, newMemRecordCursor(e.mem.sorted()))
	var out []Record
	err := mergeCursors(context.Background(), cursors, func(rec Record) error {
		if rec.Key >= lo && rec.Key < hi && !rec.Deleted {
			out = append(out, rec)
		}
		return nil
	}, 8192)
	for _, r := range readers {
		_ = r.Close()
	}
	if err != nil {
		return nil, err
	}
	return out, nil
}

// memRecordCursor 把内存表有序记录适配为 recordCursor。
type memRecordCursor struct {
	recs []Record
	i    int
}

func newMemRecordCursor(recs []Record) *memRecordCursor { return &memRecordCursor{recs: recs} }

func (c *memRecordCursor) next() (Record, bool, error) {
	if c.i >= len(c.recs) {
		return Record{}, false, nil
	}
	r := c.recs[c.i]
	c.i++
	return r, true, nil
}

// Flush 把当前内存表与所有排队代际落盘为 tier0 表并提交 manifest。
func (e *Engine) Flush(ctx context.Context) error {
	e.maintMu.Lock()
	defer e.maintMu.Unlock()
	for {
		select {
		case g := <-e.flushQ:
			if err := e.runFlush(ctx, g); err != nil {
				e.flushErrors.Add(1)
				e.setLastErr(err)
				return err
			}
		default:
			goto drained
		}
	}
drained:
	e.writeMu.Lock()
	var g *flushGen
	if e.mem.len() > 0 {
		g = e.rotateMemLocked()
	}
	e.writeMu.Unlock()
	if g != nil {
		if err := e.runFlush(ctx, g); err != nil {
			e.flushErrors.Add(1)
			e.setLastErr(err)
			return err
		}
	}
	return nil
}

// Drain 执行所有当前可做的维护步骤（排队 flush + 规划出的合并），直到没有工作。
func (e *Engine) Drain(ctx context.Context) error {
	e.maintMu.Lock()
	defer e.maintMu.Unlock()
	for {
		progress, err := e.maintenanceStep(ctx)
		if err != nil {
			return err
		}
		if !progress {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}
	}
}

// WaitIdle 等待维护队列排空（用于测试/checkpoint）。
func (e *Engine) WaitIdle(ctx context.Context) error {
	return e.Drain(ctx)
}

// MaintenanceOnce 执行一步维护（供外部驱动）。
func (e *Engine) MaintenanceOnce(ctx context.Context) (bool, error) {
	e.maintMu.Lock()
	defer e.maintMu.Unlock()
	return e.maintenanceStep(ctx)
}

func (e *Engine) maintenanceStep(ctx context.Context) (bool, error) {
	// 1) 优先处理 rotate 时入队的 flush 代际。
	select {
	case g := <-e.flushQ:
		if err := e.runFlush(ctx, g); err != nil {
			e.flushErrors.Add(1)
			e.setLastErr(err)
			return true, nil // 保留进度语义：错误已记账，继续尝试后续工作
		}
		return true, nil
	default:
	}
	// 2) 规划并执行一个合并作业。
	m := e.snapshotManifest()
	sa := e.spaceAmplification(ctx, m)
	job := e.planJob(m, sa)
	if job == nil {
		return false, nil
	}
	if err := e.runCompaction(ctx, job); err != nil {
		if errors.Is(err, ErrCancelled) {
			return false, err
		}
		e.compactErrors.Add(1)
		e.setLastErr(err)
		return true, nil
	}
	return true, nil
}

func (e *Engine) startBackground() {
	e.bgCtx, e.bgCancel = context.WithCancel(context.Background())
	e.bgWG.Add(1)
	go func() {
		defer e.bgWG.Done()
		// 周期性兜底 + kick 驱动。
		ticker := time.NewTicker(20 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-e.bgCtx.Done():
				return
			case <-e.kick:
			case <-ticker.C:
			}
			// 排空当前所有维护工作；出错已在内部记账。
			_ = e.Drain(e.bgCtx)
		}
	}()
}

// Close 停止后台循环、flush 内存表并关闭 WAL。
func (e *Engine) Close() error {
	if e.closed.Swap(true) {
		return nil
	}
	if e.bgCancel != nil {
		e.bgCancel()
		e.bgWG.Wait()
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	_ = e.Flush(ctx)
	e.writeMu.Lock()
	err := e.wal.close()
	e.writeMu.Unlock()
	return err
}

func (e *Engine) kickMaintenance() {
	select {
	case e.kick <- struct{}{}:
	default:
	}
}

func (e *Engine) setLastErr(err error) {
	if err != nil {
		e.lastErr.Store(err.Error())
	}
}

func (e *Engine) snapshotManifest() *Manifest {
	e.manMu.RLock()
	defer e.manMu.RUnlock()
	cp := &Manifest{Magic: e.manifest.Magic, CRC: e.manifest.CRC, NextID: e.manifest.NextID}
	cp.Files = append([]FileMeta(nil), e.manifest.Files...)
	return cp
}

func (e *Engine) storeManifest(m *Manifest) {
	e.manMu.Lock()
	defer e.manMu.Unlock()
	e.manifest = m
}

// Compacting 返回当前是否有合并在跑（供延迟采样打标）。
func (e *Engine) Compacting() bool { return e.compacting.Load() }

// Metrics 采集快照；liveBytes 非零时计算 SA/WA。
func (e *Engine) Metrics(ctx context.Context, computeLive bool) Metrics {
	m := e.snapshotManifest()
	var onDisk int64
	tier := map[int]int{}
	for _, f := range m.Files {
		onDisk += f.Size
		tier[f.Tier]++
	}
	if e.wal != nil {
		onDisk += e.wal.size()
	}
	dw := e.diskWritten.Load()
	um := e.userBytes.Load()
	mt := Metrics{
		UserBytes:     um,
		DiskWritten:   dw,
		OnDiskBytes:   onDisk,
		ManifestFiles: len(m.Files),
		TierCounts:    tier,
		Seq:           e.seq.Load(),
		Flushes:       e.flushes.Load(),
		Compactions:   e.compactions.Load(),
		Reclaims:      e.reclaims.Load(),
		FlushErrors:   e.flushErrors.Load(),
		CompactErrors: e.compactErrors.Load(),
		Compacting:    e.compacting.Load(),
		LastError:      e.lastErr.Load(),
	}
	if um > 0 {
		mt.WriteAmp = float64(dw) / float64(um)
	}
	if computeLive {
		if live := e.liveBytes(ctx, m); live > 0 {
			mt.LiveBytes = live
			mt.SpaceAmp = float64(onDisk) / float64(live)
		}
	}
	mt.RSSBytes = readRSS()
	e.jobsMu.Lock()
	mt.Jobs = append([]JobReport(nil), e.jobs...)
	e.jobsMu.Unlock()
	return mt
}

// spaceAmplification 供规划器使用：物理字节 / 活数据字节。
func (e *Engine) spaceAmplification(ctx context.Context, m *Manifest) float64 {
	var onDisk int64
	for _, f := range m.Files {
		onDisk += f.Size
	}
	if e.wal != nil {
		onDisk += e.wal.size()
	}
	live := e.liveBytes(ctx, m)
	if live <= 0 {
		return 0
	}
	return float64(onDisk) / float64(live)
}

// liveBytes 流式归并全部表 + 内存表，统计活记录字节。
func (e *Engine) liveBytes(ctx context.Context, m *Manifest) int64 {
	var readers []*TableReader
	var cursors []recordCursor
	for _, f := range m.Files {
		r, err := OpenTable(filepath.Join(e.tblDir, f.Name))
		if err != nil {
			for _, rr := range readers {
				_ = rr.Close()
			}
			return 0
		}
		readers = append(readers, r)
		cursors = append(cursors, newTableCursor(r))
	}
	cursors = append(cursors, newMemRecordCursor(e.mem.sorted()))
	var live int64
	err := mergeCursors(ctx, cursors, func(rec Record) error {
		if !rec.Deleted {
			live += int64(len(rec.Key) + len(rec.Value))
		}
		return nil
	}, 16384)
	for _, r := range readers {
		_ = r.Close()
	}
	if err != nil {
		return 0
	}
	return live
}

// Verify 校验所有 manifest 表的块 CRC 并扫描 WAL 帧。
func (e *Engine) Verify() (*VerifyReport, error) {
	m := e.snapshotManifest()
	rep := &VerifyReport{Files: len(m.Files)}
	for _, f := range m.Files {
		r, err := OpenTable(filepath.Join(e.tblDir, f.Name))
		if err != nil {
			return rep, err
		}
		blocks, records, err := r.VerifyChecksums()
		_ = r.Close()
		if err != nil {
			return rep, err
		}
		rep.Blocks += blocks
		rep.Records += records
	}
	segs, err := listWALSegments(e.dir)
	if err == nil {
		for _, p := range segs {
			_, payloads, err := scanWAL(p)
			if err != nil {
				return rep, err
			}
			rep.WALFrames += len(payloads)
		}
	}
	return rep, nil
}

// recordJob 保存作业报告。
func (e *Engine) recordJob(j JobReport) {
	e.jobsMu.Lock()
	e.jobs = append(e.jobs, j)
	e.jobsMu.Unlock()
}

// sortedFileMetas 按 ID 排序的副本。
func sortedFileMetas(fs []FileMeta) []FileMeta {
	out := append([]FileMeta(nil), fs...)
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}
