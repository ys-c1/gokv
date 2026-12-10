package engine

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"gokv/internal/manifest"
	"gokv/internal/model"
	"gokv/internal/sstable"
	"gokv/internal/wal"
)

var errClosed = errors.New("engine: DB 已关闭")

// DB 是 LSM KV 引擎实例。
type DB struct {
	dir  string
	opts Options

	lock *os.File
	man  *manifest.Log

	pointerMu sync.RWMutex // 保护 active/imm/ver 指针，读路径短暂持有
	writeMu   sync.Mutex   // 串行化 WAL 追加+刷盘+mem 应用与代际轮转
	flushMu   sync.Mutex   // 串行化 flush
	compMu    sync.Mutex   // 串行化 CompactOnce
	commitMu  sync.Mutex   // 串行化清单提交（Append 含帧头/载荷两次写与 Sync）

	active *memTable
	imm    *memTable
	ver    *Version

	wal    *wal.WAL
	walGen uint64

	tables  map[uint64]*sstable.Table
	tableMu sync.Mutex

	seq        atomic.Uint64
	nextFileID atomic.Uint64

	readRing *latencyRing
	pacer    *pacer
	metrics  *Metrics

	closeCh  chan struct{}
	bgCtx    context.Context
	bgCancel context.CancelFunc
	wg       sync.WaitGroup
	flushReq chan struct{}

	pauseMu  sync.Mutex
	paused   bool
	resumeCh chan struct{}

	closed atomic.Bool

	lastCompactErrMu sync.Mutex
	lastCompactErr   error
}

// appendEdit 串行化清单提交：MANIFEST 的每条编辑是原子提交点，
// flush 与 compaction 可能在不同 goroutine 提交，必须避免分帧写交错。
func (db *DB) appendEdit(e manifest.Edit) error {
	db.commitMu.Lock()
	defer db.commitMu.Unlock()
	return db.man.Append(e)
}

// Open 打开或创建引擎并执行崩溃恢复。
func Open(dir string, opts Options) (*DB, error) {
	opts.Dir = dir
	opts.withDefaults()
	if err := os.MkdirAll(filepath.Join(dir, sstDirName), 0o755); err != nil {
		return nil, err
	}
	lock, err := acquireLock(dir)
	if err != nil {
		return nil, err
	}
	db := &DB{
		dir:      dir,
		opts:     opts,
		lock:     lock,
		tables:   map[uint64]*sstable.Table{},
		readRing: newLatencyRing(1024),
		metrics:  &Metrics{},
		closeCh:  make(chan struct{}),
		flushReq: make(chan struct{}, 1),
		resumeCh: make(chan struct{}),
	}
	db.pacer = newPacer(opts.CompactRateBytesPerSec, db.readRing)
	db.bgCtx, db.bgCancel = context.WithCancel(context.Background())

	man, err := manifest.Open(filepath.Join(dir, manifestFileName))
	if err != nil {
		_ = releaseLock(lock)
		return nil, err
	}
	db.man = man
	edits, err := man.Replay()
	if err != nil {
		_ = man.Close()
		_ = releaseLock(lock)
		return nil, fmt.Errorf("清单重放失败: %w", err)
	}
	db.ver = applyEdits(edits)
	db.nextFileID.Store(scanMaxFileID(dir) + 1)

	// 清理崩溃残留：*.tmp 与清单未引用的 .sst（未提交的整理/flush 产物）。
	referenced := map[uint64]bool{}
	for _, f := range db.allFiles() {
		referenced[f.ID] = true
	}
	if err := gcOrphans(dir, referenced); err != nil {
		_ = man.Close()
		_ = releaseLock(lock)
		return nil, err
	}

	// 打开并全量校验所有被引用的 SST。
	for _, f := range db.allFiles() {
		t, err := sstable.OpenV2(f.Path)
		if err != nil {
			_ = man.Close()
			_ = releaseLock(lock)
			return nil, fmt.Errorf("打开 SST %s: %w", f.Path, err)
		}
		if _, err := t.Verify(); err != nil {
			_ = t.Close()
			_ = man.Close()
			_ = releaseLock(lock)
			return nil, fmt.Errorf("SST 校验不一致 %s: %w", f.Path, err)
		}
		db.tables[f.ID] = t
		if f.MaxSeq == 0 {
			f.MaxSeq = t.MaxSeq()
		}
	}

	// 重放所有幸存 WAL（强杀可能留下已提交 flush 但未删除的旧代际日志；
	// 重放幂等：同一 Seq 的记录重复应用结果相同）。
	recMem := map[string]record{}
	var maxSeq uint64
	wals, err := filepath.Glob(filepath.Join(dir, walPrefix+"*"+walSuffix))
	if err != nil {
		return nil, err
	}
	sort.Strings(wals)
	for _, p := range wals {
		if err := replayWALFile(p, func(r record) {
			recMem[r.Key] = r
			if r.Seq > maxSeq {
				maxSeq = r.Seq
			}
		}); err != nil {
			_ = man.Close()
			_ = releaseLock(lock)
			return nil, fmt.Errorf("WAL 重放失败 %s: %w", p, err)
		}
	}
	db.seq.Store(maxSeq + 1)

	// 将恢复出的 WAL 记录检查点为一个 L0 SST 并提交清单，随后删除所有旧 WAL，
	// 形成干净的恢复边界（崩溃窗口内的重复记录由 Seq/归并幂等消化）。
	if len(recMem) > 0 {
		recs := make([]record, 0, len(recMem))
		for _, r := range recMem {
			recs = append(recs, r)
		}
		sortRecords(recs)
		meta, err := db.writeSST(db.bgCtx, recs, "recovery-checkpoint")
		if err != nil {
			_ = man.Close()
			_ = releaseLock(lock)
			return nil, err
		}
		if err := db.appendEdit(flushEdit(meta)); err != nil {
			_ = man.Close()
			_ = releaseLock(lock)
			return nil, err
		}
		db.ver = addFile(db.ver, meta)
		t, err := sstable.OpenV2(meta.Path)
		if err != nil {
			_ = man.Close()
			_ = releaseLock(lock)
			return nil, err
		}
		db.tables[meta.ID] = t
		for _, p := range wals {
			_ = os.Remove(p)
		}
	}

	// 全新活跃 WAL 与空 memtable。
	w, err := wal.Create(db.walPath(1))
	if err != nil {
		_ = man.Close()
		_ = releaseLock(lock)
		return nil, err
	}
	db.wal = w
	db.walGen = 1
	db.active = newMemTable(opts.MemtableBytes)

	db.wg.Add(1)
	go db.flushLoop()
	if opts.AutoCompaction {
		db.wg.Add(1)
		go db.compactLoop()
	}
	return db, nil
}

func (db *DB) walPath(gen uint64) string {
	return filepath.Join(db.dir, fmt.Sprintf("%s%06d%s", walPrefix, gen, walSuffix))
}

func (db *DB) allFiles() []*FileMeta {
	var out []*FileMeta
	out = append(out, db.ver.L0...)
	out = append(out, db.ver.L1...)
	return out
}

func applyEdits(edits []manifest.Edit) *Version {
	v := &Version{}
	for _, e := range edits {
		switch e.Kind {
		case manifest.KindFlush:
			if e.Flush != nil {
				m := metaFromEdit(e.Flush)
				m.Level = 0
				v.L0 = append(v.L0, m)
			}
		case manifest.KindCompact:
			removeIDs(v, e.Inputs)
			for i := range e.Outputs {
				m := metaFromEdit(&e.Outputs[i])
				m.Level = 1
				v.L1 = append(v.L1, m)
			}
			sort.Slice(v.L1, func(i, j int) bool { return v.L1[i].MinKey < v.L1[j].MinKey })
		}
	}
	sort.Slice(v.L0, func(i, j int) bool { return v.L0[i].ID < v.L0[j].ID })
	return v
}

func metaFromEdit(e *manifest.FileEdit) *FileMeta {
	return &FileMeta{
		ID: e.ID, Level: e.Level, Path: e.Path, MinKey: e.MinKey, MaxKey: e.MaxKey,
		Records: e.Records, Bytes: e.Bytes, MaxSeq: e.MaxSeq,
	}
}

func fileEdit(m *FileMeta) manifest.FileEdit {
	return manifest.FileEdit{
		ID: m.ID, Level: m.Level, Path: m.Path, MinKey: m.MinKey, MaxKey: m.MaxKey,
		Records: m.Records, Bytes: m.Bytes, MaxSeq: m.MaxSeq,
	}
}

func removeIDs(v *Version, ids []uint64) {
	set := map[uint64]bool{}
	for _, id := range ids {
		set[id] = true
	}
	filter := func(fs []*FileMeta) []*FileMeta {
		out := fs[:0]
		for _, f := range fs {
			if !set[f.ID] {
				out = append(out, f)
			}
		}
		return out
	}
	v.L0 = filter(v.L0)
	v.L1 = filter(v.L1)
}

func addFile(v *Version, m *FileMeta) *Version {
	if m.Level == 0 {
		v.L0 = append(v.L0, m)
		sort.Slice(v.L0, func(i, j int) bool { return v.L0[i].ID < v.L0[j].ID })
	} else {
		v.L1 = append(v.L1, m)
		sort.Slice(v.L1, func(i, j int) bool { return v.L1[i].MinKey < v.L1[j].MinKey })
	}
	return v
}

func sstPath(dir string, id uint64) string {
	return filepath.Join(dir, sstDirName, fmt.Sprintf("%06d.sst", id))
}

func sstTmpPath(dir string, id uint64) string {
	return filepath.Join(dir, sstDirName, fmt.Sprintf("%06d.tmp", id))
}

func parseSSTName(name string) (uint64, bool) {
	if !strings.HasSuffix(name, ".sst") {
		return 0, false
	}
	base := strings.TrimSuffix(name, ".sst")
	id, err := strconv.ParseUint(base, 10, 64)
	if err != nil {
		return 0, false
	}
	return id, true
}

func scanMaxFileID(dir string) uint64 {
	var max uint64
	entries, err := os.ReadDir(filepath.Join(dir, sstDirName))
	if err != nil {
		return 0
	}
	for _, e := range entries {
		if id, ok := parseSSTName(e.Name()); ok && id > max {
			max = id
		}
		if strings.HasSuffix(e.Name(), ".tmp") {
			if id, err := strconv.ParseUint(strings.TrimSuffix(e.Name(), ".tmp"), 10, 64); err == nil && id > max {
				max = id
			}
		}
	}
	return max
}

func gcOrphans(dir string, referenced map[uint64]bool) error {
	sstDir := filepath.Join(dir, sstDirName)
	entries, err := os.ReadDir(sstDir)
	if err != nil {
		return err
	}
	for _, e := range entries {
		name := e.Name()
		p := filepath.Join(sstDir, name)
		if strings.HasSuffix(name, ".tmp") {
			if err := os.Remove(p); err != nil && !os.IsNotExist(err) {
				return err
			}
			continue
		}
		if id, ok := parseSSTName(name); ok && !referenced[id] {
			if err := os.Remove(p); err != nil && !os.IsNotExist(err) {
				return err
			}
		}
	}
	return syncDir(sstDir)
}

func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

// replayWALFile 容忍末尾撕裂帧；完整帧 CRC 错误返回 model.ErrCorrupt。
func replayWALFile(path string, fn func(record)) error {
	raw, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	for off := 0; off+8 <= len(raw); {
		n := int(binaryLittleEndianUint32(raw[off : off+4]))
		sum := binaryLittleEndianUint32(raw[off+4 : off+8])
		off += 8
		if n <= 0 || off+n > len(raw) {
			break // 撕裂尾部
		}
		body := raw[off : off+n]
		if crc32IEEE(body) != sum {
			return model.ErrCorrupt
		}
		r, err := decodeRecord(body)
		if err != nil {
			return err
		}
		fn(r)
		off += n
	}
	return nil
}

// Put 写入一个键值；返回成功即表示 WAL 已追加并刷盘（强杀不丢）。
func (db *DB) Put(key string, value []byte) error {
	if key == "" {
		return model.ErrBadOption
	}
	if db.closed.Load() {
		return errClosed
	}
	seq := db.seq.Add(1)
	r := record{Seq: seq, Key: key, Value: append([]byte(nil), value...)}
	payload := encodeRecord(r)

	db.writeMu.Lock()
	if err := db.wal.Append(payload); err != nil {
		db.writeMu.Unlock()
		return err
	}
	if err := db.wal.Sync(); err != nil {
		db.writeMu.Unlock()
		return err
	}
	db.pointerMu.RLock()
	m := db.active
	db.pointerMu.RUnlock()
	if err := m.putSeq(key, value, seq); err != nil {
		db.writeMu.Unlock()
		return err
	}
	db.writeMu.Unlock()

	db.metrics.Writes.Add(1)
	db.metrics.WALBytesWritten.Add(int64(8 + len(payload)))
	if m.bytes() >= db.opts.MemtableBytes {
		db.triggerFlush()
	}
	return nil
}

// Delete 写入墓碑。
func (db *DB) Delete(key string) error {
	if key == "" {
		return model.ErrBadOption
	}
	if db.closed.Load() {
		return errClosed
	}
	seq := db.seq.Add(1)
	r := record{Seq: seq, Key: key, Deleted: true}
	payload := encodeRecord(r)

	db.writeMu.Lock()
	if err := db.wal.Append(payload); err != nil {
		db.writeMu.Unlock()
		return err
	}
	if err := db.wal.Sync(); err != nil {
		db.writeMu.Unlock()
		return err
	}
	db.pointerMu.RLock()
	m := db.active
	db.pointerMu.RUnlock()
	m.deleteSeq(key, seq)
	db.writeMu.Unlock()

	db.metrics.Writes.Add(1)
	db.metrics.WALBytesWritten.Add(int64(8 + len(payload)))
	if m.bytes() >= db.opts.MemtableBytes {
		db.triggerFlush()
	}
	return nil
}

// LoadBatch 批量装入（测试/初始化用）：所有记录一次 WAL 追加后单次刷盘，
// 然后应用到当前活跃 memtable；调用方应保证批次不超过 MemtableBytes。
func (db *DB) LoadBatch(entries []model.Entry) error {
	if db.closed.Load() {
		return errClosed
	}
	db.writeMu.Lock()
	defer db.writeMu.Unlock()
	db.pointerMu.RLock()
	m := db.active
	db.pointerMu.RUnlock()
	var walBytes int64
	for _, e := range entries {
		seq := db.seq.Add(1)
		r := record{Seq: seq, Key: e.Key, Value: e.Value, Deleted: e.Deleted}
		payload := encodeRecord(r)
		if err := db.wal.Append(payload); err != nil {
			return err
		}
		walBytes += int64(8 + len(payload))
		if e.Deleted {
			m.deleteSeq(e.Key, seq)
		} else if err := m.putSeq(e.Key, e.Value, seq); err != nil {
			return err
		}
	}
	if err := db.wal.Sync(); err != nil {
		return err
	}
	db.metrics.Writes.Add(int64(len(entries)))
	db.metrics.WALBytesWritten.Add(walBytes)
	if m.bytes() >= db.opts.MemtableBytes {
		db.triggerFlush()
	}
	return nil
}

// Get 点查：active mem → imm（轮转中的旧表）→ L0（新到旧）→ L1 区间。
func (db *DB) Get(key string) ([]byte, error) {
	start := time.Now()
	defer func() {
		db.readRing.record(time.Since(start))
		db.metrics.Reads.Add(1)
	}()
	if db.closed.Load() {
		return nil, errClosed
	}
	db.pointerMu.RLock()
	active, imm, ver := db.active, db.imm, db.ver
	db.pointerMu.RUnlock()

	if v, ok, dead := active.get(key); dead {
		return nil, model.ErrNotFound
	} else if ok {
		return v, nil
	}
	if imm != nil {
		if v, ok, dead := imm.get(key); dead {
			return nil, model.ErrNotFound
		} else if ok {
			return v, nil
		}
	}
	for i := len(ver.L0) - 1; i >= 0; i-- {
		f := ver.L0[i]
		if key < f.MinKey || key > f.MaxKey {
			continue
		}
		rec, err := db.tableGet(f, key)
		if err != nil {
			if errors.Is(err, model.ErrNotFound) {
				continue
			}
			db.metrics.ReadErrors.Add(1)
			return nil, err
		}
		if rec.Deleted {
			return nil, model.ErrNotFound
		}
		return rec.Value, nil
	}
	// L1 键区间互不重叠且按 MinKey 排序。
	j := sort.Search(len(ver.L1), func(i int) bool { return ver.L1[i].MinKey > key }) - 1
	if j >= 0 && key <= ver.L1[j].MaxKey {
		rec, err := db.tableGet(ver.L1[j], key)
		if err == nil {
			if rec.Deleted {
				return nil, model.ErrNotFound
			}
			return rec.Value, nil
		}
		if !errors.Is(err, model.ErrNotFound) {
			db.metrics.ReadErrors.Add(1)
			return nil, err
		}
	}
	return nil, model.ErrNotFound
}

func (db *DB) tableGet(f *FileMeta, key string) (*sstable.Record, error) {
	db.tableMu.Lock()
	t, ok := db.tables[f.ID]
	db.tableMu.Unlock()
	if !ok {
		var err error
		t, err = sstable.OpenV2(f.Path)
		if err != nil {
			return nil, err
		}
		db.tableMu.Lock()
		if old, ok2 := db.tables[f.ID]; ok2 {
			_ = t.Close()
			t = old
		} else {
			db.tables[f.ID] = t
		}
		db.tableMu.Unlock()
	}
	return t.Get(key)
}

func (db *DB) tableFor(f *FileMeta) (*sstable.Table, error) {
	db.tableMu.Lock()
	t, ok := db.tables[f.ID]
	db.tableMu.Unlock()
	if ok {
		return t, nil
	}
	t, err := sstable.OpenV2(f.Path)
	if err != nil {
		return nil, err
	}
	db.tableMu.Lock()
	if old, ok2 := db.tables[f.ID]; ok2 {
		_ = t.Close()
		t = old
	} else {
		db.tables[f.ID] = t
	}
	db.tableMu.Unlock()
	return t, nil
}

// Metrics 返回指标快照。
func (db *DB) Metrics() MetricsData { return db.metrics.snapshot(db.readRing) }

// ReadPercentile 返回最近读延迟分位（测试/调参用）。
func (db *DB) ReadPercentile(q float64) time.Duration { return db.readRing.percentile(q) }

// PauseCompaction 暂停整理在块边界的推进。
func (db *DB) PauseCompaction() {
	db.pauseMu.Lock()
	defer db.pauseMu.Unlock()
	if !db.paused {
		db.paused = true
		db.resumeCh = make(chan struct{})
	}
}

// ResumeCompaction 恢复整理。
func (db *DB) ResumeCompaction() {
	db.pauseMu.Lock()
	defer db.pauseMu.Unlock()
	if db.paused {
		db.paused = false
		close(db.resumeCh)
	}
}

func (db *DB) waitPause(ctx context.Context) error {
	db.pauseMu.Lock()
	ch := db.resumeCh
	paused := db.paused
	db.pauseMu.Unlock()
	if !paused {
		return nil
	}
	select {
	case <-ch:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-db.closeCh:
		return errClosed
	}
}

func (db *DB) triggerFlush() {
	select {
	case db.flushReq <- struct{}{}:
	default:
	}
}

func (db *DB) flushLoop() {
	defer db.wg.Done()
	for {
		select {
		case <-db.flushReq:
			_ = db.flushOnce(db.bgCtx)
		case <-db.closeCh:
			return
		case <-db.bgCtx.Done():
			return
		}
	}
}

func (db *DB) compactLoop() {
	defer db.wg.Done()
	interval := db.opts.CompactInterval
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-t.C:
			if db.versionL0Count() >= db.opts.L0Trigger {
				if _, err := db.CompactOnce(db.bgCtx); err != nil && !errors.Is(err, context.Canceled) {
					db.lastCompactErrMu.Lock()
					db.lastCompactErr = err
					db.lastCompactErrMu.Unlock()
				}
			}
		case <-db.closeCh:
			return
		case <-db.bgCtx.Done():
			return
		}
	}
}

func (db *DB) versionL0Count() int {
	db.pointerMu.RLock()
	defer db.pointerMu.RUnlock()
	return len(db.ver.L0)
}

// LastCompactError 返回后台循环最近一次错误。
func (db *DB) LastCompactError() error {
	db.lastCompactErrMu.Lock()
	defer db.lastCompactErrMu.Unlock()
	return db.lastCompactErr
}

// Close 停止后台循环并关闭所有句柄；会尽力做一次最终 flush。
func (db *DB) Close() error {
	if !db.closed.CompareAndSwap(false, true) {
		return nil
	}
	db.bgCancel()
	close(db.closeCh)
	db.wg.Wait()

	// 最终 flush：把活跃 mem 落盘（失败不阻断关闭，WAL 仍可恢复）。
	_ = db.flushOnce(context.Background())

	db.tableMu.Lock()
	for _, t := range db.tables {
		_ = t.Close()
	}
	db.tableMu.Unlock()
	if db.wal != nil {
		_ = db.wal.Close()
	}
	if db.man != nil {
		_ = db.man.Close()
	}
	return releaseLock(db.lock)
}
