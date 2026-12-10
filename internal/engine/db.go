package engine

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"gokv/internal/model"
	"gokv/internal/tier"
	"gokv/internal/wal"
)

// Metrics 是进程内单调计数器。
type Metrics struct {
	Reads         atomic.Int64
	ReadErrors    atomic.Int64
	Writes        atomic.Int64
	WALBytes      atomic.Int64
	Flushes       atomic.Int64
	Compactions   atomic.Int64
	CompactBytes  atomic.Int64
	CompactInputs atomic.Int64
}

// DB 是并发安全的 LSM KV 引擎。
//
// 同步约定：
//   - writeMu 串行化「序号分配 + WAL 追加/fsync + 内存表应用 + WAL 世代轮转」；
//   - active 用 atomic.Pointer 发布，读路径取快照后无锁使用；
//   - versionMu 保护「版本指针 + 已打开表映射」的换装：点查全程持 RLock，
//     整理/刷盘在 Lock 下原子替换版本与表映射，旧表在解锁后才 Close，
//     因此读绝不会用到被关闭的文件；
//   - maintMu 把 flush 与 compact 串行化（后台单 goroutine 与手动 Drain 竞争安全）；
//   - 清单追加由 Manifest 自身 Sync 保证提交顺序。
type DB struct {
	dir  string
	opts Options

	lock *os.File
	man  *Manifest

	writeMu sync.Mutex
	wal     *wal.WAL
	walGen  uint64

	active atomic.Pointer[memstore]

	versionMu sync.RWMutex
	ver       *Version
	tables    map[uint64]*Table

	seq atomic.Uint64

	maintMu sync.Mutex
	sel     *tier.StableSelector

	cache *BlockCache
	ring  *latencyRing
	pacer *pacer
	met   Metrics

	nextID atomic.Uint64

	kick chan struct{}

	closeOnce sync.Once
	closeCh   chan struct{}
	bgDone    chan struct{}
	closed    atomic.Bool
}

// Open 打开或创建 dir 中的库并完成崩溃恢复。
func Open(dir string, opts Options) (*DB, error) {
	o := opts.normalize()
	o.Dir = dir
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	lock, err := acquireLock(dir)
	if err != nil {
		return nil, err
	}
	db := &DB{
		dir:     dir,
		opts:    o,
		lock:    lock,
		tables:  make(map[uint64]*Table),
		closeCh: make(chan struct{}),
		bgDone:  make(chan struct{}),
		kick:    make(chan struct{}, 1),
	}
	db.cache = NewBlockCache(o.BlockCacheBytes)
	db.ring = newLatencyRing(4096)
	db.pacer = newPacer(o.CompactRateBps, db.ring, db.closeCh)
	db.sel = tier.NewStableSelector(o.stableConfig())
	if o.SelectTrace != nil {
		db.sel.SetTrace(o.SelectTrace)
	}

	man, err := OpenManifest(filepath.Join(dir, "MANIFEST"))
	if err != nil {
		releaseLock(lock)
		return nil, err
	}
	db.man = man
	edits, goodEnd, err := man.Replay()
	if err != nil && !errors.Is(err, errTornTail) {
		_ = man.Close()
		releaseLock(lock)
		return nil, fmt.Errorf("清单重放失败: %w", err)
	}
	if errors.Is(err, errTornTail) {
		_ = man.TruncateTo(goodEnd)
	}
	ver := applyEdits(edits, o.MaxLevels)

	referenced := make(map[uint64]bool)
	for _, f := range ver.AllFiles() {
		referenced[f.ID] = true
	}
	if _, err := gcOrphans(dir, referenced); err != nil {
		_ = man.Close()
		releaseLock(lock)
		return nil, err
	}
	db.nextID.Store(scanMaxID(dir) + 1)

	// 打开清单引用的全部 SST（只读元数据 + 按需块读）。
	for _, f := range ver.AllFiles() {
		t, oerr := OpenTable(filepath.Join(dir, f.Name))
		if oerr != nil {
			db.closeAllTables()
			_ = man.Close()
			releaseLock(lock)
			return nil, fmt.Errorf("打开 SST %s: %w", f.Name, oerr)
		}
		db.tables[f.ID] = t
	}
	db.ver = ver

	// WAL 恢复：重放全部世代，按键合并最大序号，检查点成一个 L0 文件，
	// 然后删除旧 WAL 并开启新一代。
	wals := findWALs(dir)
	recs, maxSeq, err := replayWALs(wals)
	if err != nil {
		db.closeAllTables()
		_ = man.Close()
		releaseLock(lock)
		return nil, fmt.Errorf("WAL 重放失败: %w", err)
	}
	db.seq.Store(maxSeq)
	if len(recs) > 0 {
		keys := make([]string, 0, len(recs))
		for k := range recs {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		out := make([]Record, 0, len(keys))
		for _, k := range keys {
			e := recs[k]
			out = append(out, Record{Seq: e.seq, Key: k, Value: e.val, Deleted: e.deleted})
		}
		meta, werr := db.writeRecordsSST(out)
		if werr != nil {
			db.closeAllTables()
			_ = man.Close()
			releaseLock(lock)
			return nil, werr
		}
		if aerr := db.appendEdit(Edit{Kind: KindFlush, Outputs: []FileMeta{*meta}}); aerr != nil {
			db.closeAllTables()
			_ = man.Close()
			releaseLock(lock)
			return nil, aerr
		}
		db.versionMu.Lock()
		db.ver = db.ver.WithFlush(meta)
		t, oerr := OpenTable(filepath.Join(dir, meta.Name))
		if oerr != nil {
			db.versionMu.Unlock()
			db.closeAllTables()
			_ = man.Close()
			releaseLock(lock)
			return nil, oerr
		}
		db.tables[meta.ID] = t
		db.versionMu.Unlock()
		for _, p := range wals {
			_ = os.Remove(p)
		}
	}

	db.active.Store(newMemstore(o.MemtableBytes))
	if err := db.openWALGen(1); err != nil {
		db.closeAllTables()
		_ = man.Close()
		releaseLock(lock)
		return nil, err
	}

	if o.Background {
		go db.backgroundLoop()
	} else {
		close(db.bgDone)
	}
	return db, nil
}

func (db *DB) closeAllTables() {
	db.versionMu.Lock()
	defer db.versionMu.Unlock()
	for id, t := range db.tables {
		_ = t.Close()
		delete(db.tables, id)
	}
}

func (db *DB) openWALGen(gen uint64) error {
	w, err := wal.Create(walPathByGen(db.dir, gen))
	if err != nil {
		return err
	}
	db.wal = w
	db.walGen = gen
	return nil
}

// appendEdit 串行化清单提交（Manifest 自身 Sync，这里主要保证与内存换装顺序）。
func (db *DB) appendEdit(e Edit) error {
	return db.man.Append(e)
}

// Put 写入一个键值。
func (db *DB) Put(key string, val []byte) error {
	if key == "" {
		return model.ErrBadOption
	}
	return db.write(key, val, false)
}

// Delete 写入墓碑。
func (db *DB) Delete(key string) error {
	if key == "" {
		return model.ErrBadOption
	}
	return db.write(key, nil, true)
}

func (db *DB) write(key string, val []byte, del bool) error {
	if db.closed.Load() {
		return ErrClosed
	}
	start := time.Now()
	db.writeMu.Lock()
	if db.wal == nil {
		db.writeMu.Unlock()
		return ErrClosed
	}
	// 序号在写锁内分配，保证 WAL 顺序、序号顺序与内存表可见顺序一致。
	seq := db.seq.Add(1)
	rec := encodeWALRecord(key, val, seq, del)
	if err := db.wal.Append(rec); err != nil {
		db.writeMu.Unlock()
		return err
	}
	db.met.WALBytes.Add(int64(len(rec)) + 8)
	if db.opts.SyncWrites {
		if err := db.wal.Sync(); err != nil {
			db.writeMu.Unlock()
			return err
		}
	}
	ms := db.active.Load()
	ms.put(key, val, del, seq)
	need := ms.full()
	db.writeMu.Unlock()

	db.met.Writes.Add(1)
	db.ring.record(time.Since(start))
	if need {
		db.kickMaintenance()
	}
	return nil
}

// Get 点查并记录延迟样本与计数。
func (db *DB) Get(key string) ([]byte, error) {
	start := time.Now()
	v, err := db.get(key)
	db.ring.record(time.Since(start))
	db.met.Reads.Add(1)
	if err != nil && !errors.Is(err, model.ErrNotFound) {
		db.met.ReadErrors.Add(1)
	}
	return v, err
}

// get 的查找顺序：活跃内存表 → L0（新到旧）→ L1..L7。
// 每层都做区间/布隆剪枝；未命中时继续更深层（旧版本可能在深层），
// 只有遇到墓碑才立即返回不存在。这样 8 层边界上最坏情况是 8 次元数据
// 定位 + 至多每个候选文件一次块读，而不是逐层全文件扫描。
func (db *DB) get(key string) ([]byte, error) {
	if db.closed.Load() {
		return nil, ErrClosed
	}
	if ms := db.active.Load(); ms != nil {
		if v, ok, dead := ms.get(key); ok {
			if dead {
				return nil, model.ErrNotFound
			}
			return v, nil
		}
	}

	db.versionMu.RLock()
	defer db.versionMu.RUnlock()
	ver := db.ver
	if ver == nil {
		return nil, model.ErrNotFound
	}

	// L0：文件区间可能重叠，按到达顺序从新到旧逐个探测。
	l0 := ver.Levels[0]
	for i := len(l0) - 1; i >= 0; i-- {
		f := l0[i]
		if key < f.MinKey || key > f.MaxKey {
			continue
		}
		r, err := db.tableRecord(f, key)
		if err != nil {
			if errors.Is(err, model.ErrNotFound) {
				continue
			}
			return nil, err
		}
		if r.Deleted {
			return nil, model.ErrNotFound
		}
		return r.Value, nil
	}

	// L>=1：层内文件区间互不重叠，二分定位至多一个候选文件。
	for l := 1; l < len(ver.Levels); l++ {
		lvl := ver.Levels[l]
		if len(lvl) == 0 {
			continue
		}
		j := sort.Search(len(lvl), func(i int) bool { return lvl[i].MaxKey >= key })
		if j >= len(lvl) {
			continue // 本层所有文件上界都小于 key：key 在更深层或不存在
		}
		f := lvl[j]
		if key < f.MinKey {
			continue // key 落在本层文件之间的空档
		}
		r, err := db.tableRecord(f, key)
		if err != nil {
			if errors.Is(err, model.ErrNotFound) {
				continue // 布隆/块内未命中：继续探测更深的旧版本
			}
			return nil, err
		}
		if r.Deleted {
			return nil, model.ErrNotFound
		}
		return r.Value, nil
	}
	return nil, model.ErrNotFound
}

// tableRecord 在持有 versionMu（读或写）时从表中取记录，带块缓存。
func (db *DB) tableRecord(f *FileMeta, key string) (Record, error) {
	t := db.tables[f.ID]
	if t == nil {
		return Record{}, fmt.Errorf("%w: 表 %d 未打开", model.ErrCorrupt, f.ID)
	}
	if !t.MayContain(key) {
		return Record{}, model.ErrNotFound
	}
	j := t.LocateBlock(key)
	if j >= t.BlockCount() {
		return Record{}, model.ErrNotFound
	}
	k := blockKey{fileID: f.ID, block: j}
	payload, ok := db.cache.Get(k)
	if !ok {
		var err error
		payload, err = t.ReadBlockFrame(j)
		if err != nil {
			return Record{}, err
		}
		db.cache.Put(k, payload)
	}
	recs, err := decodeRecords(payload)
	if err != nil {
		return Record{}, err
	}
	p := sort.Search(len(recs), func(i int) bool { return recs[i].Key >= key })
	if p >= len(recs) || recs[p].Key != key {
		return Record{}, model.ErrNotFound
	}
	return recs[p], nil
}

// Scan 返回 [lo, hi) 内的存活键值（按 key 升序，同键取最大序号）。
func (db *DB) Scan(lo, hi string) ([]model.Entry, error) {
	if db.closed.Load() {
		return nil, ErrClosed
	}
	db.versionMu.RLock()
	defer db.versionMu.RUnlock()
	best := make(map[string]Record)
	consider := func(r Record) {
		if r.Key < lo || r.Key >= hi {
			return
		}
		if old, ok := best[r.Key]; !ok || r.Seq > old.Seq {
			best[r.Key] = r
		}
	}
	if ms := db.active.Load(); ms != nil {
		for _, r := range ms.snapshot() {
			consider(r)
		}
	}
	for _, f := range db.ver.AllFiles() {
		if f.MaxKey < lo || f.MinKey >= hi {
			continue
		}
		t := db.tables[f.ID]
		if t == nil {
			return nil, fmt.Errorf("%w: 表 %d 未打开", model.ErrCorrupt, f.ID)
		}
		it := t.NewIterator()
		for it.Next() {
			consider(it.Current())
		}
		if err := it.Err(); err != nil {
			return nil, err
		}
	}
	keys := make([]string, 0, len(best))
	for k := range best {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	out := make([]model.Entry, 0, len(keys))
	for _, k := range keys {
		r := best[k]
		if r.Deleted {
			continue
		}
		out = append(out, model.Entry{Key: k, Value: r.Value})
	}
	return out, nil
}

// Metrics 返回当前指标快照。
func (db *DB) Metrics() Snapshot {
	db.versionMu.RLock()
	ver := db.ver
	depth := db.opts.MaxLevels
	maxOcc := -1
	levels := make([]LevelStat, 0, db.opts.MaxLevels)
	if ver != nil {
		for i := range ver.Levels {
			levels = append(levels, LevelStat{Level: i, Files: len(ver.Levels[i]), Bytes: ver.LevelBytes(i)})
		}
		maxOcc = ver.MaxOccupiedLevel()
	}
	db.versionMu.RUnlock()

	dec, sw := db.sel.Stats()
	var memBytes int64
	if ms := db.active.Load(); ms != nil {
		memBytes = ms.size()
	}
	return Snapshot{
		Reads:           db.met.Reads.Load(),
		ReadErrors:      db.met.ReadErrors.Load(),
		Writes:          db.met.Writes.Load(),
		WALBytes:        db.met.WALBytes.Load(),
		Flushes:         db.met.Flushes.Load(),
		Compactions:     db.met.Compactions.Load(),
		CompactBytes:    db.met.CompactBytes.Load(),
		CompactInputs:   db.met.CompactInputs.Load(),
		SelectSwitches:  sw,
		SelectDecisions: dec,
		Depth:           depth,
		MaxOccupied:     maxOcc,
		Levels:          levels,
		ReadP99Ns:       int64(db.ring.percentile(0.99)),
		CacheBytes:      db.cache.Used(),
		MemtableBytes:   memBytes,
	}
}

// Version 返回当前版本（测试/验收用，调用方不应修改）。
func (db *DB) Version() *Version {
	db.versionMu.RLock()
	defer db.versionMu.RUnlock()
	return db.ver
}

// P99 返回最近读延迟 p99。
func (db *DB) P99() time.Duration { return db.ring.percentile(0.99) }

// Cache 返回块缓存（测试用）。
func (db *DB) Cache() *BlockCache { return db.cache }

// Selector 返回稳定选择器（验收统计/测试用）。
func (db *DB) Selector() *tier.StableSelector { return db.sel }

// Close 停止后台、刷盘、关闭全部句柄并释放锁。
func (db *DB) Close() error {
	var closeErr error
	db.closeOnce.Do(func() {
		db.closed.Store(true)
		close(db.closeCh)
		<-db.bgDone
		if err := db.Flush(); err != nil && !errors.Is(err, ErrClosed) {
			closeErr = err
		}
		db.closeAllTables()
		db.writeMu.Lock()
		if db.wal != nil {
			_ = db.wal.Close()
			db.wal = nil
		}
		db.writeMu.Unlock()
		if db.man != nil {
			_ = db.man.Close()
		}
		releaseLock(db.lock)
	})
	return closeErr
}

func (db *DB) kickMaintenance() {
	select {
	case db.kick <- struct{}{}:
	default:
	}
}
