package engine

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"sync/atomic"

	"gokv/internal/iocount"
	"gokv/internal/memtable"
	"gokv/internal/model"
	"gokv/internal/table"
	"gokv/internal/wal"
)

// ErrCorruptManifest 表示清单损坏或版本不支持。
var ErrCorruptManifest = errors.New("MANIFEST 损坏或版本不支持")

// immTable 是已冻结、等待刷盘的内存表及其 WAL。
type immTable struct {
	table   *memtable.Table
	wal     *wal.WAL
	walPath string
	id      uint64
}

// Store 是 LSM KV 存储引擎。
//
// 同步约定：
//   - memLock 保护 active 指针与 active 表的写入/轮换；
//   - walMu 串行化 WAL 追加与提交时的 Sync；
//   - current 是不可变 Version 的原子指针，读路径快照后释放；
//   - bgMu 串行化后台刷盘与压缩（同一后台 goroutine 内顺序执行）。
type Store struct {
	opt   *Options
	io    *iocount.Counters
	cache *table.Cache

	manifestPath string
	manifestMu   sync.Mutex

	cur atomic.Pointer[Version]

	memLock sync.RWMutex
	active  *memtable.Table
	imm     []*immTable

	walMu      sync.Mutex
	activeWAL  *wal.WAL
	activeWID  uint64
	appendSeq  atomic.Uint64
	durableSeq atomic.Uint64
	commitMu   sync.Mutex
	commitCond *sync.Cond
	commitErr  error

	bgMu       sync.Mutex
	bgKick     chan struct{}
	commitKick chan struct{}
	bgStop     chan struct{}
	bgWg       sync.WaitGroup

	closed atomic.Bool

	nextFID uint64
	nextWID uint64

	flushes     atomic.Int64
	compactions atomic.Int64

	closeOnce sync.Once
}

// Open 打开或创建目录 dir 中的存储并完成恢复。
func Open(dir string, opts *Options) (*Store, error) {
	if opts == nil {
		opts = DefaultOptions(dir)
	}
	o := opts.normalize()
	o.Dir = dir
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}

	s := &Store{
		opt:          o,
		io:           &iocount.Counters{},
		manifestPath: filepath.Join(dir, manifestFileName),
		bgKick:       make(chan struct{}, 1),
		commitKick:   make(chan struct{}, 1),
		bgStop:       make(chan struct{}),
	}
	// 块缓存统计与引擎 I/O 计数共用同一套计数器。
	s.cache = table.NewCache(o.BlockCacheBytes, s.io)
	s.commitCond = sync.NewCond(&s.commitMu)

	md, err := loadManifest(s.manifestPath)
	if err != nil {
		return nil, err
	}
	s.nextFID = md.NextFID

	v, err := s.buildVersion(md)
	if err != nil {
		return nil, err
	}
	v.snapRefs.Store(1) // 当前指针持有一个所有权
	s.cur.Store(v)

	// 清理上一次崩溃留下的、未被清单引用的 SST 临时/孤儿文件。
	s.cleanOrphanSSTs(md)

	// 重放残留 WAL（强杀可能留下尾部半帧）。
	if err := s.recoverWALs(); err != nil {
		return nil, err
	}

	// 分配新的活跃 WAL（ID 取磁盘已有最大值 +1，避免重名）。
	maxID := s.maxWALIDOnDisk()
	s.nextWID = maxID
	if err := s.createActiveWAL(); err != nil {
		return nil, err
	}
	s.active = memtable.New(o.MemtableBytes)

	if !o.ReadOnly {
		s.bgWg.Add(1)
		go s.backgroundLoop()
	}
	return s, nil
}

// buildVersion 依据清单打开全部 SST 并按层组织 Version。
func (s *Store) buildVersion(md *manifestData) (*Version, error) {
	maxLevel := s.opt.MaxLevels - 1
	if maxLevel < 1 {
		maxLevel = 1
	}
	levels := make([][]*File, s.opt.MaxLevels)
	for _, m := range md.Files {
		if m.Level < 0 || m.Level >= len(levels) {
			return nil, fmt.Errorf("%w: 文件 %s 层号 %d 非法", ErrCorruptManifest, m.Name, m.Level)
		}
		path := filepath.Join(s.opt.Dir, m.Name)
		r, err := table.Open(path, m.FID, s.io, s.cache)
		if err != nil {
			return nil, fmt.Errorf("打开 %s: %w", m.Name, err)
		}
		levels[m.Level] = append(levels[m.Level], newFile(s.opt.Dir, m, r))
	}
	// L0 按 FID 降序（新刷盘的在前，读时优先）；其余层按 MinKey 升序。
	for li := range levels {
		if li == 0 {
			sort.SliceStable(levels[li], func(i, j int) bool {
				return levels[li][i].meta.FID > levels[li][j].meta.FID
			})
		} else {
			sort.SliceStable(levels[li], func(i, j int) bool {
				return levels[li][i].meta.MinKey < levels[li][j].meta.MinKey
			})
		}
	}
	return &Version{levels: levels}, nil
}

func (s *Store) cleanOrphanSSTs(md *manifestData) {
	referenced := map[string]bool{}
	for _, f := range md.Files {
		referenced[f.Name] = true
	}
	entries, err := os.ReadDir(s.opt.Dir)
	if err != nil {
		return
	}
	for _, e := range entries {
		name := e.Name()
		if filepath.Ext(name) != ".sst" {
			continue
		}
		if !referenced[name] {
			_ = os.Remove(filepath.Join(s.opt.Dir, name))
		}
	}
	_ = os.Remove(filepath.Join(s.opt.Dir, manifestFileName+".tmp"))
}

func walPath(dir string, id uint64) string {
	return filepath.Join(dir, fmt.Sprintf("WAL-%06d.log", id))
}

func (s *Store) maxWALIDOnDisk() uint64 {
	paths, _ := filepath.Glob(filepath.Join(s.opt.Dir, "WAL-*.log"))
	var max uint64
	for _, p := range paths {
		var id uint64
		base := filepath.Base(p)
		if _, err := fmt.Sscanf(base, "WAL-%06d.log", &id); err == nil && id > max {
			max = id
		}
	}
	return max
}

func (s *Store) createActiveWAL() error {
	s.nextWID++
	w, err := wal.Create(walPath(s.opt.Dir, s.nextWID))
	if err != nil {
		return err
	}
	s.walMu.Lock()
	s.activeWAL = w
	s.activeWID = s.nextWID
	s.walMu.Unlock()
	return nil
}

// recoverWALs 重放目录中全部 WAL；校验失败的尾部半帧按有效前缀处理。
func (s *Store) recoverWALs() error {
	paths, err := filepath.Glob(filepath.Join(s.opt.Dir, "WAL-*.log"))
	if err != nil {
		return err
	}
	sort.Strings(paths)
	for _, p := range paths {
		w, err := wal.Open(p)
		if err != nil {
			return err
		}
		rec := memtable.New(s.opt.MemtableBytes * 4)
		_, replayErr := w.Replay(func(payload []byte) error {
			op, key, val, derr := decodeFrame(payload)
			if derr != nil {
				return derr
			}
			switch op {
			case opPut:
				return rec.Put(key, val)
			case opDelete:
				rec.Delete(key)
			}
			return nil
		})
		// 强杀导致的尾部撕裂：Replay 在坏帧处返回 ErrCorrupt，
		// 此前的有效帧已全部应用，按前缀恢复即可。
		if replayErr != nil && !errors.Is(replayErr, model.ErrCorrupt) {
			_ = w.Close()
			return replayErr
		}
		if rec.Len() > 0 {
			f, err := s.writeMemtableSST(rec, 0)
			if err != nil {
				_ = w.Close()
				return err
			}
			nv := s.versionWithFiles(0, []*File{f}, nil)
			if err := s.installVersion(nv, true); err != nil {
				_ = w.Close()
				return err
			}
		}
		if err := w.Close(); err != nil {
			return err
		}
		_ = os.Remove(p)
	}
	return nil
}

// allocFID 分配全局唯一的 SST 文件号。所有写 SST 的路径（刷盘、压缩、
// 批量导入）都必须经此分配，杜绝同名文件互相覆盖。
func (s *Store) allocFID() uint64 {
	f := s.nextFID
	s.nextFID++
	return f
}

// writeMemtableSST 把一个内存表（含墓碑）写成新的 L? SST 并打开 reader。
func (s *Store) writeMemtableSST(mt *memtable.Table, level int) (*File, error) {
	entries := mt.Entries()
	fid := s.allocFID()
	name := fmt.Sprintf("%06d.sst", fid)
	path := filepath.Join(s.opt.Dir, name)
	w, err := table.NewWriter(path,
		table.WithBlockSize(s.opt.BlockSize),
		table.WithBloomFPRate(s.opt.BloomFPRate))
	if err != nil {
		return nil, err
	}
	var minKey, maxKey string
	for i, e := range entries {
		if err := w.Add(e.Key, e.Value, e.Deleted); err != nil {
			w.Abort()
			return nil, err
		}
		if i == 0 {
			minKey = e.Key
		}
		maxKey = e.Key
	}
	info, err := w.Finish()
	if err != nil {
		return nil, err
	}
	r, err := table.Open(path, fid, s.io, s.cache)
	if err != nil {
		return nil, err
	}
	meta := fileMeta{
		FID:     fid,
		Level:   level,
		Name:    name,
		Bytes:   info.Bytes,
		Entries: info.NumEntries,
		MinKey:  minKey,
		MaxKey:  maxKey,
	}
	return newFile(s.opt.Dir, meta, r), nil
}

// versionWithFiles 基于当前版本构造新版本：
// extra 插入到指定层的最前面（用于 L0 新文件）；remove 中的文件从所有层剔除。
// 被保留的文件增加一个所有权引用；新文件所有权归新版本。
func (s *Store) versionWithFiles(level int, extra []*File, remove map[*File]bool) *Version {
	cur := s.cur.Load()
	levels := make([][]*File, s.opt.MaxLevels)
	if cur != nil {
		for li := range levels {
			for _, f := range cur.levels[li] {
				if remove != nil && remove[f] {
					continue
				}
				f.retainOwner()
				levels[li] = append(levels[li], f)
			}
		}
	}
	if level >= 0 && level < len(levels) {
		// extra 放在该层最前（调用方按新→旧顺序给出）。
		levels[level] = append(extra, levels[level]...)
	}
	return &Version{levels: levels}
}

// installVersion 原子切换当前版本并（可选）持久化清单。
func (s *Store) installVersion(nv *Version, persist bool) error {
	nv.snapRefs.Store(1)
	old := s.cur.Swap(nv)
	if old != nil {
		old.releaseSnap() // 释放“当前指针”所有权；读快照仍在时延迟销毁
	}
	if persist {
		return s.persistManifest()
	}
	return nil
}

// Put 写入一个键值（值会被拷贝）。成功返回后写入已进入 WAL 组提交并对读可见。
func (s *Store) Put(key string, value []byte) error {
	return s.write(opPut, key, value)
}

// Delete 写入墓碑。
func (s *Store) Delete(key string) error {
	return s.write(opDelete, key, nil)
}

func (s *Store) write(op byte, key string, value []byte) error {
	if key == "" {
		return model.ErrBadOption
	}
	if s.closed.Load() {
		return model.ErrClosed
	}

	s.memLock.Lock()
	if s.closed.Load() {
		s.memLock.Unlock()
		return model.ErrClosed
	}
	// 容量不足先轮换，保证本次写入一定进入新活跃表与新 WAL。
	if !s.active.Fits(key, value) {
		if err := s.rotateLocked(); err != nil {
			s.memLock.Unlock()
			return err
		}
	}
	frame := encodeFrame(op, key, value)
	s.walMu.Lock()
	if err := s.activeWAL.Append(frame); err != nil {
		s.walMu.Unlock()
		s.memLock.Unlock()
		return err
	}
	seq := s.appendSeq.Add(1)
	s.walMu.Unlock()

	var err error
	if op == opPut {
		err = s.active.Put(key, value)
	} else {
		s.active.Delete(key)
	}
	s.memLock.Unlock()
	if err != nil {
		return err
	}
	s.io.PutOps.Add(1)

	// 唤醒提交线程立即组提交；若已有唤醒在途则由周期兜底。
	select {
	case s.commitKick <- struct{}{}:
	default:
	}

	s.commitMu.Lock()
	for s.durableSeq.Load() < seq {
		if s.commitErr != nil {
			e := s.commitErr
			s.commitMu.Unlock()
			return e
		}
		s.commitCond.Wait()
	}
	s.commitMu.Unlock()
	return nil
}

// rotateLocked 调用时持有 memLock：冻结活跃表、同步旧 WAL、新建活跃表与 WAL。
func (s *Store) rotateLocked() error {
	// 先把旧 WAL 落盘并推进 durableSeq，避免轮换后提交线程只 sync 新 WAL。
	s.commitWAL()

	oldMT := s.active
	oldWAL := s.activeWAL
	oldID := s.activeWID
	s.imm = append(s.imm, &immTable{
		table:   oldMT,
		wal:     oldWAL,
		walPath: walPath(s.opt.Dir, oldID),
		id:      oldID,
	})

	if err := s.createActiveWAL(); err != nil {
		return err
	}
	s.active = memtable.New(s.opt.MemtableBytes)
	select {
	case s.bgKick <- struct{}{}:
	default:
	}
	return nil
}

// Get 点查，返回值副本；不存在返回 model.ErrNotFound。
// 读路径只在活跃内存表查找期间持有 memLock.RLock（临界区仅 map 操作，
// 不含 fsync），SST 路径走不可变 Version 快照，可高并发。
func (s *Store) Get(key string) ([]byte, error) {
	s.io.Gets.Add(1)
	if s.closed.Load() {
		return nil, model.ErrClosed
	}

	// 在同一把读锁内完成活跃表定位，避免与 Put 的 map 写竞争。
	s.memLock.RLock()
	active := s.active
	imm := make([]*immTable, len(s.imm))
	copy(imm, s.imm)
	var activeEntry model.Entry
	activeFound := false
	if active != nil {
		activeEntry, activeFound = active.GetEntry(key)
	}
	s.memLock.RUnlock()

	v := s.cur.Load()
	if v == nil {
		return nil, model.ErrClosed
	}
	v.retainSnap()
	defer v.releaseSnap()

	if activeFound {
		if activeEntry.Deleted {
			return nil, model.ErrNotFound
		}
		return append([]byte(nil), activeEntry.Value...), nil
	}
	// imm 中的表冻结后不再被修改，可无锁读取。
	for i := len(imm) - 1; i >= 0; i-- {
		if e, ok := imm[i].table.GetEntry(key); ok {
			if e.Deleted {
				return nil, model.ErrNotFound
			}
			return append([]byte(nil), e.Value...), nil
		}
	}

	for li := 0; li < len(v.levels); li++ {
		for _, f := range v.levels[li] {
			e, err := f.r.Get(key)
			if err == nil {
				if e.Deleted {
					return nil, model.ErrNotFound
				}
				return append([]byte(nil), e.Value...), nil
			}
			if !errors.Is(err, model.ErrNotFound) {
				return nil, err
			}
		}
	}
	return nil, model.ErrNotFound
}

// ResetCounters 清零 I/O 与缓存计数（压测区分预热/测量窗口）。
func (s *Store) ResetCounters() { s.io.Reset() }

// Metrics 返回当前引擎指标快照。
func (s *Store) Metrics() Metrics {
	m := Metrics{IO: s.io.Snapshot(), Cache: s.cache.Stats()}

	s.memLock.RLock()
	if s.active != nil {
		m.MemtableBytes += int64(s.active.Bytes())
		m.ActiveKeys = s.active.Len()
	}
	m.ImmTables = len(s.imm)
	for _, fm := range s.imm {
		m.MemtableBytes += int64(fm.table.Bytes())
	}
	s.memLock.RUnlock()

	v := s.cur.Load()
	if v != nil {
		m.Levels = make([]LevelStat, s.opt.MaxLevels)
		for li, lvl := range v.levels {
			st := LevelStat{Level: li}
			for _, f := range lvl {
				st.Files++
				st.Bytes += f.meta.Bytes
				m.SSTFiles++
				m.SSTBytes += f.meta.Bytes
			}
			m.Levels[li] = st
		}
	}
	m.Flushes = s.flushes.Load()
	m.Compactions = s.compactions.Load()
	return m
}

// IO 暴露底层计数器（供需要增量采样的调用方）。
func (s *Store) IO() *iocount.Counters { return s.io }
