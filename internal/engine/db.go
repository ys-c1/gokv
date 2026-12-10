package engine

import (
	"bufio"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"

	"gokv/internal/model"
	"gokv/internal/snapshot"
)

// DB 是一个支持多版本读、快照导出与后台压缩的存储引擎。
type DB struct {
	opts Options

	// sg 保护 single-writer 前提下的结构：mem/segments/lsn/walGen/imm。
	// 读写路径通过它串行发布；段内数据不可变，因此读路径在拿到段租约后可无锁读。
	sg sync.RWMutex

	mu      sync.RWMutex
	mem     *memTable
	imm     *memTable // 正在刷盘的只读内存表
	immSnap *memSnapshot

	lsn      uint64
	segments []*segment
	nextSeg  int
	walGen   uint64

	wal *walFile

	pins *snapshot.Manager

	flushOnce sync.Mutex
	flushErr  error
	mfMu      sync.Mutex // 串行化 MANIFEST 写，避免并发写同一临时文件
	compactCh chan struct{}
	closeCh   chan struct{}
	wg        sync.WaitGroup
	closing   bool

	stats Stats

	// onCommit 在每次提交（已落 WAL 且进入内存表）时被调用，仅用于验收/审计。
	onCommit func(lsn uint64, key string, del bool, val []byte)
}

// Stats 是引擎自述计数。
type Stats struct {
	Writes      uint64
	Deletes     uint64
	Reads       uint64
	Flushes     uint64
	Compactions uint64
	Segments    int
	MemBytes    int
	WALBytes    int64
}

// Open 打开或新建数据库。
func Open(opts Options) (*DB, error) {
	opts = opts.withDefaults()
	if err := opts.validate(); err != nil {
		return nil, err
	}
	if err := os.MkdirAll(opts.Dir, 0o755); err != nil {
		return nil, err
	}
	db := &DB{
		opts:      opts,
		mem:       newMemTable(),
		pins:      snapshot.New(),
		compactCh: make(chan struct{}, 1),
		closeCh:   make(chan struct{}),
	}
	if err := db.recover(); err != nil {
		db.closeAllSegments()
		return nil, err
	}
	db.wg.Add(1)
	go db.background()
	return db, nil
}

func (db *DB) recover() error {
	dir := db.opts.Dir
	// 1. 段文件：优先按 MANIFEST，其次扫描目录。
	names, err := readManifest(dir)
	if err != nil {
		return err
	}
	if names == nil {
		names, err = scanSegments(dir)
		if err != nil {
			return err
		}
	}
	for _, name := range names {
		path := filepath.Join(dir, name)
		s, err := openSegment(path)
		if err != nil {
			return fmt.Errorf("打开段 %s：%w", name, err)
		}
		db.segments = append(db.segments, s)
		db.nextSeg = maxInt(db.nextSeg, parseSegNum(name)+1)
		if s.maxLSN > db.lsn {
			db.lsn = s.maxLSN
		}
	}
	// 清理不在清单中的孤儿段。
	if all, err := scanSegments(dir); err == nil {
		live := map[string]bool{}
		for _, n := range names {
			live[n] = true
		}
		for _, n := range all {
			if !live[n] {
				os.Remove(filepath.Join(dir, n))
			}
		}
	}
	// 2. WAL：按代次重放。
	gens, err := scanWALs(dir)
	if err != nil {
		return err
	}
	for _, g := range gens {
		path := filepath.Join(dir, walName(g))
		max, err := replayWAL(path, func(e walEntry) {
			v := version{lsn: e.lsn, del: e.del, val: e.val}
			db.mem.put(e.key, v)
			if e.lsn > db.lsn {
				db.lsn = e.lsn
			}
		})
		if err != nil {
			return err
		}
		if max > db.lsn {
			db.lsn = max
		}
		db.walGen = maxU64(db.walGen, g)
	}
	if len(gens) == 0 {
		db.walGen = 1
	}
	w, err := openWALFile(dir, db.walGen)
	if err != nil {
		return err
	}
	db.wal = w
	// 3. 恢复出的内存表若超过阈值，转入不可变并交给后台刷盘。
	if db.mem.bytes >= db.opts.MemBytes {
		db.rotateLocked()
	}
	return nil
}

func maxInt(a, b int) int {
	if a > b {
		return a
	}
	return b
}

func maxU64(a, b uint64) uint64 {
	if a > b {
		return a
	}
	return b
}

// Close 刷盘并释放资源。
//
// 刷盘与后台工作协程串行化：先置 closing（拒绝新写入），再等工作协程退出，
// 然后拿 flushOnce 锁做最后一次落盘，保证后台不会同时写段。
func (db *DB) Close() error {
	db.sg.Lock()
	if db.closing {
		db.sg.Unlock()
		return nil
	}
	db.closing = true
	db.sg.Unlock()

	// 先等工作协程退出（它可能正持 flushOnce 刷盘），再取 flushOnce
	// 做最后一次落盘；反过来会与 flushMem 互锁。
	close(db.closeCh)
	db.wg.Wait()
	db.flushOnce.Lock()
	defer db.flushOnce.Unlock()

	db.sg.Lock()
	imm := db.imm
	memSnap := newMemSnapshot(db.mem)
	wal := db.wal
	db.imm = nil
	db.immSnap = nil
	db.mem = newMemTable()
	db.sg.Unlock()

	if imm != nil {
		seg, err := db.writeMemSegment(newMemSnapshot(imm))
		if err != nil {
			return err
		}
		if seg != nil {
			db.sg.Lock()
			db.segments = append(db.segments, seg)
			db.sg.Unlock()
		}
	}
	if seg, err := db.writeMemSegment(memSnap); err != nil {
		return err
	} else if seg != nil {
		db.sg.Lock()
		db.segments = append(db.segments, seg)
		db.sg.Unlock()
	}
	if wal != nil {
		if err := wal.close(); err != nil {
			return err
		}
	}
	// 清单最后写：段已全部 fsync，崩溃时旧清单仍指向完整文件。
	db.sg.RLock()
	names := db.segmentNamesLocked()
	db.sg.RUnlock()
	if err := db.writeManifest(names); err != nil {
		return err
	}
	if !db.opts.NoWAL {
		removeWALsBefore(db.opts.Dir, db.walGen+1)
	}
	db.closeAllSegments()
	return nil
}

func (db *DB) closeAllSegments() {
	db.sg.Lock()
	defer db.sg.Unlock()
	for _, s := range db.segments {
		s.markGone()
	}
	db.segments = nil
}

func (db *DB) segmentNamesLocked() []string {
	var names []string
	for _, s := range db.segments {
		names = append(names, filepath.Base(s.path))
	}
	return names
}

// Put 写入一个键值。
func (db *DB) Put(key string, val []byte) error {
	if key == "" {
		return model.ErrBadOption
	}
	return db.write(key, append([]byte(nil), val...), false)
}

// Delete 写墓碑。
func (db *DB) Delete(key string) error {
	if key == "" {
		return model.ErrBadOption
	}
	return db.write(key, nil, true)
}

func (db *DB) write(key string, val []byte, del bool) error {
	db.sg.Lock()
	if db.closing {
		db.sg.Unlock()
		return model.ErrFull
	}
	db.lsn++
	lsn := db.lsn
	if !db.opts.NoWAL {
		if db.wal == nil {
			// 日志不可用时不接受写，已确认的写绝不落在没有日志的路径上。
			db.lsn--
			db.sg.Unlock()
			return model.ErrFull
		}
		frame := walFrame(nil, walEntry{lsn: lsn, del: del, key: key, val: val})
		if err := db.wal.appendAndSync(frame, lsn, db.opts.SyncWrites); err != nil {
			db.lsn--
			db.sg.Unlock()
			return err
		}
	}
	db.mem.put(key, version{lsn: lsn, del: del, val: val})
	if del {
		db.stats.Deletes++
	} else {
		db.stats.Writes++
	}
	// 提交回调必须在锁内调用：否则并发写者按“先解锁后回调”的顺序提交时，
	// 审计侧会漏记一些已提交、且位点已发布的写入。
	if hook := db.onCommit; hook != nil {
		hook(lsn, key, del, val)
	}
	db.sg.Unlock()
	db.maybeRotate()
	return nil
}

// maybeRotate 检查内存表是否达到阈值，达到则在锁内轮转并唤醒后台刷盘。
func (db *DB) maybeRotate() {
	db.sg.Lock()
	if db.imm == nil && db.mem.bytes >= db.opts.MemBytes {
		db.rotateLocked()
	}
	db.sg.Unlock()
}

func (db *DB) rotateLocked() {
	if db.imm != nil {
		return
	}
	db.imm = db.mem
	db.immSnap = newMemSnapshot(db.imm)
	db.mem = newMemTable()
	db.walGen++
	if !db.opts.NoWAL {
		if err := db.wal.close(); err != nil {
			_ = err
		}
		w, err := openWALFile(db.opts.Dir, db.walGen)
		if err != nil {
			db.wal = nil
		} else {
			db.wal = w
		}
	}
	select {
	case db.compactCh <- struct{}{}:
	default:
	}
}

// Get 返回最新已发布版本。
func (db *DB) Get(key string) ([]byte, error) {
	db.sg.RLock()
	lsn := db.lsn
	v, ok := db.mem.get(key, lsn)
	if !ok && db.imm != nil {
		v, ok = db.imm.get(key, lsn)
	}
	segs := make([]*segment, 0, len(db.segments))
	for _, s := range db.segments {
		if s.acquire() {
			segs = append(segs, s)
		}
	}
	db.sg.RUnlock()
	defer func() {
		for _, s := range segs {
			s.release()
		}
	}()
	if ok {
		return versionValue(v)
	}
	for i := len(segs) - 1; i >= 0; i-- {
		s := segs[i]
		if s.count == 0 || s.minLSN > lsn {
			continue
		}
		r, ok, err := s.lookup(key, lsn)
		if err != nil {
			return nil, err
		}
		if ok {
			if r.Del {
				return nil, model.ErrNotFound
			}
			return r.Val, nil
		}
	}
	db.sg.Lock()
	db.stats.Reads++
	db.sg.Unlock()
	return nil, model.ErrNotFound
}

func versionValue(v version) ([]byte, error) {
	if v.del {
		return nil, model.ErrNotFound
	}
	return v.val, nil
}

// SetCommitHook 注册提交回调。回调在写锁内执行，必须自行拷贝 val 且不得
// 回调引擎（否则死锁）；它的存在只为让审计侧精确复刻位点视图。
func (db *DB) SetCommitHook(fn func(lsn uint64, key string, del bool, val []byte)) {
	db.sg.Lock()
	db.onCommit = fn
	db.sg.Unlock()
}

// LatestLSN 返回当前已发布位点。
func (db *DB) LatestLSN() uint64 {
	db.sg.RLock()
	defer db.sg.RUnlock()
	return db.lsn
}

// Snapshot 在给定位点建立只读快照；nil 表示当前位点。
func (db *DB) Snapshot() (*Snapshot, error) {
	db.sg.Lock()
	lsn := db.lsn
	s := &Snapshot{db: db, lsn: lsn, mem: newMemSnapshot(db.mem), imm: db.immSnap}
	s.segs = make([]*segment, len(db.segments))
	copy(s.segs, db.segments)
	for _, seg := range s.segs {
		if !seg.acquire() {
			s.dropSegs()
			db.sg.Unlock()
			return nil, errors.New("段已被回收")
		}
	}
	id, err := db.pins.Create(int(lsn))
	db.sg.Unlock()
	if err != nil {
		s.dropSegs()
		return nil, err
	}
	s.id = id
	return s, nil
}

// Stats 返回引擎计数快照。
func (db *DB) Stats() Stats {
	db.sg.RLock()
	defer db.sg.RUnlock()
	st := db.stats
	st.Segments = len(db.segments)
	st.MemBytes = db.mem.bytes
	if db.wal != nil {
		st.WALBytes = db.wal.size
	}
	return st
}

// --- 目录与清单 ---

func walName(gen uint64) string { return fmt.Sprintf("wal-%08d.log", gen) }

func scanWALs(dir string) ([]uint64, error) {
	ents, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	var gens []uint64
	for _, e := range ents {
		n := e.Name()
		if strings.HasPrefix(n, "wal-") && strings.HasSuffix(n, ".log") {
			g, err := strconv.ParseUint(strings.TrimSuffix(strings.TrimPrefix(n, "wal-"), ".log"), 10, 64)
			if err == nil {
				gens = append(gens, g)
			}
		}
	}
	sort.Slice(gens, func(i, j int) bool { return gens[i] < gens[j] })
	return gens, nil
}

func scanSegments(dir string) ([]string, error) {
	ents, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	var names []string
	for _, e := range ents {
		n := e.Name()
		if strings.HasPrefix(n, "seg-") && strings.HasSuffix(n, ".sst") {
			names = append(names, n)
		}
	}
	sort.Slice(names, func(i, j int) bool { return parseSegNum(names[i]) < parseSegNum(names[j]) })
	return names, nil
}

func parseSegNum(name string) int {
	n, err := strconv.Atoi(strings.TrimSuffix(strings.TrimPrefix(name, "seg-"), ".sst"))
	if err != nil {
		return 0
	}
	return n
}

const manifestName = "MANIFEST"

func readManifest(dir string) ([]string, error) {
	raw, err := os.ReadFile(filepath.Join(dir, manifestName))
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, err
	}
	sc := bufio.NewScanner(strings.NewReader(string(raw)))
	var names []string
	first := true
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if first {
			first = false
			if line != "GOKVMANIFEST" {
				return nil, errors.New("清单格式错误")
			}
			continue
		}
		if line != "" {
			names = append(names, line)
		}
	}
	if first {
		return nil, errors.New("清单为空")
	}
	return names, nil
}

func (db *DB) writeManifest(names []string) error {
	db.mfMu.Lock()
	defer db.mfMu.Unlock()
	return writeManifest(db.opts.Dir, names)
}

func writeManifest(dir string, names []string) error {
	var b strings.Builder
	b.WriteString("GOKVMANIFEST\n")
	for _, n := range names {
		b.WriteString(n)
		b.WriteByte('\n')
	}
	tmp := filepath.Join(dir, manifestName+".tmp")
	f, err := os.Create(tmp)
	if err != nil {
		return err
	}
	if _, err := f.WriteString(b.String()); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	return os.Rename(tmp, filepath.Join(dir, manifestName))
}

// ErrNotFound 表示键在给定位点不可见。
var ErrNotFound = model.ErrNotFound

var errNotFound = ErrNotFound
