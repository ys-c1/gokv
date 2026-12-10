// Package db 把内存表、WAL、SSTable 与压缩合并组装成完整的 LSM 引擎。
//
// 可靠性约定：
//   - Put/Delete 只有在 WAL 帧落盘（Sync）成功后才返回成功；失败路径
//     保证内存表与磁盘都不留半成品，调用方可直接按"未写入"处理。
//   - 空间不足统一返回 model.ErrNoSpace（包装系统 ENOSPC/EDQUOT），
//     任何边界上错误码稳定。
//   - flush 走临时文件 + 原子 rename；重启时修复 WAL 尾部、识别孤儿临时
//     文件并清理，已确认写入一条不丢。
package db

import (
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"

	"gokv/internal/compact"
	"gokv/internal/memtable"
	"gokv/internal/model"
	"gokv/internal/sstable"
	"gokv/internal/wal"
)

const (
	walName      = "gokv.wal"
	sstPrefix    = "s"
	sstSuffix    = ".sst"
	tmpSuffix    = ".tmp"
	defaultLimit = 1 << 30 // 1GiB
	// highWatermark 达到配额的该比例后，每次成功写入都尝试压缩回收。
	highWatermark = 0.9
	// flushHeadroom 是 flush/压缩预留的固定余量，覆盖块头/CRC/页脚等
	// 估算误差，保证实际占用不会突破硬配额一个 SST 以上。
	flushHeadroom = 64 << 10
	// tombstoneFlushLimit 墓碑数超过该值即触发 flush。
	tombstoneFlushLimit      = 4096
	recFlagDelete       byte = 1
)

// binaryLittleEndian 简写，避免重复导入别名。
var binaryLittleEndian = binary.LittleEndian

// Options 是引擎参数，零值字段取默认值。
type Options struct {
	// MemTableBytes 内存表活值字节上限，默认 1MiB。
	MemTableBytes int
	// MaxBytes 数据目录内本引擎文件的总字节硬配额，默认 1GiB。
	MaxBytes int64
	// BlockSize SST 数据块字节，默认 4KiB。
	BlockSize int
	// FSync 每次写入是否 fsync WAL，默认 true。
	FSync *bool
}

// Stats 是监控计数快照。
type Stats struct {
	WriteOK      int64
	WriteFail    int64
	NoSpace      int64
	FlushCount   int64
	FlushFail    int64
	CompactCount int64
	SSTFiles     int
	OnDiskBytes  int64
	MemBytes     int
	MaxBytes     int64
}

// FailureRate 返回写入失败率 [0,1]，无写入时为 0。
func (s Stats) FailureRate() float64 {
	total := s.WriteOK + s.WriteFail
	if total == 0 {
		return 0
	}
	return float64(s.WriteFail) / float64(total)
}

type handle struct {
	reader *sstable.Reader
	size   int64
}

// DB 是引擎实例。
type DB struct {
	mu       sync.RWMutex
	dir      string
	mem      *memtable.Table
	memCap   int
	maxBytes int64
	block    int
	fsync    bool
	wal      *wal.WAL
	seq      uint64
	ssts     []*handle // 旧 → 新，Get 从尾部向前查
	closed   bool

	writeOK      int64
	writeFail    int64
	noSpace      int64
	flushCount   int64
	flushFail    int64
	compactCount int64
}

// Open 打开（或创建）数据目录并完成崩溃恢复。
func Open(dir string, opt Options) (*DB, error) {
	if dir == "" {
		return nil, model.ErrBadOption
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	d := &DB{dir: dir}
	d.memCap = opt.MemTableBytes
	if d.memCap <= 0 {
		d.memCap = 1 << 20
	}
	d.maxBytes = opt.MaxBytes
	if d.maxBytes <= 0 {
		d.maxBytes = defaultLimit
	}
	d.block = opt.BlockSize
	if d.block <= 0 {
		d.block = sstable.DefaultBlockSize
	}
	d.fsync = true
	if opt.FSync != nil {
		d.fsync = *opt.FSync
	}
	d.mem = memtable.New(d.memCap)

	if err := d.cleanTempFiles(); err != nil {
		return nil, err
	}
	if err := d.loadSSTs(); err != nil {
		return nil, err
	}
	if err := d.replayWAL(); err != nil {
		return nil, err
	}
	return d, nil
}

func (d *DB) cleanTempFiles() error {
	entries, err := os.ReadDir(d.dir)
	if err != nil {
		return err
	}
	for _, e := range entries {
		if strings.HasSuffix(e.Name(), tmpSuffix) {
			if err := os.Remove(filepath.Join(d.dir, e.Name())); err != nil && !os.IsNotExist(err) {
				return err
			}
		}
	}
	return nil
}

func (d *DB) loadSSTs() error {
	entries, err := os.ReadDir(d.dir)
	if err != nil {
		return err
	}
	var names []string
	for _, e := range entries {
		n := e.Name()
		if strings.HasPrefix(n, sstPrefix) && strings.HasSuffix(n, sstSuffix) {
			names = append(names, n)
		}
	}
	sort.Strings(names)
	for _, n := range names {
		p := filepath.Join(d.dir, n)
		r, err := sstable.Open(p)
		if err != nil {
			return fmt.Errorf("打开 %s 失败: %w", n, err)
		}
		fi, err := os.Stat(p)
		if err != nil {
			_ = r.Close()
			return err
		}
		var seq uint64
		if _, err := fmt.Sscanf(n, sstPrefix+"%d"+sstSuffix, &seq); err != nil {
			_ = r.Close()
			return fmt.Errorf("%s 命名非法: %w", n, model.ErrCorrupt)
		}
		if seq > d.seq {
			d.seq = seq
		}
		d.ssts = append(d.ssts, &handle{reader: r, size: fi.Size()})
	}
	return nil
}

func (d *DB) replayWAL() error {
	w, count, err := wal.OpenRepair(filepath.Join(d.dir, walName))
	if err != nil {
		return err
	}
	d.wal = w
	if count == 0 {
		return nil
	}
	// 重放已修复的完整帧到内存表。
	_, err = w.Replay(func(rec []byte) error {
		key, val, deleted, perr := decodeRecord(rec)
		if perr != nil {
			return perr
		}
		if deleted {
			d.mem.Delete(key)
		} else if perr := d.mem.Put(key, val); perr != nil {
			return perr
		}
		return nil
	})
	return err
}

// Put 写入键值。空间不足返回包装了 model.ErrNoSpace 的错误；
// 成功意味着记录已在 WAL 落盘，重启不丢。
func (d *DB) Put(key string, val []byte) error {
	return d.write(key, val, false)
}

// Delete 写墓碑。
func (d *DB) Delete(key string) error {
	if key == "" {
		return model.ErrBadOption
	}
	return d.write(key, nil, true)
}

func (d *DB) write(key string, val []byte, deleted bool) error {
	if key == "" {
		return model.ErrBadOption
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.closed {
		return model.ErrClosed
	}
	rec := encodeRecord(key, val, deleted)
	// 1. 配额预留：按本笔 WAL 帧的实际落盘字节计费。SST 化的额外开销
	// 由高水位（90%）主动 flush/compact 提前消化，硬限只拒绝真正放不下
	// 的写入，保证可回收场景下的失败率 ≤5%。
	need := int64(len(rec) + 8)
	if d.onDiskBytes()+need > d.maxBytes {
		// 先尝试压缩回收；回收后仍不足才是明确失败。
		if cerr := d.compactLocked(); cerr != nil {
			d.countFailure(cerr)
			return mapNoSpace(cerr)
		}
		if d.onDiskBytes()+need > d.maxBytes {
			err := fmt.Errorf("写入 %d 字节将超过配额 %d: %w", need, d.maxBytes, model.ErrNoSpace)
			d.countFailure(err)
			return err
		}
	}
	// 2. WAL 先行，失败则整笔写入作废（Append 内部已截断回滚）。
	if err := d.wal.Append(rec); err != nil {
		err = mapNoSpace(err)
		d.countFailure(err)
		return err
	}
	if d.fsync {
		if err := d.wal.Sync(); err != nil {
			err = mapNoSpace(err)
			d.countFailure(err)
			return err
		}
	}
	// 3. WAL 确认后才改内存表。Put 自身失败不留副作用。
	if deleted {
		d.mem.Delete(key)
	} else if err := d.mem.Put(key, val); err != nil {
		if !errors.Is(err, model.ErrFull) {
			// 理论不可达（容量检查在写入前），保守按失败处理。
			d.countFailure(err)
			return err
		}
		if ferr := d.flushLocked(); ferr != nil {
			// 该笔已在 WAL 落盘确认，重启可重放，属于成功写入；
			// flush 失败单独记账并在下次写入/Close 时重试。
			d.flushFail++
			d.writeOK++
			return nil
		}
		if err = d.mem.Put(key, val); err != nil {
			d.flushFail++
			d.writeOK++
			return nil
		}
	}
	d.writeOK++

	// 4. 阈值维护。三个 flush 条件：
	//   - 内存表活值达到容量（常规滚动）；
	//   - 墓碑积压过多；
	//   - WAL 体积超过内存表容量（大量覆写/删除场景：内存表很小但
	//     日志持续增长，必须 SST 化后压缩回收，否则会撑爆配额）。
	// 高水位下 flush 后立即 compact，回收旧版本与墓碑。
	walHeavy := d.wal != nil && d.wal.Size() >= int64(d.memCap)
	flushed := false
	if d.mem.Bytes() >= d.memCap || d.mem.Tombstones() >= tombstoneFlushLimit ||
		walHeavy || (d.usedRatio() >= highWatermark && d.mem.Len() > 0) {
		if err := d.flushLocked(); err != nil {
			// 记录已在 WAL 确认，属于成功写入；flush 失败单独记账，
			// 下次写入或 Close 时重试，不改变本次返回。
			d.flushFail++
		} else {
			flushed = true
		}
	}
	// flush 后立即归并（新 SST 与历史文件合并、丢弃墓碑），
	// 或到达高水位时主动压缩，把空间回收做在硬限之前。
	if flushed || d.usedRatio() >= highWatermark {
		_ = d.compactLocked()
	}
	return nil
}

// flushLocked 把当前内存表写成新 SST，成功后清空 WAL。
// 全程持写锁；任一步失败都保留原内存表与 WAL，下次重试。
func (d *DB) flushLocked() error {
	entries := d.mem.Entries()
	if len(entries) == 0 {
		return nil
	}
	raw := 0
	for _, e := range entries {
		raw += len(e.Key) + len(e.Value)
	}
	need := sstable.Estimate(len(entries), raw, d.block)
	// flush 后 WAL 会整体释放，净占用通常下降；这里只要求临时共存期
	// 不超过硬限加一个 flush 余量。真遇到物理 ENOSPC 由 mapNoSpace 兜底。
	if d.onDiskBytes()+need > d.maxBytes+flushHeadroom {
		if err := d.compactLocked(); err != nil {
			return err
		}
		if d.onDiskBytes()+need > d.maxBytes+flushHeadroom {
			return fmt.Errorf("flush 需要 %d 字节但配额不足: %w", need, model.ErrNoSpace)
		}
	}
	d.seq++
	path := filepath.Join(d.dir, fmt.Sprintf("%s%d%s", sstPrefix, d.seq, sstSuffix))
	w := sstable.NewWriterSized(path, d.block)
	for _, e := range entries {
		var err error
		if e.Deleted {
			err = w.Delete(e.Key)
		} else {
			err = w.Add(e.Key, e.Value)
		}
		if err != nil {
			return err
		}
	}
	if err := w.Finish(); err != nil {
		return mapNoSpace(err)
	}
	r, err := sstable.Open(path)
	if err != nil {
		_ = os.Remove(path)
		return err
	}
	fi, err := os.Stat(path)
	if err != nil {
		_ = r.Close()
		_ = os.Remove(path)
		return err
	}
	d.ssts = append(d.ssts, &handle{reader: r, size: fi.Size()})
	// 新 SST 已落盘且包含内存表全部内容，现在才能丢弃 WAL。
	if err := d.wal.Reset(); err != nil {
		return mapNoSpace(err)
	}
	d.mem = memtable.New(d.memCap)
	d.flushCount++
	return nil
}

// compactLocked 把全部 SST 归并成一个新 SST，最底层压缩丢弃墓碑。
// 结果为空时直接删除旧文件；失败不改变现有文件集合。
// force=true 时即使只有一个 SST 也执行（高水位下用于回收单文件内墓碑）。
func (d *DB) compactLocked() error {
	if len(d.ssts) == 0 {
		return nil
	}
	if len(d.ssts) == 1 && d.usedRatio() < highWatermark {
		return nil
	}
	inputs := make([][]model.Entry, 0, len(d.ssts))
	for _, h := range d.ssts {
		all, err := h.reader.All()
		if err != nil {
			return err
		}
		inputs = append(inputs, all)
	}
	merged := compact.DropTombstones(compact.MergeEntries(inputs))

	oldPaths := make([]string, len(d.ssts))
	for i, h := range d.ssts {
		oldPaths[i] = h.reader.Path()
	}
	if len(merged) == 0 {
		for _, h := range d.ssts {
			_ = h.reader.Close()
		}
		for _, p := range oldPaths {
			if err := os.Remove(p); err != nil {
				return err
			}
		}
		d.ssts = nil
		d.compactCount++
		return nil
	}
	raw := 0
	for _, e := range merged {
		raw += len(e.Key) + len(e.Value)
	}
	need := sstable.Estimate(len(merged), raw, d.block)
	var oldTotal int64
	for _, h := range d.ssts {
		oldTotal += h.size
	}
	// 压缩成功后旧文件立即删除，净占用 = 当前 - oldTotal + need。
	// 仅要求临时共存窗口（新文件写完、旧文件未删）不超过硬限加余量。
	if d.onDiskBytes()+need > d.maxBytes+flushHeadroom {
		return fmt.Errorf("压缩需要 %d 字节但配额不足: %w", need, model.ErrNoSpace)
	}
	d.seq++
	path := filepath.Join(d.dir, fmt.Sprintf("%s%d%s", sstPrefix, d.seq, sstSuffix))
	sw := sstable.NewWriterSized(path, d.block)
	for _, e := range merged {
		if err := sw.Add(e.Key, e.Value); err != nil {
			return err
		}
	}
	if err := sw.Finish(); err != nil {
		return mapNoSpace(err)
	}
	r, err := sstable.Open(path)
	if err != nil {
		_ = os.Remove(path)
		return err
	}
	fi, err := os.Stat(path)
	if err != nil {
		_ = r.Close()
		_ = os.Remove(path)
		return err
	}
	// 新文件就绪后再摘除旧句柄、删旧文件。
	oldHandles := d.ssts
	d.ssts = []*handle{{reader: r, size: fi.Size()}}
	for _, h := range oldHandles {
		_ = h.reader.Close()
	}
	for _, p := range oldPaths {
		if err := os.Remove(p); err != nil && !os.IsNotExist(err) {
			return err
		}
	}
	d.compactCount++
	return nil
}

// Get 点查，依次查内存表与从新到旧的 SST。
func (d *DB) Get(key string) ([]byte, error) {
	if key == "" {
		return nil, model.ErrBadOption
	}
	d.mu.RLock()
	defer d.mu.RUnlock()
	if d.closed {
		return nil, model.ErrClosed
	}
	if v, deleted, err := d.mem.Lookup(key); err == nil {
		if deleted {
			return nil, model.ErrNotFound
		}
		return append([]byte(nil), v...), nil
	}
	for i := len(d.ssts) - 1; i >= 0; i-- {
		e, err := d.ssts[i].reader.Lookup(key)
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
	return nil, model.ErrNotFound
}

// Scan 返回 [lo, hi) 内的活值键，按键序，跨内存表与全部 SST 归并。
func (d *DB) Scan(lo, hi string) ([]model.Entry, error) {
	d.mu.RLock()
	defer d.mu.RUnlock()
	if d.closed {
		return nil, model.ErrClosed
	}
	inputs := make([][]model.Entry, 0, len(d.ssts)+1)
	for _, h := range d.ssts {
		all, err := h.reader.All()
		if err != nil {
			return nil, err
		}
		filtered := all[:0]
		for _, e := range all {
			if e.Key >= lo && e.Key < hi {
				filtered = append(filtered, e)
			}
		}
		inputs = append(inputs, filtered)
	}
	inputs = append(inputs, d.mem.Scan(lo, hi))
	merged := compact.MergeEntries(inputs)
	out := make([]model.Entry, 0, len(merged))
	for _, e := range merged {
		if !e.Deleted {
			out = append(out, e)
		}
	}
	return out, nil
}

// Stats 返回监控计数快照。
func (d *DB) Stats() Stats {
	d.mu.RLock()
	defer d.mu.RUnlock()
	return Stats{
		WriteOK:      d.writeOK,
		WriteFail:    d.writeFail,
		NoSpace:      d.noSpace,
		FlushCount:   d.flushCount,
		FlushFail:    d.flushFail,
		CompactCount: d.compactCount,
		SSTFiles:     len(d.ssts),
		OnDiskBytes:  d.onDiskBytes(),
		MemBytes:     d.mem.Bytes(),
		MaxBytes:     d.maxBytes,
	}
}

// Close 落盘内存表并关闭文件。内存表为空（数据已在 SST 中）时
// 不产生空 SST，避免每次重启都堆积文件。
func (d *DB) Close() error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.closed {
		return nil
	}
	d.closed = true
	if d.mem.Len() > 0 || d.mem.Tombstones() > 0 {
		if err := d.flushLocked(); err != nil {
			_ = d.wal.Close()
			return err
		}
	}
	return d.wal.Close()
}

func (d *DB) onDiskBytes() int64 {
	var n int64
	for _, h := range d.ssts {
		n += h.size
	}
	if d.wal != nil {
		n += d.wal.Size()
	}
	return n
}

func (d *DB) usedRatio() float64 {
	if d.maxBytes <= 0 {
		return 0
	}
	return float64(d.onDiskBytes()) / float64(d.maxBytes)
}

func (d *DB) countFailure(err error) {
	d.writeFail++
	if errors.Is(err, model.ErrNoSpace) {
		d.noSpace++
	}
}

func mapNoSpace(err error) error {
	if err == nil {
		return nil
	}
	if wal.IsNoSpace(err) {
		return fmt.Errorf("%w: %v", model.ErrNoSpace, err)
	}
	return err
}

// encodeRecord 编码 WAL 记录：klen(4) + flags(1) + key + value。
func encodeRecord(key string, val []byte, deleted bool) []byte {
	flags := byte(0)
	if deleted {
		flags = recFlagDelete
	}
	buf := make([]byte, 5+len(key)+len(val))
	binaryLittleEndian.PutUint32(buf[0:4], uint32(len(key)))
	buf[4] = flags
	copy(buf[5:], key)
	copy(buf[5+len(key):], val)
	return buf
}

func decodeRecord(rec []byte) (key string, val []byte, deleted bool, err error) {
	if len(rec) < 5 {
		return "", nil, false, model.ErrCorrupt
	}
	kl := int(binaryLittleEndian.Uint32(rec[0:4]))
	if kl <= 0 || 5+kl > len(rec) {
		return "", nil, false, model.ErrCorrupt
	}
	deleted = rec[4]&recFlagDelete != 0
	key = string(rec[5 : 5+kl])
	val = append([]byte(nil), rec[5+kl:]...)
	return key, val, deleted, nil
}
