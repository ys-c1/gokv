// store.go 在 Version 的内存文件集合之上，提供“磁盘上的清单”：
// 一个带校验的追加编辑日志 manifest.log、一个存放真实数据文件的 files/
// 目录，以及重启时的两段式恢复——
//
//  1. 日志恢复：扫描帧，尾部半条 / 坏记录截断到最后一致偏移，
//     顺序重放一致前缀，得到“上一个一致状态”；
//  2. 磁盘对账（reconcile）：扫描 files/ 的真实文件，清单里没有的
//     在用文件补登（对应事故中丢失的 2 个在用文件），磁盘上已不存在
//     的清单条目剔除（对应事故中多出来的 6 个已删除文件），补偿编辑
//     追加进日志并刷盘。
//
// 对账是确定性且幂等的：第一次重启把分歧写回日志，之后每次重启重放
// 得到同一集合、扫描磁盘不再产生补偿编辑，因此多轮重启列表与占用都
// 不会漂移。
package manifest

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"

	"gokv/internal/model"
)

var (
	// ErrUnsafeName 表示文件名包含路径分隔符、穿越段或控制字符。
	ErrUnsafeName = errors.New("manifest: 非法文件名")
	// ErrBadRecord 表示日志记录编码不合法。
	ErrBadRecord = errors.New("manifest: 非法编辑记录")
)

// SafeName 校验数据文件名：只允许单段名称，杜绝路径穿越。
func SafeName(name string) error {
	if name == "" || len(name) > maxNameLen {
		return ErrUnsafeName
	}
	if name == "." || name == ".." {
		return ErrUnsafeName
	}
	if strings.ContainsAny(name, `/\`) || strings.ContainsRune(name, 0) {
		return ErrUnsafeName
	}
	for _, r := range name {
		if r < 0x20 {
			return ErrUnsafeName
		}
	}
	return nil
}

type openConfig struct {
	reconcile bool
}

// Option 调整 OpenStore 的恢复行为。
type Option func(*openConfig)

// WithReconcile 决定日志恢复后是否与 files/ 磁盘目录对账。
// 默认开启；传 false 时只恢复到日志的最后一致状态（用于演示半记录恢复点）。
func WithReconcile(on bool) Option {
	return func(c *openConfig) { c.reconcile = on }
}

// RecoveryReport 记录一次打开 / 恢复过程中发生的全部事实，供验收与排障使用。
type RecoveryReport struct {
	// Replayed 是从一致日志前缀重放的记录条数。
	Replayed int
	// TornTail 表示日志尾部是否发现半条 / 坏记录并已截断。
	TornTail bool
	// TornReason 是尾部损坏原因。
	TornReason string
	// TornBytes 是被丢弃的尾部字节数。
	TornBytes int64
	// TruncatedTo 是截断后日志保留的长度（最后一致偏移）。
	TruncatedTo int64
	// Reconciled 表示是否执行了磁盘对账。
	Reconciled bool
	// Adopted 是磁盘有、清单无而补登的文件名（排序）。
	Adopted []string
	// Evicted 是清单有、磁盘无而剔除的文件名（排序）。
	Evicted []string
	// HealingEdits 是本次追加的补偿编辑条数。
	HealingEdits int
	// JournalRecordsAfter 是恢复 + 补偿后日志中的有效记录总数。
	JournalRecordsAfter int
}

// Usage 是清单记账与磁盘实测占用的对照。
type Usage struct {
	ManifestFiles  int
	DiskFiles      int
	ManifestBytes  int64
	DiskBytes      int64
	DriftBytes     int64
	MaxFileBytes   int64
	DriftFileEquiv float64 // |字节偏差| / 最大单文件字节，以“个文件”为单位
}

// Store 是磁盘支撑的文件清单。所有导出方法并发安全。
type Store struct {
	dir      string
	filesDir string
	logPath  string
	log      *os.File

	mu  sync.Mutex
	v   *Version
	seq int64
}

// OpenStore 打开（必要时创建）一个清单目录并完成恢复。
func OpenStore(dir string, opts ...Option) (*Store, *RecoveryReport, error) {
	cfg := openConfig{reconcile: true}
	for _, o := range opts {
		o(&cfg)
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, nil, err
	}
	filesDir := filepath.Join(dir, "files")
	if err := os.MkdirAll(filesDir, 0o755); err != nil {
		return nil, nil, err
	}
	logPath := filepath.Join(dir, "manifest.log")

	state, err := LoadJournal(logPath)
	if err != nil {
		return nil, nil, err
	}
	rep := &RecoveryReport{Replayed: len(state.Records), TruncatedTo: state.GoodLen}
	if state.Torn != nil {
		rep.TornTail = true
		rep.TornReason = state.Torn.Reason
		rep.TornBytes = state.Size - state.GoodLen
		if err := TruncateJournal(logPath, state.GoodLen); err != nil {
			return nil, rep, fmt.Errorf("截断半条日志失败: %w", err)
		}
	}

	logf, err := os.OpenFile(logPath, os.O_RDWR|os.O_CREATE|os.O_APPEND, 0o644)
	if err != nil {
		return nil, rep, err
	}
	s := &Store{dir: dir, filesDir: filesDir, logPath: logPath, log: logf, v: New()}
	for _, r := range state.Records {
		if err := s.v.Apply(r.FileMeta(), r.Op == OpAdd); err != nil {
			_ = logf.Close()
			return nil, rep, fmt.Errorf("重放编辑 seq=%d name=%q: %w", r.Seq, r.Name, err)
		}
		if r.Seq > s.seq {
			s.seq = r.Seq
		}
	}
	if cfg.reconcile {
		rep.Reconciled = true
		if err := s.reconcileLocked(rep); err != nil {
			_ = logf.Close()
			return nil, rep, err
		}
	}
	rep.JournalRecordsAfter = rep.Replayed + rep.HealingEdits
	return s, rep, nil
}

// Root 返回清单根目录。
func (s *Store) Root() string { return s.dir }

// FilesDir 返回真实数据文件目录。
func (s *Store) FilesDir() string { return s.filesDir }

// JournalPath 返回编辑日志路径。
func (s *Store) JournalPath() string { return s.logPath }

// reconcileLocked 扫描磁盘并把分歧以补偿编辑的形式写回日志。
// 调用方必须持有 s.mu 或处于单线程打开阶段。
func (s *Store) reconcileLocked(rep *RecoveryReport) error {
	disk, err := scanDiskFiles(s.filesDir)
	if err != nil {
		return err
	}
	listed := map[string]FileMeta{}
	for _, m := range s.v.Files() {
		listed[m.Name] = m
	}
	names := make([]string, 0, len(disk)+len(listed))
	seen := map[string]bool{}
	for n := range disk {
		if !seen[n] {
			seen[n] = true
			names = append(names, n)
		}
	}
	for n := range listed {
		if !seen[n] {
			seen[n] = true
			names = append(names, n)
		}
	}
	sort.Strings(names)
	for _, name := range names {
		dm, onDisk := disk[name]
		mm, inList := listed[name]
		switch {
		case onDisk && !inList:
			// 磁盘上的在用文件在清单里缺失：补登。
			meta := FileMeta{Level: 0, Name: name, Bytes: dm.Bytes}
			if err := s.v.Apply(meta, true); err != nil {
				return err
			}
			if err := s.appendEditLocked(OpAdd, meta); err != nil {
				return err
			}
			rep.Adopted = append(rep.Adopted, name)
		case inList && !onDisk:
			// 清单里仍登记但磁盘文件已删除：剔除。
			if err := s.v.Apply(mm, false); err != nil {
				return err
			}
			if err := s.appendEditLocked(OpRemove, mm); err != nil {
				return err
			}
			rep.Evicted = append(rep.Evicted, name)
		}
	}
	rep.HealingEdits = len(rep.Adopted) + len(rep.Evicted)
	return nil
}

// appendEditLocked 追加一条编辑帧并刷盘。
func (s *Store) appendEditLocked(op Op, meta FileMeta) error {
	s.seq++
	rec := Record{Seq: s.seq, Op: op, Level: meta.Level, Name: meta.Name, Bytes: meta.Bytes}
	frame, err := EncodeFrame(rec)
	if err != nil {
		return err
	}
	if _, err := s.log.Write(frame); err != nil {
		return err
	}
	return s.log.Sync()
}

func (s *Store) lookupLocked(name string) (FileMeta, bool) {
	for _, m := range s.v.Files() {
		if m.Name == name {
			return m, true
		}
	}
	return FileMeta{}, false
}

// List 返回按文件名排序的文件元数据副本——顺序确定是多轮重启
// 结果可复现、可哈希比对的前提。
func (s *Store) List() []FileMeta {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := s.v.Files()
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

// Lookup 返回单个文件的元数据。
func (s *Store) Lookup(name string) (FileMeta, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.lookupLocked(name)
}

// ReadFile 按清单读取数据文件；清单中不存在的名字返回 model.ErrNotFound，
// 不会把“已删除的幽灵文件”当成可读对象。
func (s *Store) ReadFile(name string) ([]byte, error) {
	if err := SafeName(name); err != nil {
		return nil, err
	}
	s.mu.Lock()
	_, ok := s.lookupLocked(name)
	s.mu.Unlock()
	if !ok {
		return nil, fmt.Errorf("%w: %s", model.ErrNotFound, name)
	}
	return os.ReadFile(filepath.Join(s.filesDir, name))
}

// PutFile 以“先原子落数据、再登记日志”的顺序新增一个文件。
// 数据文件通过临时文件 + rename 原子就位，崩溃在任意一步都能被
// 重启对账收敛。
func (s *Store) PutFile(name string, data []byte) error {
	if err := SafeName(name); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.lookupLocked(name); ok {
		return fmt.Errorf("%w: %s", model.ErrBadOption, name)
	}
	tmp, err := os.CreateTemp(s.filesDir, ".tmp-*")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpName)
		}
	}()
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	final := filepath.Join(s.filesDir, name)
	if err := os.Rename(tmpName, final); err != nil {
		return err
	}
	cleanup = false
	syncDir(s.filesDir)

	meta := FileMeta{Level: 0, Name: name, Bytes: int64(len(data))}
	if err := s.v.Apply(meta, true); err != nil {
		return err
	}
	return s.appendEditLocked(OpAdd, meta)
}

// RemoveFile 以“先删数据、再记删除日志”的顺序移除文件。
// 若崩溃发生在两步之间，重启对账会把残留的清单条目作为幽灵剔除。
func (s *Store) RemoveFile(name string) error {
	if err := SafeName(name); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	meta, ok := s.lookupLocked(name)
	if !ok {
		return fmt.Errorf("%w: %s", model.ErrNotFound, name)
	}
	if err := os.Remove(filepath.Join(s.filesDir, name)); err != nil && !os.IsNotExist(err) {
		return err
	}
	syncDir(s.filesDir)
	if err := s.v.Apply(meta, false); err != nil {
		return err
	}
	return s.appendEditLocked(OpRemove, meta)
}

// Usage 对照清单记账字节数与磁盘实测字节数。
func (s *Store) Usage() (Usage, error) {
	s.mu.Lock()
	listed := s.v.Files()
	s.mu.Unlock()
	disk, err := scanDiskFiles(s.filesDir)
	if err != nil {
		return Usage{}, err
	}
	u := Usage{ManifestFiles: len(listed), DiskFiles: len(disk)}
	for _, m := range listed {
		u.ManifestBytes += m.Bytes
		if m.Bytes > u.MaxFileBytes {
			u.MaxFileBytes = m.Bytes
		}
	}
	for _, m := range disk {
		u.DiskBytes += m.Bytes
		if m.Bytes > u.MaxFileBytes {
			u.MaxFileBytes = m.Bytes
		}
	}
	d := u.ManifestBytes - u.DiskBytes
	if d < 0 {
		d = -d
	}
	u.DriftBytes = d
	if u.MaxFileBytes > 0 {
		u.DriftFileEquiv = float64(u.DriftBytes) / float64(u.MaxFileBytes)
	}
	return u, nil
}

// StateHash 对排序后的清单内容求 SHA-256，用于跨重启比对是否漂移。
func (s *Store) StateHash() string {
	return HashFiles(s.List())
}

// HashFiles 对文件元数据按名字排序后求 SHA-256；顺序无关、内容敏感，
// 供验收场景在进程外独立比对多轮重启的清单是否完全一致。
func HashFiles(fs []FileMeta) string {
	ordered := append([]FileMeta(nil), fs...)
	sort.Slice(ordered, func(i, j int) bool { return ordered[i].Name < ordered[j].Name })
	h := sha256.New()
	for _, m := range ordered {
		fmt.Fprintf(h, "%s|%d|%d\n", m.Name, m.Level, m.Bytes)
	}
	return hex.EncodeToString(h.Sum(nil))
}

// Close 关闭日志文件。
func (s *Store) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.log == nil {
		return nil
	}
	err := s.log.Close()
	s.log = nil
	return err
}

// scanDiskFiles 列出数据目录中的常规文件（跳过原子写临时文件）。
func scanDiskFiles(dir string) (map[string]FileMeta, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	out := make(map[string]FileMeta, len(entries))
	for _, e := range entries {
		if e.IsDir() || strings.HasPrefix(e.Name(), ".tmp-") {
			continue
		}
		info, err := e.Info()
		if err != nil {
			return nil, err
		}
		if !info.Mode().IsRegular() {
			continue
		}
		out[e.Name()] = FileMeta{Level: 0, Name: e.Name(), Bytes: info.Size()}
	}
	return out, nil
}

// syncDir 刷目录项（rename / unlink 的持久性）。
func syncDir(dir string) {
	f, err := os.Open(dir)
	if err != nil {
		return
	}
	_ = f.Sync()
	_ = f.Close()
}
