package engine

import "errors"

// ErrBadLSN 表示请求的位点已不可读（早于仍存活的最老快照，或引擎配置
// 为不再保留历史）。
var ErrBadLSN = errors.New("该位点的历史已不可读")

// Snapshot 是位点固定的只读视图。段文件在 Close 之前不会真正被关闭，
// 因此并发压缩不会让快照读到被删除或被重写的数据。
type Snapshot struct {
	db   *DB
	id   int
	lsn  uint64
	mem  *memSnapshot
	imm  *memSnapshot
	segs []*segment
}

// LSN 返回快照位点。
func (s *Snapshot) LSN() uint64 { return s.lsn }

// get 返回位点处该键的最新版本。最新的来源优先：内存表、不可变内存表，
// 再按段加入顺序从新到旧。段读取失败会作为快照不可用上报，绝不把它
// 误判成“键不存在”。
func (s *Snapshot) get(key string) (version, bool, error) {
	if v, ok := s.mem.get(key, s.lsn); ok {
		return v, true, nil
	}
	if s.imm != nil {
		if v, ok := s.imm.get(key, s.lsn); ok {
			return v, true, nil
		}
	}
	for i := len(s.segs) - 1; i >= 0; i-- {
		seg := s.segs[i]
		if seg.count == 0 || seg.minLSN > s.lsn {
			continue
		}
		r, ok, err := seg.lookup(key, s.lsn)
		if err != nil {
			return version{}, false, err
		}
		if ok {
			return version{lsn: r.LSN, del: r.Del, val: r.Val}, true, nil
		}
	}
	return version{}, false, nil
}

// Get 按快照位点读取；已删除或不存在返回 model.ErrNotFound。
func (s *Snapshot) Get(key string) ([]byte, error) {
	v, ok, err := s.get(key)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, errNotFound
	}
	return versionValue(v)
}

func (s *Snapshot) dropSegs() {
	for _, seg := range s.segs {
		seg.release()
	}
	s.segs = nil
}

// Close 释放快照钉住与段租约。
func (s *Snapshot) Close() error {
	if s.db == nil {
		return nil
	}
	s.dropSegs()
	if s.id != 0 {
		s.db.sg.Lock()
		err := s.db.pins.Release(s.id)
		s.db.sg.Unlock()
		s.id = 0
		s.db = nil
		return err
	}
	s.db = nil
	return nil
}

// SnapshotAt 在指定位点建立快照，用于读写一致性审计。
// 位点必须 >= 仍存活的最老快照位点，否则返回 ErrBadLSN。
//
// 注意：在“无钉住即只留最新版本”的压缩策略下，导出结束后再按导出
// 位点建快照通常已不可行。审计现网导出应在导出开始时同步钉住，或
// 像验收工具那样用独立的提交日志重放。
func (db *DB) SnapshotAt(lsn uint64) (*Snapshot, error) {
	db.sg.Lock()
	if lsn > db.lsn {
		db.sg.Unlock()
		return nil, ErrBadLSN
	}
	// 历史只保证从仍存活的最老快照位点起可读：更早的版本可能已被压缩
	// 按“无钉住即只留最新”的策略回收。这里如实拒绝，而不是返回错误数据。
	if o := db.pins.OldestLSN(); o >= 0 && int(lsn) < o {
		db.sg.Unlock()
		return nil, ErrBadLSN
	}
	if db.opts.NoHistory && lsn != db.lsn {
		db.sg.Unlock()
		return nil, ErrBadLSN
	}
	s := &Snapshot{db: db, lsn: lsn, mem: newMemSnapshot(db.mem), imm: db.immSnap}
	s.segs = make([]*segment, len(db.segments))
	copy(s.segs, db.segments)
	for _, seg := range s.segs {
		seg.acquire()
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
