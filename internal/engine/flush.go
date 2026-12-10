package engine

import (
	"os"
	"path/filepath"
)

// flushMem 把不可变内存表写成新段，然后发布段并回收旧 WAL 代次。
func (db *DB) flushMem() error {
	db.flushOnce.Lock()
	defer db.flushOnce.Unlock()

	db.sg.Lock()
	imm := db.imm
	immSnap := db.immSnap
	if imm == nil {
		db.sg.Unlock()
		return nil
	}
	oldGen := db.walGen
	db.sg.Unlock()

	seg, err := db.writeMemSegment(immSnap)
	if err != nil {
		db.sg.Lock()
		db.flushErr = err
		db.sg.Unlock()
		return err
	}
	if seg == nil {
		// 空内存表：直接释放，避免产生空段。
		db.sg.Lock()
		db.imm, db.immSnap = nil, nil
		db.sg.Unlock()
		_ = imm
		return nil
	}

	db.sg.Lock()
	db.segments = append(db.segments, seg)
	db.imm, db.immSnap = nil, nil
	names := db.segmentNamesLocked()
	db.stats.Flushes++
	nseg := len(db.segments)
	db.sg.Unlock()

	if err := db.writeManifest(names); err != nil {
		db.sg.Lock()
		db.flushErr = err
		db.sg.Unlock()
		return err
	}
	// 老代次 WAL 的记录已经全部落在新段中，可以删除。
	if !db.opts.NoWAL {
		removeWALsBefore(db.opts.Dir, oldGen)
	}
	if nseg >= db.opts.MaxSegments {
		select {
		case db.compactCh <- struct{}{}:
		default:
		}
	}
	return nil
}

// writeMemSegment 把内存表快照写成有序段文件；空表返回 nil。
func (db *DB) writeMemSegment(snap *memSnapshot) (*segment, error) {
	if snap == nil || snap.len() == 0 {
		return nil, nil
	}
	db.sg.Lock()
	n := db.nextSeg
	db.nextSeg++
	dir := db.opts.Dir
	db.sg.Unlock()

	tmp := filepath.Join(dir, "tmp.seg")
	w, err := newSegWriter(tmp)
	if err != nil {
		return nil, err
	}
	// 同一 key 的多个版本按 lsn 递增依次写出，段内因此有 (key, lsn) 序。
	for _, e := range snap.entries {
		for _, v := range e.vers {
			r := Record{Key: e.key, LSN: v.lsn, Del: v.del, Val: v.val}
			if err := w.add(r); err != nil {
				w.abort()
				return nil, err
			}
		}
	}
	if err := w.finish(); err != nil {
		w.abort()
		return nil, err
	}
	final := segPath(dir, n)
	if err := os.Rename(tmp, final); err != nil {
		os.Remove(tmp)
		return nil, err
	}
	return openSegment(final)
}

func removeWALsBefore(dir string, gen uint64) {
	gens, err := scanWALs(dir)
	if err != nil {
		return
	}
	for _, g := range gens {
		if g < gen {
			os.Remove(filepath.Join(dir, walName(g)))
		}
	}
}
