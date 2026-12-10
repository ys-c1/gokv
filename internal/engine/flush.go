package engine

import (
	"io"
	"os"
	"path/filepath"
)

// Flush 把当前活跃内存表轮转并刷成一个 L0 SST。
// 可由后台循环、Close 或验收显式调用；maintMu 保证与整理串行。
func (db *DB) Flush() error {
	db.maintMu.Lock()
	defer db.maintMu.Unlock()
	return db.flushLocked()
}

// flushLocked 调用方持有 maintMu。
func (db *DB) flushLocked() error {
	// 1) 写锁内原子轮转内存表与 WAL 世代：耗时的 SST 写出在锁外进行，
	//    写请求只在短暂的交换临界区内排队。
	db.writeMu.Lock()
	old := db.active.Load()
	if old == nil || old.count() == 0 {
		db.writeMu.Unlock()
		return nil
	}
	fresh := newMemstore(db.opts.MemtableBytes)
	db.active.Store(fresh)

	oldGen := db.walGen
	oldWALPath := walPathByGen(db.dir, oldGen)
	if db.wal != nil {
		_ = db.wal.Close()
	}
	db.walGen++
	if err := db.openWALGen(db.walGen); err != nil {
		db.writeMu.Unlock()
		return err
	}
	db.writeMu.Unlock()

	// 2) 快照排序记录并写 SST（tmp + fsync + 原子 rename + 目录 fsync）。
	recs := old.snapshot()
	meta, err := db.writeRecordsSST(recs)
	if err != nil {
		return err
	}

	// 3) 清单提交是唯一提交点。
	if err := db.appendEdit(Edit{Kind: KindFlush, Outputs: []FileMeta{*meta}}); err != nil {
		return err
	}

	// 4) 换装版本并登记已打开表。
	t, err := OpenTable(filepath.Join(db.dir, meta.Name))
	if err != nil {
		return err
	}
	db.versionMu.Lock()
	db.ver = db.ver.WithFlush(meta)
	db.tables[meta.ID] = t
	db.versionMu.Unlock()
	db.met.Flushes.Add(1)

	// 5) 旧 WAL 的记录已全部进入 SST 且清单已提交，删除旧世代。
	_ = os.Remove(oldWALPath)
	return nil
}

// writeRecordsSST 把一组已排序记录写成新 SST 并原子落位，返回元数据。
// 用于内存表刷盘与启动 WAL 检查点。
func (db *DB) writeRecordsSST(recs []Record) (*FileMeta, error) {
	id := db.nextID.Add(1)
	tmpPath := filepath.Join(db.dir, tmpName(id))
	finalPath := filepath.Join(db.dir, sstName(id))
	if err := WriteFile(tmpPath, recs, db.opts.BlockTarget, db.opts.BloomFPRate); err != nil {
		_ = os.Remove(tmpPath)
		return nil, err
	}
	if err := os.Rename(tmpPath, finalPath); err != nil {
		_ = os.Remove(tmpPath)
		return nil, err
	}
	if err := syncDir(db.dir); err != nil {
		return nil, err
	}
	st, err := os.Stat(finalPath)
	if err != nil {
		return nil, err
	}
	meta := &FileMeta{
		ID:      id,
		Level:   0,
		Name:    sstName(id),
		Records: uint64(len(recs)),
		Bytes:   st.Size(),
	}
	if len(recs) > 0 {
		meta.MinKey = recs[0].Key
		meta.MaxKey = recs[len(recs)-1].Key
		for _, r := range recs {
			if r.Seq > meta.MaxSeq {
				meta.MaxSeq = r.Seq
			}
		}
	}
	return meta, nil
}

// pacedWriter 把一次 SST 写出按 chunk 切分并经过令牌桶节流，
// 使后台整理的磁盘写入粒度有界、速率可控，减少与前台读的 I/O 竞争。
type pacedWriter struct {
	f     *os.File
	pacer *pacer
	chunk int
}

func (p *pacedWriter) Write(b []byte) (int, error) {
	total := len(b)
	for len(b) > 0 {
		n := len(b)
		if p.chunk > 0 && n > p.chunk {
			n = p.chunk
		}
		p.pacer.Wait(n)
		w, err := p.f.Write(b[:n])
		if err != nil {
			return total - len(b) + w, err
		}
		if w < n {
			return total - len(b) + w, io.ErrShortWrite
		}
		b = b[n:]
	}
	return total, nil
}
