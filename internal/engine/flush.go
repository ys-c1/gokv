package engine

import (
	"context"

	"gokv/internal/sstable"
)

// Flush 把当前活跃 memtable 轮转并落为一个 L0 SST。
// 协议顺序：轮转内存与 WAL 代际 → 写 SST（tmp→rename+fsync）→
// 追加清单 Flush 提交（提交点）→ 切换版本/读视图 → 删除旧 WAL。
// 任一步骤被强杀，重启都能通过清单 + WAL 恢复，不丢不重。
func (db *DB) Flush() error { return db.flushOnce(db.bgCtx) }

func (db *DB) flushOnce(ctx context.Context) error {
	db.flushMu.Lock()
	defer db.flushMu.Unlock()

	// 1) 在 writeMu 屏障下轮转：此后所有 Put 进入新 mem 与新 WAL，
	//    旧 mem 的全部写入都已完成（Put 临界区持同一把锁）。
	db.writeMu.Lock()
	db.pointerMu.RLock()
	oldMem := db.active
	oldWAL := db.wal
	oldGen := db.walGen
	db.pointerMu.RUnlock()
	if oldMem.bytes() == 0 {
		db.writeMu.Unlock()
		return nil
	}
	newMem := newMemTable(db.opts.MemtableBytes)
	newWAL, err := createWAL(db.walPath(oldGen + 1))
	if err != nil {
		db.writeMu.Unlock()
		return err
	}
	db.pointerMu.Lock()
	db.active = newMem
	db.imm = oldMem
	db.pointerMu.Unlock()
	db.wal = newWAL
	db.walGen = oldGen + 1
	if oldWAL != nil {
		_ = oldWAL.Close() // 旧 WAL 的记录在每个 Put 返回前均已 Sync
	}
	db.writeMu.Unlock()

	// 2) 慢 I/O 在锁外执行；读路径经 imm 仍可读到旧表。
	recs := oldMem.flushRecords()
	meta, err := db.writeSST(ctx, recs, "flush")
	if err != nil {
		return err
	}

	// 3) 清单提交点。
	if err := db.appendEdit(flushEdit(meta)); err != nil {
		return err
	}

	// 4) 切换版本与读视图，登记表缓存。
	db.pointerMu.Lock()
	db.ver = db.ver.withFlush(meta)
	db.imm = nil
	db.pointerMu.Unlock()
	if t, err := sstable.OpenV2(meta.Path); err == nil {
		db.tableMu.Lock()
		db.tables[meta.ID] = t
		db.tableMu.Unlock()
	}

	// 5) 旧 WAL 已完成使命；崩溃残留时恢复侧会幂等重放。
	_ = removeFile(db.walPath(oldGen))

	db.metrics.FlushBytesWritten.Add(meta.Bytes)
	return nil
}

// withFlush 返回加入新 L0 文件后的新版本（COW，不改旧版本）。
func (v *Version) withFlush(m *FileMeta) *Version {
	nv := &Version{
		L0: append(append([]*FileMeta{}, v.L0...), m),
		L1: append([]*FileMeta{}, v.L1...),
	}
	sortFileMetaByID(nv.L0)
	return nv
}
