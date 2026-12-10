package engine

import (
	"context"
	"os"
	"path/filepath"

	"gokv/internal/sstable"
)

// pacedSink 把每个 SST 帧（一个数据块/索引/页脚）的写出纳入暂停门与
// 自适应令牌桶节拍；单次 Write 最多一个块（约 64KiB），不会出现大 I/O 突发。
type pacedSink struct {
	dst     *os.File
	db      *DB
	ctx     context.Context
	stage   string
	written int64
}

func (s *pacedSink) Write(p []byte) (int, error) {
	if err := s.db.waitPause(s.ctx); err != nil {
		return 0, err
	}
	if err := s.db.pacer.Wait(s.ctx, len(p)); err != nil {
		return 0, err
	}
	n, err := s.dst.Write(p)
	s.written += int64(n)
	if err == nil && s.db.opts.OnChunk != nil {
		s.db.opts.OnChunk(s.stage)
	}
	return n, err
}

// writeSST 把有序记录写成 v2 SST：临时文件 → 分块校验写出 → Sync →
// 原子 rename 到最终路径并 fsync 目录。返回的 meta 尚未写入清单，
// 调用方负责追加提交编辑（flush 的 Flush 编辑或 compaction 的 Compact 编辑）。
func (db *DB) writeSST(ctx context.Context, recs []record, stage string) (*FileMeta, error) {
	id := db.nextFileID.Add(1) - 1
	tmpPath := sstTmpPath(db.dir, id)
	finalPath := sstPath(db.dir, id)

	f, err := os.Create(tmpPath)
	if err != nil {
		return nil, err
	}
	sink := &pacedSink{dst: f, db: db, ctx: ctx, stage: stage}
	w := sstable.NewV2Writer(sink, sstable.V2Options{BlockTarget: db.opts.BlockTarget})
	minKey, maxKey := "", ""
	var maxSeq uint64
	for i, r := range recs {
		sr := sstable.Record{Seq: r.Seq, Key: r.Key, Value: r.Value, Deleted: r.Deleted}
		if err := w.Add(sr); err != nil {
			_ = f.Close()
			_ = os.Remove(tmpPath)
			return nil, err
		}
		if i == 0 {
			minKey = r.Key
		}
		maxKey = r.Key
		if r.Seq > maxSeq {
			maxSeq = r.Seq
		}
	}
	if err := w.Finish(); err != nil {
		_ = f.Close()
		_ = os.Remove(tmpPath)
		return nil, err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		_ = os.Remove(tmpPath)
		return nil, err
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return nil, err
	}
	if err := syncDir(filepath.Join(db.dir, sstDirName)); err != nil {
		_ = os.Remove(tmpPath)
		return nil, err
	}
	if err := os.Rename(tmpPath, finalPath); err != nil {
		_ = os.Remove(tmpPath)
		return nil, err
	}
	if err := syncDir(filepath.Join(db.dir, sstDirName)); err != nil {
		return nil, err
	}
	st, err := os.Stat(finalPath)
	if err != nil {
		return nil, err
	}
	return &FileMeta{
		ID: id, Level: 0, Path: finalPath,
		MinKey: minKey, MaxKey: maxKey,
		Records: w.NumRecords(), Bytes: st.Size(), MaxSeq: maxSeq,
	}, nil
}
