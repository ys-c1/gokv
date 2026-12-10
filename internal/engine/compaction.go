package engine

import (
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"time"

	"gokv/internal/model"
)

// compactionPlan 描述一轮整理。
type compactionPlan struct {
	srcLevel int
	outLevel int
	inputs   []*FileMeta
}

// levelScore 返回某层的超线分数（>=1 表示达到整理条件）。
// 字节维度以几何增长的层目标为准；文件数维度按「分片大小」归一化，
// 使深层由多个 8MB 级分片组成的健康布局不会因文件数固定上限而无限原地重写。
func (db *DB) levelScore(ver *Version, l int) float64 {
	o := db.opts
	bytes := ver.LevelBytes(l)
	target := o.levelTargetBytes(l)
	byteScore := 0.0
	if target > 0 {
		byteScore = float64(bytes) / float64(target)
	}
	files := len(ver.Levels[l])
	shardEquiv := float64(bytes)/float64(o.MaxOutputBytes) + 1
	fileLimit := math.Max(float64(o.LevelMaxFiles), shardEquiv*1.5)
	fileScore := float64(files) / fileLimit
	if fileScore > byteScore {
		return fileScore
	}
	return byteScore
}

// planCompaction 依据当前版本与稳定选择器给出下一轮计划；无工作返回 nil。
// force=true 时绕过迟滞/去抖直接取最热点层（仅供测量后 Drain 与测试收敛，
// 不计入选择器切换统计）；生产后台路径始终走稳定选择器。
// 调用方持有 maintMu。
func (db *DB) planCompaction(force bool) *compactionPlan {
	db.versionMu.RLock()
	ver := db.ver
	db.versionMu.RUnlock()
	if ver == nil {
		return nil
	}
	o := db.opts
	maxL := len(ver.Levels)

	// L0：文件数达触发线即整理（L0 文件区间重叠，不能用分层迟滞，
	// 否则会累积过多重叠文件拖慢 L0 探测）。
	if len(ver.Levels[0]) >= o.L0Trigger {
		inputs := append([]*FileMeta(nil), ver.Levels[0]...)
		out := 1
		if out >= maxL {
			out = maxL - 1
		}
		lo, hi := rangeOf(inputs)
		for _, f := range ver.Levels[out] {
			if rangesOverlap(f.MinKey, f.MaxKey, lo, hi) {
				inputs = append(inputs, f)
			}
		}
		return &compactionPlan{srcLevel: 0, outLevel: out, inputs: inputs}
	}

	// L>=1：计算分数；没有任何层过线时不打扰选择器（不计决策/切换）。
	scores := make([]float64, maxL)
	best := -1
	for l := 1; l < maxL; l++ {
		scores[l] = db.levelScore(ver, l)
		if scores[l] >= 1 && (best < 0 || scores[l] > scores[best]) {
			best = l
		}
	}
	if best < 0 {
		return nil
	}

	var src int
	if force {
		// 收敛模式：直接整理最热点层，不触碰稳定选择器状态。
		src = best
	} else {
		// 稳定选择：迟滞 + 去抖决定「整理哪一层」，把相邻层计数接近时的
		// 来回切换钳到配置速率以内；冷却等待时返回 nil，由后台下拍重试。
		d := db.sel.Decide(scores)
		if d.Chosen < 0 {
			return nil
		}
		src = d.Chosen
	}
	out := src + 1
	if out >= maxL {
		out = maxL - 1 // 最深层：原地归并，层数不再增长
	}

	inputs := append([]*FileMeta(nil), ver.Levels[src]...)
	if out != src {
		lo, hi := rangeOf(inputs)
		for _, f := range ver.Levels[out] {
			if rangesOverlap(f.MinKey, f.MaxKey, lo, hi) {
				inputs = append(inputs, f)
			}
		}
	}
	return &compactionPlan{srcLevel: src, outLevel: out, inputs: inputs}
}

// CompactOnce 执行一轮受稳定选择器约束的选择+整理；无候选/冷却等待时
// 返回 (false,nil)。后台循环与普通测试使用。
func (db *DB) CompactOnce() (bool, error) {
	return db.compactOnce(false)
}

// CompactOnceForced 强制执行一轮最热点整理，跳过换层去抖（Drain/测试用）。
func (db *DB) CompactOnceForced() (bool, error) {
	return db.compactOnce(true)
}

func (db *DB) compactOnce(force bool) (bool, error) {
	db.maintMu.Lock()
	defer db.maintMu.Unlock()
	if db.closed.Load() {
		return false, ErrClosed
	}
	plan := db.planCompaction(force)
	if plan == nil || len(plan.inputs) == 0 {
		return false, nil
	}
	return db.executeCompaction(plan)
}

// Drain 用强制选择反复整理直到没有候选或超时（验收在测量结束后让布局
// 稳定、再关库重开核对；强制路径不影响测量窗口内的切换统计）。
func (db *DB) Drain(ctx context.Context, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for {
		if time.Now().After(deadline) {
			return errors.New("engine: Drain 超时")
		}
		if ctx != nil {
			select {
			case <-ctx.Done():
				return ctx.Err()
			default:
			}
		}
		ok, err := db.CompactOnceForced()
		if err != nil {
			return err
		}
		if !ok {
			return nil
		}
	}
}

// executeCompaction 执行计划：k 路归并 → 分片写 tmp → rename →
// 清单提交 → 版本换装 → 关闭/删除输入。调用方持有 maintMu。
func (db *DB) executeCompaction(plan *compactionPlan) (bool, error) {
	db.versionMu.RLock()
	srcs := make([]*Table, 0, len(plan.inputs))
	for _, f := range plan.inputs {
		t := db.tables[f.ID]
		if t == nil {
			db.versionMu.RUnlock()
			return false, fmt.Errorf("%w: 整理输入表 %d 未打开", model.ErrCorrupt, f.ID)
		}
		srcs = append(srcs, t)
	}
	db.versionMu.RUnlock()

	// 只有最深层原地全量归并时才能安全丢弃墓碑（其下已无更旧层级）；
	// 其余情况保留墓碑以遮蔽更深层的旧版本，避免删除复活。
	dropTomb := plan.outLevel == db.opts.MaxLevels-1

	outputs, err := db.mergeToLevel(plan.inputs, srcs, plan.outLevel, dropTomb)
	if err != nil {
		return false, err
	}

	inputIDs := make([]uint64, 0, len(plan.inputs))
	idSet := make(map[uint64]*FileMeta, len(plan.inputs))
	for _, f := range plan.inputs {
		inputIDs = append(inputIDs, f.ID)
		idSet[f.ID] = f
	}

	if len(outputs) == 0 {
		// 输入全部是被清理的墓碑：提交一条只删输入的清单。
		edit := Edit{Kind: KindCompact, OutLevel: plan.outLevel, Inputs: inputIDs}
		if err := db.appendEdit(edit); err != nil {
			return false, err
		}
		db.installCompaction(inputIDs, nil, plan.outLevel, idSet)
		db.met.Compactions.Add(1)
		return true, nil
	}

	// 统一 rename（清单提交前完成；清单是唯一提交点）。
	for _, m := range outputs {
		tmp := filepath.Join(db.dir, tmpName(m.ID))
		final := filepath.Join(db.dir, m.Name)
		if err := os.Rename(tmp, final); err != nil {
			for _, om := range outputs {
				_ = os.Remove(filepath.Join(db.dir, tmpName(om.ID)))
			}
			return false, err
		}
	}
	if err := syncDir(db.dir); err != nil {
		for _, m := range outputs {
			_ = os.Remove(filepath.Join(db.dir, m.Name))
		}
		return false, err
	}

	edit := Edit{Kind: KindCompact, OutLevel: plan.outLevel, Inputs: inputIDs}
	for _, m := range outputs {
		edit.Outputs = append(edit.Outputs, *m)
	}
	if err := db.appendEdit(edit); err != nil {
		for _, m := range outputs {
			_ = os.Remove(filepath.Join(db.dir, m.Name))
		}
		return false, err
	}
	db.installCompaction(inputIDs, outputs, plan.outLevel, idSet)

	db.met.Compactions.Add(1)
	var inBytes, outBytes int64
	for _, f := range plan.inputs {
		inBytes += f.Bytes
	}
	for _, m := range outputs {
		outBytes += m.Bytes
	}
	db.met.CompactInputs.Add(inBytes)
	db.met.CompactBytes.Add(outBytes)
	return true, nil
}

// installCompaction 在清单提交后原子换装版本、登记新表、关闭并删除旧表。
func (db *DB) installCompaction(inputIDs []uint64, outputs []*FileMeta, outLevel int, idSet map[uint64]*FileMeta) {
	db.versionMu.Lock()
	db.ver = db.ver.WithCompact(inputIDs, outputs, outLevel)

	var oldTables []*Table
	for _, id := range inputIDs {
		if t, ok := db.tables[id]; ok {
			oldTables = append(oldTables, t)
			delete(db.tables, id)
		}
	}
	for _, m := range outputs {
		if _, ok := db.tables[m.ID]; ok {
			continue
		}
		t, err := OpenTable(filepath.Join(db.dir, m.Name))
		if err == nil {
			db.tables[m.ID] = t
		}
	}
	db.versionMu.Unlock()

	// 旧表在版本换装临界区之后才 Close：持 RLock 的读请求已在 Lock 时
	// 全部退出，新请求只会看到新版本。
	for _, t := range oldTables {
		_ = t.Close()
	}
	for _, id := range inputIDs {
		db.cache.PurgeFile(id)
		_ = os.Remove(filepath.Join(db.dir, sstName(id)))
	}
}

// mergeToLevel 多路归并并按 MaxOutputBytes 分片写出 tmp 文件。
func (db *DB) mergeToLevel(inputs []*FileMeta, srcs []*Table, outLevel int, dropTomb bool) ([]*FileMeta, error) {
	o := db.opts
	var totalRecs uint64
	var totalBytes int64
	for i, t := range srcs {
		totalRecs += t.NumRecords()
		totalBytes += inputs[i].Bytes
	}
	expectedShards := int(totalBytes / o.MaxOutputBytes)
	if expectedShards < 1 {
		expectedShards = 1
	}
	estPerShard := int(totalRecs/uint64(expectedShards)) + 1

	var outputs []*FileMeta
	var curFile *os.File
	var curW *SSTWriter
	var curSink *pacedWriter
	var curID uint64
	var curMin, curMax string
	var curN uint64
	var curSeq uint64

	startFile := func() error {
		id := db.nextID.Add(1)
		curID = id
		f, err := os.Create(filepath.Join(db.dir, tmpName(id)))
		if err != nil {
			return err
		}
		curFile = f
		curSink = &pacedWriter{f: f, pacer: db.pacer, chunk: o.CompactChunk}
		curW = NewSSTWriter(curSink, SSTOptions{
			BlockTarget: o.BlockTarget,
			BloomFPRate: o.BloomFPRate,
			EstKeys:     estPerShard,
		})
		curMin, curMax = "", ""
		curN, curSeq = 0, 0
		return nil
	}
	finishFile := func() (*FileMeta, error) {
		if curW == nil {
			return nil, nil
		}
		if err := curW.Finish(); err != nil {
			return nil, err
		}
		if err := curFile.Sync(); err != nil {
			return nil, err
		}
		if err := curFile.Close(); err != nil {
			return nil, err
		}
		st, err := os.Stat(filepath.Join(db.dir, tmpName(curID)))
		if err != nil {
			return nil, err
		}
		m := &FileMeta{
			ID: curID, Level: outLevel, Name: sstName(curID),
			MinKey: curMin, MaxKey: curMax, Records: curN,
			Bytes: st.Size(), MaxSeq: curSeq,
		}
		outputs = append(outputs, m)
		curW, curFile, curSink = nil, nil, nil
		return m, nil
	}
	cleanup := func() {
		if curFile != nil {
			_ = curFile.Close()
		}
		if curID != 0 {
			_ = os.Remove(filepath.Join(db.dir, tmpName(curID)))
		}
		for _, m := range outputs {
			_ = os.Remove(filepath.Join(db.dir, tmpName(m.ID)))
		}
	}

	if err := startFile(); err != nil {
		return nil, err
	}
	emit := func(r Record) error {
		if dropTomb && r.Deleted {
			return nil
		}
		if err := curW.Add(r); err != nil {
			return err
		}
		if curN == 0 {
			curMin = r.Key
		}
		curMax = r.Key
		curN++
		if r.Seq > curSeq {
			curSeq = r.Seq
		}
		if curW.BytesWritten() >= o.MaxOutputBytes {
			if _, err := finishFile(); err != nil {
				return err
			}
			return startFile()
		}
		return nil
	}
	if err := kwayMerge(srcs, emit); err != nil {
		cleanup()
		return nil, err
	}
	if _, err := finishFile(); err != nil {
		cleanup()
		return nil, err
	}
	return outputs, nil
}

// backgroundLoop 是唯一的后台维护 goroutine：事件唤醒 + 周期检查。
// 所有维护操作自身串行于 maintMu，这里保证 flush 与整理按序推进。
func (db *DB) backgroundLoop() {
	defer close(db.bgDone)
	ticker := time.NewTicker(db.opts.CompactInterval)
	defer ticker.Stop()
	for {
		select {
		case <-db.closeCh:
			return
		case <-db.kick:
			db.runMaintenance()
		case <-ticker.C:
			db.runMaintenance()
		}
	}
}

func (db *DB) runMaintenance() {
	if db.closed.Load() {
		return
	}
	if ms := db.active.Load(); ms != nil && ms.full() {
		if err := db.Flush(); err != nil && !errors.Is(err, ErrClosed) {
			return
		}
	}
	// 一次唤醒最多推进 6 轮整理，避免单个 goroutine 长时间独占。
	for i := 0; i < 6; i++ {
		ok, err := db.CompactOnce()
		if err != nil {
			return
		}
		if !ok {
			return
		}
	}
}
