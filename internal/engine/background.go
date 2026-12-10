package engine

import (
	"os"
	"time"

	"gokv/internal/model"
)

// backgroundLoop 单 goroutine 驱动 WAL 组提交与后台刷盘/压缩，
// 避免多个后台任务并发安装版本带来的复杂度。
func (s *Store) backgroundLoop() {
	defer s.bgWg.Done()
	commitTicker := time.NewTicker(s.opt.CommitInterval)
	defer commitTicker.Stop()
	maintTicker := time.NewTicker(time.Second)
	defer maintTicker.Stop()

	for {
		select {
		case <-s.bgStop:
			return
		case <-s.commitKick:
			s.commitWAL()
		case <-commitTicker.C:
			s.commitWAL()
		case <-s.bgKick:
			s.runMaintenance()
		case <-maintTicker.C:
			s.runMaintenance()
		}
	}
}

// commitWAL 把当前活跃 WAL 刷盘，并唤醒等待组提交的写请求。
func (s *Store) commitWAL() {
	s.walMu.Lock()
	w := s.activeWAL
	var err error
	if w != nil {
		err = w.Sync()
	}
	seq := s.appendSeq.Load()
	s.walMu.Unlock()

	s.commitMu.Lock()
	if err != nil {
		s.commitErr = err
	}
	s.durableSeq.Store(seq)
	s.commitCond.Broadcast()
	s.commitMu.Unlock()
}

// runMaintenance 执行一轮刷盘 + 压缩；bgMu 保证与 Close 的收尾不重叠。
func (s *Store) runMaintenance() {
	s.bgMu.Lock()
	defer s.bgMu.Unlock()
	s.flushImmutable()
	s.maybeCompact()
}

// flushImmutable 把所有冻结内存表依次刷成 L0 SST。
func (s *Store) flushImmutable() {
	for {
		s.memLock.Lock()
		if len(s.imm) == 0 {
			s.memLock.Unlock()
			return
		}
		fm := s.imm[0]
		s.imm = s.imm[1:]
		s.memLock.Unlock()

		if err := s.flushOne(fm); err != nil {
			// 刷盘失败不应静默丢数据：把表放回队首并记录，等待下轮重试。
			// 实际环境中多为磁盘故障；这里保留内存数据不丢。
			s.memLock.Lock()
			s.imm = append([]*immTable{fm}, s.imm...)
			s.memLock.Unlock()
			return
		}
	}
}

func (s *Store) flushOne(fm *immTable) error {
	f, err := s.writeMemtableSST(fm.table, 0)
	if err != nil {
		return err
	}
	remove := map[*File]bool{}
	nv := s.versionWithFiles(0, []*File{f}, remove)
	if err := s.installVersion(nv, true); err != nil {
		_ = f.r.Close()
		return err
	}
	s.flushes.Add(1)

	// SST 已入清单，旧 WAL 可以关闭并删除。
	if fm.wal != nil {
		_ = fm.wal.Close()
	}
	if fm.walPath != "" {
		_ = os.Remove(fm.walPath)
	}
	return nil
}

// Close 优雅关闭：停止后台、把活跃表刷盘、释放当前版本（保留磁盘文件）。
// 约定调用方应先停止所有读写；多次调用安全。
func (s *Store) Close() error {
	s.closeOnce.Do(func() {
		s.closed.Store(true)
		close(s.bgStop)
		s.bgWg.Wait()

		s.bgMu.Lock()
		// 把仍活跃的内存表转为待刷盘。
		s.memLock.Lock()
		if s.active != nil && s.active.Len() > 0 {
			s.imm = append(s.imm, &immTable{
				table:   s.active,
				wal:     s.activeWAL,
				walPath: walPath(s.opt.Dir, s.activeWID),
				id:      s.activeWID,
			})
			s.active = nil
		}
		s.memLock.Unlock()

		s.flushImmutable()
		s.bgMu.Unlock()

		s.walMu.Lock()
		if s.activeWAL != nil {
			_ = s.activeWAL.Close()
			s.activeWAL = nil
		}
		s.walMu.Unlock()

		if v := s.cur.Load(); v != nil {
			v.releaseSnap()
			s.cur.Store(nil)
		}
	})
	return nil
}

// ErrClosed 透传，方便调用方判断。
var ErrClosed = model.ErrClosed
