package engine

// background 是刷盘与压缩的单一后台工作协程，按需被唤醒，
// 空闲时不占用 CPU，也不随时间累积句柄或 goroutine。
func (db *DB) background() {
	defer db.wg.Done()
	for {
		select {
		case <-db.closeCh:
			return
		case <-db.compactCh:
			db.sg.RLock()
			imm := db.imm != nil
			needCompact := len(db.segments) >= db.opts.MaxSegments
			db.sg.RUnlock()
			if imm {
				if err := db.flushMem(); err != nil {
					continue
				}
			}
			if needCompact {
				if err := db.compactAll(); err != nil {
					continue
				}
			}
		}
	}
}
