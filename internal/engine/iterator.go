package engine

// TableIterator 顺序遍历一个 SST 的全部记录，按 key 升序、块间流式读取，
// 不把整个文件载入内存（多路归并与 Scan 使用）。
type TableIterator struct {
	t        *Table
	blockIdx int
	recs     []Record
	pos      int
	cur      Record
	err      error
}

// NewIterator 创建迭代器。
func (t *Table) NewIterator() *TableIterator {
	return &TableIterator{t: t}
}

// Next 前进到下一条记录；返回 false 表示结束或出错（见 Err）。
func (it *TableIterator) Next() bool {
	for {
		if it.err != nil {
			return false
		}
		if it.recs != nil && it.pos < len(it.recs) {
			it.cur = it.recs[it.pos]
			it.pos++
			return true
		}
		if it.blockIdx >= len(it.t.entries) {
			return false
		}
		payload, err := it.t.ReadBlockFrame(it.blockIdx)
		it.blockIdx++
		if err != nil {
			it.err = err
			return false
		}
		recs, err := decodeRecords(payload)
		if err != nil {
			it.err = err
			return false
		}
		it.recs = recs
		it.pos = 0
	}
}

// Current 返回当前记录（Next 返回 true 后有效）。
func (it *TableIterator) Current() Record { return it.cur }

// Err 返回遍历中遇到的错误。
func (it *TableIterator) Err() error { return it.err }
