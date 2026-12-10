package compacttune

import (
	"container/heap"
	"context"
)

// mergeItem 是多路归并堆中的当前记录。
type mergeItem struct {
	rec Record
	src int
}

type mergeHeap []mergeItem

func (h mergeHeap) Len() int { return len(h) }
// 排序：key 升序；同 key 时 Seq 降序（最新版本先出，便于直接取赢家）。
func (h mergeHeap) Less(i, j int) bool {
	if h[i].rec.Key != h[j].rec.Key {
		return h[i].rec.Key < h[j].rec.Key
	}
	return h[i].rec.Seq > h[j].rec.Seq
}
func (h mergeHeap) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }
func (h *mergeHeap) Push(x any)        { *h = append(*h, x.(mergeItem)) }
func (h *mergeHeap) Pop() any {
	old := *h
	n := len(old)
	it := old[n-1]
	*h = old[:n-1]
	return it
}

// recordCursor 是有序记录游标（表块游标或内存表游标）。
type recordCursor interface {
	next() (Record, bool, error)
}

// mergeCursors 归并多个有序游标，对每个 key 只输出序列号最大的记录
// （墓碑也作为赢家输出，是否丢弃由调用方按合并范围决定）。
// 每处理 yieldEvery 条记录检查一次 ctx，保证取消/强杀钩子有响应点。
func mergeCursors(ctx context.Context, cursors []recordCursor, emit func(Record) error, yieldEvery int) error {
	if yieldEvery <= 0 {
		yieldEvery = 4096
	}
	h := &mergeHeap{}
	for i, c := range cursors {
		rec, ok, err := c.next()
		if err != nil {
			return err
		}
		if ok {
			heap.Push(h, mergeItem{rec: rec, src: i})
		}
	}
	processed := 0
	for h.Len() > 0 {
		if processed&(yieldEvery-1) == 0 {
			select {
			case <-ctx.Done():
				return ErrCancelled
			default:
			}
		}
		top := heap.Pop(h).(mergeItem)
		winner := top.rec
		// 排空同 key 的其余版本（堆内同 key 已按 seq 降序），
		// 并记录所有被弹出的游标——它们都要推进到下一条。
		poppedSrcs := map[int]bool{top.src: true}
		for h.Len() > 0 && (*h)[0].rec.Key == winner.Key {
			drop := heap.Pop(h).(mergeItem)
			poppedSrcs[drop.src] = true
			if drop.rec.Seq > winner.Seq {
				winner = drop.rec
			}
		}
		if err := emit(winner); err != nil {
			return err
		}
		processed++
		for src := range poppedSrcs {
			rec, ok, err := cursors[src].next()
			if err != nil {
				return err
			}
			if ok {
				heap.Push(h, mergeItem{rec: rec, src: src})
			}
		}
	}
	return nil
}

// mergeRecords 归并若干已经是 []Record 的有序/无序输入（测试与恢复用），
// 内部排序后按 key+seq 去重。
func mergeRecords(inputs [][]Record, dropTombstones bool) []Record {
	type kv struct {
		r Record
	}
	var all []Record
	for _, in := range inputs {
		all = append(all, in...)
	}
	// key 升序、seq 降序排序。
	sortRecordsForMerge(all)
	out := make([]Record, 0, len(all))
	for i := 0; i < len(all); {
		j := i + 1
		best := all[i]
		for j < len(all) && all[j].Key == best.Key {
			if all[j].Seq > best.Seq {
				best = all[j]
			}
			j++
		}
		if !dropTombstones || !best.Deleted {
			out = append(out, best)
		}
		i = j
	}
	return out
}

func sortRecordsForMerge(rs []Record) {
	// 简单插入/排序：规模仅用于测试与小恢复。
	for i := 1; i < len(rs); i++ {
		for j := i; j > 0 && recordLess(rs[j], rs[j-1]); j-- {
			rs[j], rs[j-1] = rs[j-1], rs[j]
		}
	}
}

func recordLess(a, b Record) bool {
	if a.Key != b.Key {
		return a.Key < b.Key
	}
	return a.Seq > b.Seq
}
