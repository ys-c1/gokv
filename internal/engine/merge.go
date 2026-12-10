package engine

import (
	"container/heap"
)

// heapItem 是 k 路归并堆中某个来源的当前记录。
type heapItem struct {
	rec Record
	src int
}

type mergeHeap []heapItem

func (h mergeHeap) Len() int { return len(h) }
func (h mergeHeap) Less(i, j int) bool {
	if h[i].rec.Key != h[j].rec.Key {
		return h[i].rec.Key < h[j].rec.Key
	}
	// 同键时序号新的优先（仅影响分组内胜出选择，分组会再比较一次）。
	return h[i].rec.Seq > h[j].rec.Seq
}
func (h mergeHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }
func (h *mergeHeap) Push(x any)   { *h = append(*h, x.(heapItem)) }
func (h *mergeHeap) Pop() any {
	old := *h
	n := len(old)
	it := old[n-1]
	*h = old[:n-1]
	return it
}

// kwayMerge 流式归并多个有序 Table：同键取最大序号的记录（墓碑也是一种
// 记录，由调用方决定是否丢弃），每个键恰好回调一次，内存只与来源数相关。
func kwayMerge(srcs []*Table, emit func(Record) error) error {
	iters := make([]*TableIterator, len(srcs))
	h := &mergeHeap{}
	heap.Init(h)
	for i, t := range srcs {
		it := t.NewIterator()
		iters[i] = it
		if it.Next() {
			heap.Push(h, heapItem{rec: it.Current(), src: i})
		}
		if err := it.Err(); err != nil {
			return err
		}
	}

	for h.Len() > 0 {
		first := heap.Pop(h).(heapItem)
		best := first.rec
		involved := []int{first.src}

		// 收齐所有来源在同一键上的队头。
		for h.Len() > 0 && (*h)[0].rec.Key == first.rec.Key {
			it := heap.Pop(h).(heapItem)
			involved = append(involved, it.src)
			if it.rec.Seq > best.Seq {
				best = it.rec
			}
		}

		// 推进被消费的来源。
		for _, src := range involved {
			it := iters[src]
			if it.Err() != nil {
				return it.Err()
			}
			if it.Next() {
				heap.Push(h, heapItem{rec: it.Current(), src: src})
			}
			if err := it.Err(); err != nil {
				return err
			}
		}

		if err := emit(best); err != nil {
			return err
		}
	}
	return nil
}
