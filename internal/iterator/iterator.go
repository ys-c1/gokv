// Package iterator 合并多个有序来源，并支持快照钉住。
//
// 设计要点：
//   - View 是一次不可变快照：建立时对每个来源做防御性拷贝（key 与 value
//     都脱离调用方的底层数组），之后并发写入只改调用方自己的内存，视图内
//     数据永不变化，因此同一视图上任意两次扫描结果逐字节一致。
//   - 归并不再全量物化：Iterator 用容器堆做惰性 k 路归并，时间 O(n log k)，
//     额外内存只有每个来源一个游标语柄，避免 O(n) 中间切片与 O(n²) 排序。
//   - 视图可被多个迭代器钉住（Pin/Release），长期运行时由 Manager 统一
//     回收，引用归零才释放底层数据。
package iterator

import (
	"container/heap"
	"sort"
	"sync"

	"gokv/internal/model"
)

// Item 是一条键值。
type Item struct {
	Key     string
	Value   []byte
	Deleted bool
}

// Source 是一路有序来源。Items 最好按 Key 升序；NewView 内部会做一次
// 排序兜底，调用方无需保证有序。视图建立时会复制全部数据，调用方
// 之后继续修改原切片不影响已建立的视图。
type Source struct {
	Name  string
	Items []Item
}

// Manager 管理钉住的视图，引用计数归零的视图才允许被回收。
// 多个 goroutine 可并发使用。
type Manager struct {
	mu    sync.Mutex
	next  int
	views map[int]*View
}

// NewManager 建管理器。
func NewManager() *Manager { return &Manager{views: map[int]*View{}} }

// Count 返回仍被管理器跟踪（未释放）的视图数。
func (m *Manager) Count() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.views)
}

// View 是一次不可变读视图。View 建立后其内容与任何外部内存解耦，
// 同一 View 上的任意多次 Range/Iterator 扫描结果完全一致。
type View struct {
	mu sync.RWMutex

	id      int
	mgr     *Manager
	sources [][]Item // 每路按 Key 升序、同 key 仅保留最后一条
	refs    int
	closed  bool
}

// NewView 对 sources 做快照。每个 key/value 都会被复制，调用方之后
// 原地改写传入的 []byte 不会影响视图。mgr 为 nil 时视图不纳入
// 引用计数管理，Close 仍可释放内存。
func NewView(mgr *Manager, sources []Source) *View {
	v := &View{
		mgr:     mgr,
		sources: make([][]Item, len(sources)),
		refs:    1,
	}
	for i, s := range sources {
		frozen := make([]Item, len(s.Items))
		for j, it := range s.Items {
			frozen[j] = Item{
				Key:     it.Key,
				Value:   append([]byte(nil), it.Value...), // 防御性拷贝，杜绝半个键值
				Deleted: it.Deleted,
			}
		}
		// 兜底排序 + 同 key 去重（后出现的来源条目覆盖前者）。
		sort.Slice(frozen, func(a, b int) bool { return frozen[a].Key < frozen[b].Key })
		if len(frozen) > 1 {
			dedup := frozen[:0]
			for j := 0; j < len(frozen); j++ {
				if len(dedup) > 0 && dedup[len(dedup)-1].Key == frozen[j].Key {
					dedup[len(dedup)-1] = frozen[j]
					continue
				}
				dedup = append(dedup, frozen[j])
			}
			frozen = dedup
		}
		v.sources[i] = frozen
	}
	if mgr != nil {
		mgr.mu.Lock()
		mgr.next++
		v.id = mgr.next
		mgr.views[v.id] = v
		mgr.mu.Unlock()
	}
	return v
}

// Pin 钉住视图，阻止 Close 释放数据。可重入，配对调用 Release。
// 视图已释放后返回 false，钉住失败。
func (v *View) Pin() bool {
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.closed {
		return false
	}
	v.refs++
	return true
}

// Release 释放一次钉住。最后一个引用释放后视图数据被清空，
// 之后再建迭代器会返回 model.ErrNotFound。
func (v *View) Release() {
	v.mu.Lock()
	if v.refs > 0 {
		v.refs--
	}
	if v.refs != 0 || v.closed {
		v.mu.Unlock()
		return
	}
	v.closed = true
	v.sources = nil
	if v.mgr == nil {
		v.mu.Unlock()
		return
	}
	mgr, id := v.mgr, v.id
	v.mu.Unlock()
	mgr.mu.Lock()
	delete(mgr.views, id)
	mgr.mu.Unlock()
}

// Close 等价于释放建视图时的初始引用，可重复调用。
func (v *View) Close() {
	v.mu.Lock()
	initial := !v.closed && v.refs >= 1
	v.mu.Unlock()
	if initial {
		v.Release()
	}
}

// Live 报告视图数据是否仍在内存中。
func (v *View) Live() bool {
	v.mu.RLock()
	defer v.mu.RUnlock()
	return !v.closed
}

// cursor 是某一路来源在归并堆中的当前位点。
type cursor struct {
	items []Item
	pos   int
	// rank 越大优先级越高：来源顺序靠后的同 key 条目覆盖靠前的，
	// 与旧实现“后出现的覆盖前者”语义一致。
	rank int
}

func (c *cursor) cur() Item { return c.items[c.pos] }

// mergeHeap 按 (Key 升序, rank 降序) 弹出。
type mergeHeap []*cursor

func (h mergeHeap) Len() int { return len(h) }
func (h mergeHeap) Less(i, j int) bool {
	a, b := h[i].cur(), h[j].cur()
	if a.Key != b.Key {
		return a.Key < b.Key
	}
	return h[i].rank > h[j].rank
}
func (h mergeHeap) Swap(i, j int)       { h[i], h[j] = h[j], h[i] }
func (h *mergeHeap) Push(x interface{}) { *h = append(*h, x.(*cursor)) }
func (h *mergeHeap) Pop() interface{} {
	old := *h
	n := len(old)
	c := old[n-1]
	*h = old[:n-1]
	return c
}

// Iterator 是惰性 k 路归并迭代器，本身不是并发安全的；
// 多个 goroutine 请各自从同一 View 建独立迭代器（View 并发安全）。
type Iterator struct {
	lo   string
	hi   string // hi == "" 表示无上界
	heap mergeHeap
}

// Iterator 在 [lo, hi) 上建归并迭代器。墓碑条目被跳过。
// 视图已释放时返回 model.ErrNotFound，参数倒置返回 model.ErrBadOption。
func (v *View) Iterator(lo, hi string) (*Iterator, error) {
	if hi != "" && lo > hi {
		return nil, model.ErrBadOption
	}
	v.mu.RLock()
	defer v.mu.RUnlock()
	if v.closed {
		return nil, model.ErrNotFound
	}
	it := &Iterator{lo: lo, hi: hi, heap: make(mergeHeap, 0, len(v.sources))}
	for rank, items := range v.sources {
		// 二分定位到区间起点，每路只付 O(log n) 而非 O(n)。
		pos := sort.Search(len(items), func(i int) bool { return items[i].Key >= lo })
		if pos >= len(items) || (hi != "" && items[pos].Key >= hi) {
			continue
		}
		it.heap = append(it.heap, &cursor{items: items, pos: pos, rank: rank})
	}
	heap.Init(&it.heap)
	return it, nil
}

// Next 返回下一条存活键值（墓碑已剔除）及其 value 的拷贝。
// 拷贝保证调用方改写返回的字节不会污染快照，也不会让并发
// 读者看到半个 value。
func (it *Iterator) Next() (Item, bool) {
	for it.heap.Len() > 0 {
		first := it.heap[0].cur()
		if it.hi != "" && first.Key >= it.hi {
			return Item{}, false
		}
		key := first.Key
		// 弹出所有同 key 的游标；堆序保证第一个弹出的 rank 最大，
		// 即来源顺序最靠后的获胜条目，必须在 advance 之前记下。
		var win Item
		popped := false
		for it.heap.Len() > 0 && it.heap[0].cur().Key == key {
			c := heap.Pop(&it.heap).(*cursor)
			if !popped {
				win = c.cur()
				popped = true
			}
			it.advance(c)
		}
		if win.Deleted {
			continue
		}
		return Item{Key: key, Value: append([]byte(nil), win.Value...)}, true
	}
	return Item{}, false
}

// advance 把游标向后推过区间上界则丢弃，否则重新入堆。
func (it *Iterator) advance(c *cursor) {
	c.pos++
	if c.pos >= len(c.items) {
		return
	}
	if it.hi != "" && c.items[c.pos].Key >= it.hi {
		return
	}
	heap.Push(&it.heap, c)
}

// Scan 一次性收集 [lo, hi) 的全部存活条目，等价于迭代器循环。
func (v *View) Scan(lo, hi string) ([]Item, error) {
	it, err := v.Iterator(lo, hi)
	if err != nil {
		return nil, err
	}
	var out []Item
	for {
		it2, ok := it.Next()
		if !ok {
			return out, nil
		}
		out = append(out, it2)
	}
}

// Count 返回区间内存活键数（跳过墓碑），用于预算与断言。
func (v *View) Count(lo, hi string) (int, error) {
	it, err := v.Iterator(lo, hi)
	if err != nil {
		return 0, err
	}
	n := 0
	for {
		if _, ok := it.Next(); !ok {
			return n, nil
		}
		n++
	}
}

// Merged 是兼容旧 API 的归并句柄：内部直接建立不可变视图，
// 行为与旧调用方期望一致（全区间、去重、墓碑剔除、可回放）。
type Merged struct {
	view *View
	out  []Item // 惰性扫描的缓存回放序列
	pos  int
}

// New 建归并结果，按 key 去重排序。语义与旧版本兼容，
// 但数据来自一次性快照，调用方之后修改入参不影响结果。
func New(srcs []Source) *Merged {
	view := NewView(nil, srcs)
	out, err := view.Scan("", "")
	if err != nil {
		// 无 Manager 的视图不会失败；保守处理。
		panic(err)
	}
	return &Merged{view: view, out: out}
}

// Next 取下一条。
func (m *Merged) Next() (Item, bool) {
	if m.pos >= len(m.out) {
		return Item{}, false
	}
	it := m.out[m.pos]
	m.pos++
	return it, true
}

// Len 返回剩余条数。
func (m *Merged) Len() int { return len(m.out) - m.pos }

// Snapshot 记录当前位点用于回放。
func (m *Merged) Snapshot() int { return m.pos }

// Rewind 回到快照位点。
func (m *Merged) Rewind(pos int) error {
	if pos < 0 || pos > len(m.out) {
		return model.ErrBadOption
	}
	m.pos = pos
	return nil
}
