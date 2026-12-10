package table

import (
	"container/list"
	"sync"

	"gokv/internal/iocount"
)

// CacheKey 唯一标识一个 SST 内的一个数据块。FID 是清单分配的文件号。
type CacheKey struct {
	FID uint64
	Off uint64
}

type cacheNode struct {
	key  CacheKey
	raw  []byte
	cost int64
}

// Cache 是按字节预算淘汰的 LRU 块缓存，并发安全。
// 缓存中的字节切片在放入后不再被修改，读取方可以直接解码。
type Cache struct {
	mu      sync.Mutex
	budget  int64
	used    int64
	ll      *list.List // 队首最近使用
	items   map[CacheKey]*list.Element
	counter *iocount.Counters
}

// NewCache 建缓存；budgetBytes <= 0 时返回 nil（表示禁用缓存）。
func NewCache(budgetBytes int64, counter *iocount.Counters) *Cache {
	if budgetBytes <= 0 {
		return nil
	}
	return &Cache{
		budget:  budgetBytes,
		ll:      list.New(),
		items:   make(map[CacheKey]*list.Element),
		counter: counter,
	}
}

// Get 取块；命中时把节点移到队首。调用方不得修改返回的切片。
func (c *Cache) Get(k CacheKey) ([]byte, bool) {
	if c == nil {
		return nil, false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if el, ok := c.items[k]; ok {
		c.ll.MoveToFront(el)
		if c.counter != nil {
			c.counter.CacheHits.Add(1)
		}
		return el.Value.(*cacheNode).raw, true
	}
	if c.counter != nil {
		c.counter.CacheMisses.Add(1)
	}
	return nil, false
}

// Put 放入一块；超预算时按 LRU 淘汰。单块超过预算则不缓存。
func (c *Cache) Put(k CacheKey, raw []byte) {
	if c == nil || len(raw) == 0 {
		return
	}
	cost := int64(len(raw))
	if cost > c.budget {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if el, ok := c.items[k]; ok {
		c.ll.MoveToFront(el)
		n := el.Value.(*cacheNode)
		c.used -= n.cost
		n.raw = raw
		n.cost = cost
		c.used += cost
		return
	}
	el := c.ll.PushFront(&cacheNode{key: k, raw: raw, cost: cost})
	c.items[k] = el
	c.used += cost
	for c.used > c.budget {
		last := c.ll.Back()
		if last == nil {
			break
		}
		n := last.Value.(*cacheNode)
		delete(c.items, n.key)
		c.ll.Remove(last)
		c.used -= n.cost
	}
}

// CacheStats 是缓存观测值。
type CacheStats struct {
	Entries     int   `json:"entries"`
	UsedBytes   int64 `json:"used_bytes"`
	BudgetBytes int64 `json:"budget_bytes"`
}

// Stats 返回当前条目数与占用字节。
func (c *Cache) Stats() CacheStats {
	if c == nil {
		return CacheStats{}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return CacheStats{Entries: c.ll.Len(), UsedBytes: c.used, BudgetBytes: c.budget}
}
