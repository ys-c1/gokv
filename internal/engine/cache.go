package engine

import (
	"container/list"
	"sync"
)

// blockKey 全局块缓存键：文件 ID + 块下标。
type blockKey struct {
	fileID uint64
	block  int
}

type blockEntry struct {
	key  blockKey
	data []byte
}

// BlockCache 是字节预算的 LRU 数据块缓存。预算是常驻内存的硬约束：
// 超过 budget 时按最近最少使用淘汰，单块过大时不缓存（避免预算被一块占满）。
type BlockCache struct {
	mu      sync.Mutex
	budget  int64
	used    int64
	ll      *list.List // 前端最近使用
	items   map[blockKey]*list.Element
	hits    int64
	misses  int64
	evicted int64
}

// NewBlockCache 创建预算为 budget 字节的缓存；budget<=0 表示禁用。
func NewBlockCache(budget int64) *BlockCache {
	return &BlockCache{
		budget: budget,
		ll:     list.New(),
		items:  make(map[blockKey]*list.Element),
	}
}

// Get 命中返回块载荷副本? 这里返回底层切片；调用方只读，安全。
func (c *BlockCache) Get(k blockKey) ([]byte, bool) {
	if c == nil || c.budget <= 0 {
		return nil, false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if el, ok := c.items[k]; ok {
		c.ll.MoveToFront(el)
		c.hits++
		return el.Value.(*blockEntry).data, true
	}
	c.misses++
	return nil, false
}

// Put 写入一块；data 所有权转移给缓存（调用方不得再修改）。
func (c *BlockCache) Put(k blockKey, data []byte) {
	if c == nil || c.budget <= 0 || len(data) == 0 {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if el, ok := c.items[k]; ok {
		c.ll.MoveToFront(el)
		old := el.Value.(*blockEntry)
		c.used -= int64(len(old.data))
		old.data = data
		c.used += int64(len(data))
		return
	}
	// 单块超过预算一半则不缓存，避免挤占。
	if int64(len(data)) > c.budget/2 {
		return
	}
	el := c.ll.PushFront(&blockEntry{key: k, data: data})
	c.items[k] = el
	c.used += int64(len(data))
	c.trimLocked()
}

func (c *BlockCache) trimLocked() {
	for c.used > c.budget && c.ll.Len() > 0 {
		oldest := c.ll.Back()
		if oldest == nil {
			return
		}
		ent := oldest.Value.(*blockEntry)
		c.ll.Remove(oldest)
		delete(c.items, ent.key)
		c.used -= int64(len(ent.data))
		c.evicted++
	}
}

// PurgeFile 淘汰某个文件的全部缓存块（整理删除旧文件后调用）。
func (c *BlockCache) PurgeFile(fileID uint64) {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	for k, el := range c.items {
		if k.fileID != fileID {
			continue
		}
		ent := el.Value.(*blockEntry)
		c.ll.Remove(el)
		delete(c.items, k)
		c.used -= int64(len(ent.data))
	}
}

// Reset 清空缓存（测试用）。
func (c *BlockCache) Reset() {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.ll.Init()
	c.items = make(map[blockKey]*list.Element)
	c.used = 0
}

// Used 返回当前缓存字节数。
func (c *BlockCache) Used() int64 {
	if c == nil {
		return 0
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.used
}

// Stats 返回命中/未命中/淘汰计数与占用字节。
func (c *BlockCache) Stats() (hits, misses, evicted int64, used int64) {
	if c == nil {
		return 0, 0, 0, 0
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.hits, c.misses, c.evicted, c.used
}
