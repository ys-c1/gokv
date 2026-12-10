// Package cache 是定容 LRU 块缓存，带命中统计。
package cache

import "container/list"

// Cache 是 LRU。
type Cache struct {
	cap   int
	ll    *list.List
	items map[string]*list.Element
	hit   int
	miss  int
}

type entry struct {
	key string
	val []byte
}

// New 建缓存。
func New(cap int) *Cache {
	if cap <= 0 {
		cap = 1
	}
	return &Cache{cap: cap, ll: list.New(), items: map[string]*list.Element{}}
}

// Get 命中则移到队首。
func (c *Cache) Get(key string) ([]byte, bool) {
	if e, ok := c.items[key]; ok {
		c.ll.MoveToFront(e)
		c.hit++
		return e.Value.(*entry).val, true
	}
	c.miss++
	return nil, false
}

// Put 写入并在超容时淘汰队尾。
func (c *Cache) Put(key string, val []byte) {
	if e, ok := c.items[key]; ok {
		e.Value.(*entry).val = append([]byte(nil), val...)
		c.ll.MoveToFront(e)
		return
	}
	e := c.ll.PushFront(&entry{key: key, val: append([]byte(nil), val...)})
	c.items[key] = e
	for c.ll.Len() > c.cap {
		last := c.ll.Back()
		if last == nil {
			break
		}
		c.ll.Remove(last)
		delete(c.items, last.Value.(*entry).key)
	}
}

// Stats 返回命中与未命中次数。
func (c *Cache) Stats() (int, int) { return c.hit, c.miss }

// Len 返回当前条数。
func (c *Cache) Len() int { return c.ll.Len() }
