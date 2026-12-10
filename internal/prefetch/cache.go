package prefetch

import (
	"container/list"
	"hash/crc32"
)

// entryOverhead 是每条缓存项除块数据外的保守记账开销：
// cacheEntry 结构、container/list.Element、map 桶与分配器头部。
// 内存门禁按 len(data)+entryOverhead 记账，保证有界缓存的账面常驻
// 不超过预算；真实 RSS 还含 Go 运行时，验证器会另报进程 RSS 对照。
const entryOverhead int64 = 128

// cacheEntry 是缓存中的一个块。data 归缓存所有，外部读取必须拿副本。
type cacheEntry struct {
	id       int64
	data     []byte
	crc      uint32
	prefetch bool // 是否由预取路径填入（false = 按需读入）
	used     bool // 预取块是否已被某次按需读消费过（仅 prefetch=true 有意义）
	bytes    int64
}

// blockCache 是按字节预算的 LRU 块缓存。所有方法都由 Engine 的互斥锁
// 串行化调用，本身不加锁。
type blockCache struct {
	budget int64
	ll     *list.List
	items  map[int64]*list.Element

	accounted int64 // Σ entry.bytes，含 entryOverhead

	pfBlocks       int   // 常驻的预取来源块数
	pfBytes        int64 // 常驻预取块的记账字节
	pfUnusedBlocks int   // 其中尚未被消费的预取块数
	pfUnusedBytes  int64
}

func newBlockCache(budget int64) *blockCache {
	if budget <= 0 {
		budget = 200 << 20
	}
	return &blockCache{
		budget: budget,
		ll:     list.New(),
		items:  map[int64]*list.Element{},
	}
}

func entryBytes(data []byte) int64 { return int64(len(data)) + entryOverhead }

// Get 命中则把项移到 LRU 队首并返回条目；未命中返回 nil。
func (c *blockCache) Get(id int64) *cacheEntry {
	if e, ok := c.items[id]; ok {
		c.ll.MoveToFront(e)
		return e.Value.(*cacheEntry)
	}
	return nil
}

// Contains 只判断存在，不改变 LRU 顺序。
func (c *blockCache) Contains(id int64) bool {
	_, ok := c.items[id]
	return ok
}

// MarkUsed 把预取条目标记为已消费（只计一次）。
func (c *blockCache) MarkUsed(ent *cacheEntry) {
	if ent.prefetch && !ent.used {
		ent.used = true
		c.pfUnusedBlocks--
		c.pfUnusedBytes -= ent.bytes
	}
}

// Add 写入一块；超预算时从队尾淘汰，返回被淘汰的条目（调用方负责
// 统计浪费/反馈策略）。若键已存在则替换数据并刷新位置。
func (c *blockCache) Add(id int64, data []byte, prefetch bool) []*cacheEntry {
	data = append([]byte(nil), data...)
	nb := entryBytes(data)

	if e, ok := c.items[id]; ok {
		// 同键替换：先摘除旧项并回滚记账（调用方已用 Contains 规避，
		// 这里保证缓存自身账目仍然自洽）。
		c.removeElement(e)
	}

	ent := &cacheEntry{
		id:       id,
		data:     data,
		crc:      crc32.ChecksumIEEE(data),
		prefetch: prefetch,
		bytes:    nb,
	}
	e := c.ll.PushFront(ent)
	c.items[id] = e
	c.accounted += nb
	if prefetch {
		c.pfBlocks++
		c.pfBytes += nb
		c.pfUnusedBlocks++
		c.pfUnusedBytes += nb
	}

	var evicted []*cacheEntry
	// 单块自身超过预算时至少保留它（无法再淘汰自己）；正常 4KiB 块、
	// 200MiB 预算下不会发生。
	for c.accounted > c.budget && c.ll.Len() > 1 {
		back := c.ll.Back()
		if back == nil {
			break
		}
		evicted = append(evicted, c.removeElement(back))
	}
	return evicted
}

// Delete 移除指定块，返回被移除的条目（不存在返回 nil）。
func (c *blockCache) Delete(id int64) *cacheEntry {
	if e, ok := c.items[id]; ok {
		return c.removeElement(e)
	}
	return nil
}

// Invalidate 批量失效，返回实际移除的条目。
func (c *blockCache) Invalidate(ids []int64) []*cacheEntry {
	var removed []*cacheEntry
	for _, id := range ids {
		if ent := c.Delete(id); ent != nil {
			removed = append(removed, ent)
		}
	}
	return removed
}

func (c *blockCache) removeElement(e *list.Element) *cacheEntry {
	ent := e.Value.(*cacheEntry)
	c.ll.Remove(e)
	delete(c.items, ent.id)
	c.accounted -= ent.bytes
	if ent.prefetch {
		c.pfBlocks--
		c.pfBytes -= ent.bytes
		if !ent.used {
			c.pfUnusedBlocks--
			c.pfUnusedBytes -= ent.bytes
		}
	}
	return ent
}

// Verify 校验条目数据的 CRC，返回是否一致。
func (c *blockCache) Verify(ent *cacheEntry) bool {
	return crc32.ChecksumIEEE(ent.data) == ent.crc
}

func (c *blockCache) Len() int            { return c.ll.Len() }
func (c *blockCache) Bytes() int64        { return c.accounted }
func (c *blockCache) PrefetchBlocks() int { return c.pfBlocks }
func (c *blockCache) PrefetchBytes() int64 {
	return c.pfBytes
}
func (c *blockCache) UnusedPrefetchBlocks() int { return c.pfUnusedBlocks }
func (c *blockCache) UnusedPrefetchBytes() int64 {
	return c.pfUnusedBytes
}
