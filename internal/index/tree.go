package index

import (
	"sort"

	"gokv/internal/model"
)

// Separator 是内部块中的一个分隔项：Key 是子块键区间的首键，Child 是子块号。
type Separator struct {
	Key   string
	Child uint64
}

// BuildOptions 控制块树构建。
type BuildOptions struct {
	// BlockSize 是单个块页的打包上限（字节），默认 DefaultBlockSize。
	BlockSize int
	// CacheBytes 是叶块 LRU 的字节预算，默认 DefaultCacheBytes；<0 禁用缓存。
	CacheBytes int64
	// Meter 接收本次构建出的树的定位计数；nil 则内部新建。
	Meter *Meter
	// Store 承载块页；nil 时使用进程内 MemStore。
	Store BlockStore
}

func (o BuildOptions) withDefaults() BuildOptions {
	if o.BlockSize <= 0 {
		o.BlockSize = DefaultBlockSize
	}
	if o.CacheBytes == 0 {
		o.CacheBytes = DefaultCacheBytes
	}
	if o.Meter == nil {
		o.Meter = NewMeter()
	}
	if o.Store == nil {
		o.Store = NewMemStore()
	}
	return o
}

// nodeDesc 是构建过程中一个已落盘块的描述。
type nodeDesc struct {
	firstKey string
	id       uint64
}

// residentNode 是常驻内存的上层内部块（叶层不常驻，按需读块+缓存）。
type residentNode struct {
	id   uint64
	seps []Separator
	// inner[i] 非空表示第 i 个子块仍是内部块（已递归常驻）；
	// 否则 seps[i].Child 指向叶块，遍历到叶层时再读。
	inner []*residentNode
}

// BlockTree 是按条目数均衡打包的多级块稀疏索引。
//
// 它对键分布不敏感：每个块按“装满条目数”切分而不是按键区间切分，
// 因此极不均匀（热点/聚簇）的键不会让树变深或让某个块膨胀。
// 树构建完成后不可变，可被任意多个 goroutine 并发 Find；
// 仅叶块缓存与计数器带锁/原子。
type BlockTree struct {
	store     BlockStore
	cache     *BlockCache
	meter     *Meter
	blockSize int

	rootID uint64
	root   *residentNode // nil 表示根块本身就是叶块（条目很少）
	height int

	pinnedBytes int64
}

// BuildTree 把严格递增的索引项打包成均衡多级块树。
// 90000 条、常见短键、8KiB 块下树高为 3（根内部块→中间内部块→叶块），
// 单次定位沿路径最多经过 3 个块。
func BuildTree(entries []Entry, opts BuildOptions) (*BlockTree, error) {
	o := opts.withDefaults()
	if len(entries) == 0 {
		return nil, model.ErrBadOption
	}
	prev := ""
	for i, e := range entries {
		if e.Key == "" {
			return nil, model.ErrBadOption
		}
		if i > 0 && e.Key <= prev {
			return nil, model.ErrBadOption
		}
		prev = e.Key
	}

	t := &BlockTree{
		store:     o.Store,
		cache:     NewBlockCache(o.CacheBytes),
		meter:     o.Meter,
		blockSize: o.BlockSize,
		height:    1,
	}

	// 第 0 层：叶块，每条索引项一个记录。
	level, err := t.packLeafLevel(entries)
	if err != nil {
		return nil, err
	}

	// 向上打包内部层，直到只剩一个根块。
	for len(level) > 1 {
		level, err = t.packInternalLevel(level)
		if err != nil {
			return nil, err
		}
		t.height++
	}
	t.rootID = level[0].id

	// 把叶层之上的所有内部块解码为常驻节点（总量只有寥寥数个块）。
	rootPage, err := t.store.ReadBlock(t.rootID)
	if err != nil {
		return nil, err
	}
	rp, err := decodePage(rootPage)
	if err != nil {
		return nil, err
	}
	if rp.kind == pageKindInternal {
		t.root, err = t.pinNode(t.rootID)
		if err != nil {
			return nil, err
		}
	}
	return t, nil
}

// recordEncodedSize 是一条记录在页内占用的字节（含偏移表项 4B）。
func recordEncodedSize(keyLen int) int { return 2 + keyLen + 8 + 4 }

// pageFixedOverhead 是页头 + CRC 的固定开销。
const pageFixedOverhead = pageHeaderSize + pageCRCBytes

// packLeafLevel 贪心把条目装入叶块并落盘。
func (t *BlockTree) packLeafLevel(entries []Entry) ([]nodeDesc, error) {
	var level []nodeDesc
	start := 0
	payload := 0 // 已装记录+偏移表字节
	flush := func(end int) error {
		page, err := encodePage(pageKindLeaf, end-start, func(i int, buf []byte) ([]byte, error) {
			e := entries[start+i]
			return appendKeyRecord(buf, e.Key, uint64(e.Offset))
		})
		if err != nil {
			return err
		}
		id, err := t.store.PutBlock(page)
		if err != nil {
			return err
		}
		level = append(level, nodeDesc{firstKey: entries[start].Key, id: id})
		return nil
	}
	for i, e := range entries {
		rs := recordEncodedSize(len(e.Key))
		if payload > 0 && pageFixedOverhead+payload+rs > t.blockSize {
			if err := flush(i); err != nil {
				return nil, err
			}
			start = i
			payload = 0
		}
		payload += rs
	}
	if err := flush(len(entries)); err != nil {
		return nil, err
	}
	return level, nil
}

// packInternalLevel 把下一层的块描述打包成内部块并落盘。
func (t *BlockTree) packInternalLevel(children []nodeDesc) ([]nodeDesc, error) {
	var level []nodeDesc
	start := 0
	payload := 0
	flush := func(end int) error {
		page, err := encodePage(pageKindInternal, end-start, func(i int, buf []byte) ([]byte, error) {
			d := children[start+i]
			return appendKeyRecord(buf, d.firstKey, d.id)
		})
		if err != nil {
			return err
		}
		id, err := t.store.PutBlock(page)
		if err != nil {
			return err
		}
		level = append(level, nodeDesc{firstKey: children[start].firstKey, id: id})
		return nil
	}
	for i, d := range children {
		rs := recordEncodedSize(len(d.firstKey))
		if payload > 0 && pageFixedOverhead+payload+rs > t.blockSize {
			if err := flush(i); err != nil {
				return nil, err
			}
			start = i
			payload = 0
		}
		payload += rs
	}
	if err := flush(len(children)); err != nil {
		return nil, err
	}
	return level, nil
}

// pinNode 递归把一个内部块及其内部子块解码为常驻节点；叶块子节点保留块号。
func (t *BlockTree) pinNode(id uint64) (*residentNode, error) {
	data, err := t.store.ReadBlock(id)
	if err != nil {
		return nil, err
	}
	pg, err := decodePage(data)
	if err != nil {
		return nil, err
	}
	n := &residentNode{id: id, seps: make([]Separator, pg.count), inner: make([]*residentNode, pg.count)}
	t.pinnedBytes += int64(pageHeaderSize)
	for i := 0; i < pg.count; i++ {
		key := string(pg.recordKey(i))
		child := pg.recordPayload(i)
		n.seps[i] = Separator{Key: key, Child: child}
		t.pinnedBytes += int64(len(key) + 48) // 键字符串 + 分隔项近似开销

		childData, err := t.store.ReadBlock(child)
		if err != nil {
			return nil, err
		}
		cp, err := decodePage(childData)
		if err != nil {
			return nil, err
		}
		if cp.kind == pageKindInternal {
			kn, err := t.pinNode(child)
			if err != nil {
				return nil, err
			}
			n.inner[i] = kn
		}
	}
	return n, nil
}

// Height 返回树层数（= 冷路径最多经过的块数）。
func (t *BlockTree) Height() int { return t.height }

// RootID 返回根块号。
func (t *BlockTree) RootID() uint64 { return t.rootID }

// Meter 返回本树的计数器。
func (t *BlockTree) Meter() *Meter { return t.meter }

// Stats 返回定位计数快照。
func (t *BlockTree) Stats() Snapshot { return t.meter.Snapshot() }

// CacheStats 返回叶块缓存 (块数, 字节)。
func (t *BlockTree) CacheStats() (int, int64) { return t.cache.Len(), t.cache.Bytes() }

// ResidentBytes 估算本树在进程内常驻的字节：
// 常驻上层节点 + 叶块缓存 + 内存块存储（文件存储的块在磁盘上，不计入）。
func (t *BlockTree) ResidentBytes() int64 {
	var b int64 = t.pinnedBytes + t.cache.Bytes()
	if rs, ok := t.store.(ResidentStore); ok {
		b += rs.ResidentBytes()
	}
	return b
}

// Close 关闭底层块存储。
func (t *BlockTree) Close() error { return t.store.Close() }

// Find 返回不大于 key 的最后一个索引项（块内继续查找用）；
// key 小于首键时 ok=false。
func (t *BlockTree) Find(key string) (Entry, bool) {
	e, ok, _, _ := t.FindDetailed(key)
	return e, ok
}

// FindDetailed 执行一次定位并返回块访问明细与可能的块损坏错误。
func (t *BlockTree) FindDetailed(key string) (Entry, bool, LookupInfo, error) {
	info := LookupInfo{Height: t.height}
	var leafID uint64

	if t.root != nil {
		node := t.root
		for {
			info.Blocks++ // 经过一个常驻内部块
			idx := sort.Search(len(node.seps), func(i int) bool {
				return compareBytesString([]byte(node.seps[i].Key), key) > 0
			}) - 1
			if idx < 0 {
				idx = 0
			}
			if node.inner[idx] != nil {
				node = node.inner[idx]
				continue
			}
			leafID = node.seps[idx].Child
			break
		}
	} else {
		leafID = t.rootID
	}

	// 叶层：先查缓存，未命中再读块存储并校验 CRC（真实块读计数点）。
	info.Blocks++
	data, hit := t.cache.Get(leafID)
	if hit {
		info.CacheHits++
	} else {
		info.CacheMisses++
		var err error
		data, err = t.store.ReadBlock(leafID)
		if err != nil {
			t.meter.record(info, false)
			return Entry{}, false, info, err
		}
		if err := checkPage(data); err != nil {
			t.meter.record(info, false)
			return Entry{}, false, info, err
		}
		info.StoreReads++
		t.cache.Put(leafID, data)
	}

	// 热路径用零分配页视图直接二分（CRC 已在块取回时校验）。
	pv := newPageView(data)
	_, count, _, tableStart, err := pv.parseHeader()
	if err != nil {
		t.meter.record(info, false)
		return Entry{}, false, info, err
	}
	idx := pv.search(tableStart, count, key)
	if idx == 0 {
		t.meter.record(info, false)
		return Entry{}, false, info, nil
	}
	e := Entry{
		Key:    string(pv.recordKeyAt(tableStart, idx-1)),
		Offset: int64(pv.recordPayloadAt(tableStart, idx-1)),
	}
	t.meter.record(info, true)
	return e, true, info, nil
}
