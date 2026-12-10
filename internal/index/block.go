package index

import (
	"container/list"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"os"
	"sync"

	"gokv/internal/model"
)

// 块页格式（小端）：
//
//	头部 16B：magic "IDX1" | version u8 | kind u8 | flags u16 | count u32 | totalLen u32
//	记录区：  叶块   = 每条 [keylen u16][key][offset u64]
//	         内部块 = 每条 [keylen u16][separator key][childBlockID u64]
//	偏移表：  count * u32，每条记录相对页首的字节偏移（支持二分随机取键）
//	校验：    crc32 u32，覆盖此前全部字节
//
// 单页总长度不超过构造时给定的 BlockSize（默认 8KiB）。
const (
	pageMagic      = "IDX1"
	pageVersion    = 1
	pageHeaderSize = 16
	pageCRCBytes   = 4

	pageKindLeaf     = 1
	pageKindInternal = 2

	// DefaultBlockSize 是索引块的默认打包上限（8KiB，接近常见 B+ 树页大小）。
	DefaultBlockSize = 8 << 10
	// DefaultCacheBytes 是叶块缓存的默认字节预算（1MiB，约 128 个满页）。
	DefaultCacheBytes int64 = 1 << 20
)

// ErrBlockNotFound 表示块存储中没有该块。
var ErrBlockNotFound = errors.New("索引块不存在")

// BlockStore 是块的寻址存储：PutBlock 追加一个不可变页并返回块号，
// ReadBlock 按块号取回页字节。实现必须支持并发 ReadBlock。
type BlockStore interface {
	PutBlock(page []byte) (uint64, error)
	ReadBlock(id uint64) ([]byte, error)
	Close() error
}

// ResidentStore 由驻留内存的块存储实现，用于精确统计索引常驻字节。
type ResidentStore interface {
	BlockStore
	ResidentBytes() int64
}

// page 是解码后的块页，offsets 指向 raw 内各记录起点。
type page struct {
	raw     []byte
	kind    uint8
	count   int
	offsets []uint32
}

func encodePage(kind uint8, count int, encodeRecord func(i int, buf []byte) ([]byte, error)) ([]byte, error) {
	if count < 0 || count > 0xffffffff {
		return nil, model.ErrBadOption
	}
	buf := make([]byte, pageHeaderSize, pageHeaderSize+count*4)
	copy(buf[0:4], pageMagic)
	buf[4] = pageVersion
	buf[5] = kind
	binary.LittleEndian.PutUint16(buf[6:8], 0) // flags
	binary.LittleEndian.PutUint32(buf[8:12], uint32(count))
	// totalLen 在最后回填。

	offsets := make([]uint32, count)
	for i := 0; i < count; i++ {
		offsets[i] = uint32(len(buf))
		var err error
		buf, err = encodeRecord(i, buf)
		if err != nil {
			return nil, err
		}
	}
	tableStart := len(buf)
	for _, off := range offsets {
		var tmp [4]byte
		binary.LittleEndian.PutUint32(tmp[:], off)
		buf = append(buf, tmp[:]...)
	}
	totalLen := len(buf) + pageCRCBytes
	binary.LittleEndian.PutUint32(buf[12:16], uint32(totalLen))
	var crc [4]byte
	binary.LittleEndian.PutUint32(crc[:], crc32.ChecksumIEEE(buf))
	buf = append(buf, crc[:]...)
	_ = tableStart
	return buf, nil
}

// appendKeyRecord 追加 [keylen u16][key] 与一个 u64 载荷（offset 或 childID）。
func appendKeyRecord(buf []byte, key string, payload uint64) ([]byte, error) {
	if len(key) > 0xffff {
		return nil, model.ErrBadOption
	}
	var l [2]byte
	binary.LittleEndian.PutUint16(l[:], uint16(len(key)))
	buf = append(buf, l[:]...)
	buf = append(buf, key...)
	var p [8]byte
	binary.LittleEndian.PutUint64(p[:], payload)
	buf = append(buf, p[:]...)
	return buf, nil
}

func decodePage(data []byte) (*page, error) {
	if len(data) < pageHeaderSize+pageCRCBytes {
		return nil, model.ErrCorrupt
	}
	if string(data[0:4]) != pageMagic || data[4] != pageVersion {
		return nil, model.ErrCorrupt
	}
	kind := data[5]
	if kind != pageKindLeaf && kind != pageKindInternal {
		return nil, model.ErrCorrupt
	}
	count := int(binary.LittleEndian.Uint32(data[8:12]))
	totalLen := int(binary.LittleEndian.Uint32(data[12:16]))
	if totalLen < pageHeaderSize+pageCRCBytes || totalLen > len(data) {
		return nil, model.ErrCorrupt
	}
	p := data[:totalLen]
	wantCRC := binary.LittleEndian.Uint32(p[totalLen-pageCRCBytes:])
	gotCRC := crc32.ChecksumIEEE(p[:totalLen-pageCRCBytes])
	if wantCRC != gotCRC {
		return nil, model.ErrCorrupt
	}
	tableLen := count * 4
	tableStart := totalLen - pageCRCBytes - tableLen
	if tableStart < pageHeaderSize {
		return nil, model.ErrCorrupt
	}
	pg := &page{raw: p, kind: kind, count: count, offsets: make([]uint32, count)}
	for i := 0; i < count; i++ {
		off := binary.LittleEndian.Uint32(p[tableStart+i*4:])
		if int(off) < pageHeaderSize || int(off) >= tableStart {
			return nil, model.ErrCorrupt
		}
		pg.offsets[i] = off
	}
	return pg, nil
}

// recordKey 返回第 i 条记录的键字节（指向页内，不拷贝）。
func (p *page) recordKey(i int) []byte {
	off := int(p.offsets[i])
	kl := int(binary.LittleEndian.Uint16(p.raw[off : off+2]))
	return p.raw[off+2 : off+2+kl]
}

// recordPayload 返回第 i 条记录末尾的 u64（叶块为 offset，内部块为子块号）。
func (p *page) recordPayload(i int) uint64 {
	off := int(p.offsets[i])
	kl := int(binary.LittleEndian.Uint16(p.raw[off : off+2]))
	payOff := off + 2 + kl
	return binary.LittleEndian.Uint64(p.raw[payOff : payOff+8])
}

// compareKey 比较页内第 i 个键与 target，返回 -1/0/1，且不分配字符串。
func (p *page) compareKey(i int, target string) int {
	return compareBytesString(p.recordKey(i), target)
}

func compareBytesString(key []byte, target string) int {
	n, m := len(key), len(target)
	lim := n
	if m < lim {
		lim = m
	}
	for j := 0; j < lim; j++ {
		if key[j] != target[j] {
			if key[j] < target[j] {
				return -1
			}
			return 1
		}
	}
	switch {
	case n < m:
		return -1
	case n > m:
		return 1
	default:
		return 0
	}
}

// searchPage 返回页内第一个键 > key 的记录下标（与 sort.Search 同口径）。
func (p *page) searchPage(key string) int {
	lo, hi := 0, p.count
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if p.compareKey(mid, key) > 0 {
			hi = mid
		} else {
			lo = mid + 1
		}
	}
	return lo
}

// pageView 是块页字节的零分配只读视图：热路径（缓存命中）直接在原始页上
// 解析头部与偏移表做二分，不为每次定位分配 page/offsets。CRC 只在块从
// BlockStore 取回时由 checkPage 校验一次。
type pageView struct {
	raw []byte
}

func newPageView(data []byte) pageView { return pageView{raw: data} }

// parseHeader 只做结构性解析（不含 CRC），返回 kind/count/totalLen/偏移表起点。
func (v pageView) parseHeader() (kind uint8, count, totalLen, tableStart int, err error) {
	data := v.raw
	if len(data) < pageHeaderSize+pageCRCBytes {
		return 0, 0, 0, 0, model.ErrCorrupt
	}
	if string(data[0:4]) != pageMagic || data[4] != pageVersion {
		return 0, 0, 0, 0, model.ErrCorrupt
	}
	kind = data[5]
	if kind != pageKindLeaf && kind != pageKindInternal {
		return 0, 0, 0, 0, model.ErrCorrupt
	}
	count = int(binary.LittleEndian.Uint32(data[8:12]))
	totalLen = int(binary.LittleEndian.Uint32(data[12:16]))
	if totalLen < pageHeaderSize+pageCRCBytes || totalLen > len(data) {
		return 0, 0, 0, 0, model.ErrCorrupt
	}
	tableStart = totalLen - pageCRCBytes - count*4
	if tableStart < pageHeaderSize {
		return 0, 0, 0, 0, model.ErrCorrupt
	}
	return kind, count, totalLen, tableStart, nil
}

// checkPage 校验块页结构、CRC 与每条偏移合法性（块读未命中时调用）。
func checkPage(data []byte) error {
	v := newPageView(data)
	_, count, totalLen, tableStart, err := v.parseHeader()
	if err != nil {
		return err
	}
	p := data[:totalLen]
	wantCRC := binary.LittleEndian.Uint32(p[totalLen-pageCRCBytes:])
	if crc32.ChecksumIEEE(p[:totalLen-pageCRCBytes]) != wantCRC {
		return model.ErrCorrupt
	}
	for i := 0; i < count; i++ {
		off := int(binary.LittleEndian.Uint32(p[tableStart+i*4:]))
		if off < pageHeaderSize || off >= tableStart {
			return model.ErrCorrupt
		}
	}
	return nil
}

func (v pageView) recordOffset(tableStart, i int) int {
	return int(binary.LittleEndian.Uint32(v.raw[tableStart+i*4:]))
}

func (v pageView) recordKeyAt(tableStart, i int) []byte {
	off := v.recordOffset(tableStart, i)
	kl := int(binary.LittleEndian.Uint16(v.raw[off : off+2]))
	return v.raw[off+2 : off+2+kl]
}

func (v pageView) recordPayloadAt(tableStart, i int) uint64 {
	off := v.recordOffset(tableStart, i)
	kl := int(binary.LittleEndian.Uint16(v.raw[off : off+2]))
	return binary.LittleEndian.Uint64(v.raw[off+2+kl : off+2+kl+8])
}

// search 返回页内第一个键 > key 的记录下标。
func (v pageView) search(tableStart, count int, key string) int {
	lo, hi := 0, count
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if compareBytesString(v.recordKeyAt(tableStart, mid), key) > 0 {
			hi = mid
		} else {
			lo = mid + 1
		}
	}
	return lo
}

// MemStore 是进程内块存储，用于测试与零依赖场景；块页不可变。
type MemStore struct {
	mu     sync.RWMutex
	blocks map[uint64][]byte
	next   uint64
	bytes  int64
}

// NewMemStore 建空的内存块存储，块号从 0 开始。
func NewMemStore() *MemStore {
	return &MemStore{blocks: make(map[uint64][]byte)}
}

// PutBlock 保存一个页并返回块号。
func (s *MemStore) PutBlock(page []byte) (uint64, error) {
	if page == nil || len(page) == 0 {
		return 0, model.ErrBadOption
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	id := s.next
	s.next++
	s.blocks[id] = page
	s.bytes += int64(len(page))
	return id, nil
}

// ReadBlock 取页。
func (s *MemStore) ReadBlock(id uint64) ([]byte, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	pg, ok := s.blocks[id]
	if !ok {
		return nil, ErrBlockNotFound
	}
	return pg, nil
}

// Close 释放块表。
func (s *MemStore) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.blocks = nil
	return nil
}

// ResidentBytes 返回当前保存的页字节总数（不含 map 开销）。
func (s *MemStore) ResidentBytes() int64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.bytes
}

// FileStore 是单文件定长槽位块存储：块号 id 对应文件偏移 id*slotSize，
// 每次 ReadBlock 是一次真实 ReadAt，块页带 CRC，损坏可被发现。
type FileStore struct {
	mu       sync.Mutex // 串行化块号分配与 WriteAt
	f        *os.File
	path     string
	slotSize int
	next     uint64
}

// NewFileStore 打开（不存在则创建）块文件；slotSize 必须 ≥ 最大页长（即 BlockSize）。
func NewFileStore(path string, slotSize int) (*FileStore, error) {
	if slotSize < pageHeaderSize+pageCRCBytes {
		return nil, model.ErrBadOption
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return nil, err
	}
	return &FileStore{f: f, path: path, slotSize: slotSize}, nil
}

// PutBlock 把页写入下一个槽位。
func (s *FileStore) PutBlock(page []byte) (uint64, error) {
	if len(page) > s.slotSize {
		return 0, model.ErrBadOption
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	id := s.next
	s.next++
	off := int64(id) * int64(s.slotSize)
	if _, err := s.f.WriteAt(page, off); err != nil {
		return 0, err
	}
	return id, nil
}

// ReadBlock 从槽位读回页并按页头 totalLen 截出精确页字节。
func (s *FileStore) ReadBlock(id uint64) ([]byte, error) {
	buf := make([]byte, s.slotSize)
	off := int64(id) * int64(s.slotSize)
	n, err := s.f.ReadAt(buf, off)
	if err != nil && n == 0 {
		return nil, err
	}
	if n < pageHeaderSize {
		return nil, model.ErrCorrupt
	}
	totalLen := int(binary.LittleEndian.Uint32(buf[12:16]))
	if totalLen < pageHeaderSize+pageCRCBytes || totalLen > n || totalLen > s.slotSize {
		return nil, model.ErrCorrupt
	}
	out := make([]byte, totalLen)
	copy(out, buf[:totalLen])
	return out, nil
}

// Sync 落盘。
func (s *FileStore) Sync() error { return s.f.Sync() }

// Close 关闭文件。
func (s *FileStore) Close() error { return s.f.Close() }

// Path 返回块文件路径。
func (s *FileStore) Path() string { return s.path }

// BlockCache 是按字节预算淘汰的叶块 LRU。
type BlockCache struct {
	mu     sync.Mutex
	budget int64
	used   int64
	ll     *list.List
	items  map[uint64]*list.Element
}

type cacheItem struct {
	id   uint64
	data []byte
	size int64
}

// NewBlockCache 建缓存；budgetBytes <= 0 表示禁用（调用方需自行判空）。
func NewBlockCache(budgetBytes int64) *BlockCache {
	if budgetBytes <= 0 {
		return nil
	}
	return &BlockCache{budget: budgetBytes, ll: list.New(), items: make(map[uint64]*list.Element)}
}

// Get 取缓存页，命中则移到队首。
func (c *BlockCache) Get(id uint64) ([]byte, bool) {
	if c == nil {
		return nil, false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if e, ok := c.items[id]; ok {
		c.ll.MoveToFront(e)
		return e.Value.(*cacheItem).data, true
	}
	return nil, false
}

// Put 放入页并在超预算时淘汰队尾。
func (c *BlockCache) Put(id uint64, data []byte) {
	if c == nil || data == nil {
		return
	}
	size := int64(len(data))
	c.mu.Lock()
	defer c.mu.Unlock()
	if e, ok := c.items[id]; ok {
		it := e.Value.(*cacheItem)
		c.used -= it.size
		it.data = data
		it.size = size
		c.used += size
		c.ll.MoveToFront(e)
	} else {
		e := c.ll.PushFront(&cacheItem{id: id, data: data, size: size})
		c.items[id] = e
		c.used += size
	}
	for c.used > c.budget && c.ll.Back() != nil {
		last := c.ll.Back()
		it := last.Value.(*cacheItem)
		c.ll.Remove(last)
		delete(c.items, it.id)
		c.used -= it.size
	}
}

// Len 返回缓存块数。
func (c *BlockCache) Len() int {
	if c == nil {
		return 0
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.ll.Len()
}

// Bytes 返回缓存占用字节。
func (c *BlockCache) Bytes() int64 {
	if c == nil {
		return 0
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.used
}
