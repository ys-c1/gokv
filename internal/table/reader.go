package table

import (
	"os"
	"sort"

	"gokv/internal/iocount"
)

// Reader 打开一个块式 SST，元数据（稀疏索引、布隆）常驻内存，
// 数据块通过 pread 定点读取并可进入字节有界缓存。
// Reader 自身不可变，*os.File 的 ReadAt 可并发调用。
type Reader struct {
	path    string
	f       *os.File
	fid     uint64
	index   []IndexEntry
	bloom   *Bloom
	n       uint64
	counter *iocount.Counters
	cache   *Cache
}

// Open 读取并校验尾部、索引与布隆。fid 用于块缓存键。
func Open(path string, fid uint64, counter *iocount.Counters, cache *Cache) (*Reader, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	r := &Reader{path: path, f: f, fid: fid, counter: counter, cache: cache}

	st, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return nil, err
	}
	size := st.Size()
	if size < footerSize {
		_ = f.Close()
		return nil, errCorrupt("文件小于尾部")
	}
	footer := make([]byte, footerSize)
	if err := r.readAt(footer, size-footerSize); err != nil {
		_ = f.Close()
		return nil, err
	}
	indexOff, indexLen, bloomOff, bloomLen, n, err := decodeFooter(footer)
	if err != nil {
		_ = f.Close()
		return nil, err
	}
	if uint64(indexOff)+uint64(indexLen) > uint64(size-footerSize) ||
		uint64(bloomOff)+uint64(bloomLen) > uint64(size-footerSize) {
		_ = f.Close()
		return nil, errCorrupt("元数据段越界")
	}

	indexRaw := make([]byte, indexLen)
	if err := r.readAt(indexRaw, int64(indexOff)); err != nil {
		_ = f.Close()
		return nil, err
	}
	r.index, err = decodeIndex(indexRaw)
	if err != nil {
		_ = f.Close()
		return nil, err
	}
	if len(r.index) == 0 && n > 0 {
		_ = f.Close()
		return nil, errCorrupt("索引为空但条数非零")
	}

	bloomRaw := make([]byte, bloomLen)
	if err := r.readAt(bloomRaw, int64(bloomOff)); err != nil {
		_ = f.Close()
		return nil, err
	}
	r.bloom, err = DecodeBloom(bloomRaw)
	if err != nil {
		_ = f.Close()
		return nil, err
	}
	r.n = n
	return r, nil
}

// readAt 是唯一的文件读入口，统一计数。
func (r *Reader) readAt(buf []byte, off int64) error {
	n, err := r.f.ReadAt(buf, off)
	if r.counter != nil {
		r.counter.AddRead(int64(n))
	}
	if err != nil {
		return err
	}
	if n != len(buf) {
		return errCorrupt("短读")
	}
	return nil
}

// Close 关闭底层文件。
func (r *Reader) Close() error { return r.f.Close() }

// Path 返回文件路径。
func (r *Reader) Path() string { return r.path }

// FID 返回文件号。
func (r *Reader) FID() uint64 { return r.fid }

// Len 返回记录数。
func (r *Reader) Len() uint64 { return r.n }

// Index 返回稀疏索引副本（元信息）。
func (r *Reader) Index() []IndexEntry { return append([]IndexEntry(nil), r.index...) }

// BloomMayContain 直接查询布隆（供引擎在选文件前使用）。
func (r *Reader) BloomMayContain(key string) bool { return r.bloom.MayContain(key) }

// blockFor 根据键定位应包含它的数据块索引；键小于首块首键时返回 -1。
func (r *Reader) blockFor(key string) int {
	i := sort.Search(len(r.index), func(i int) bool {
		return r.index[i].FirstKey > key
	}) - 1
	return i
}

// readBlock 取一个块：优先缓存，否则 pread 并写入缓存。
func (r *Reader) readBlock(i int) ([]byte, error) {
	ie := r.index[i]
	key := CacheKey{FID: r.fid, Off: ie.Offset}
	if raw, ok := r.cache.Get(key); ok {
		return raw, nil
	}
	raw := make([]byte, ie.Length)
	if err := r.readAt(raw, int64(ie.Offset)); err != nil {
		return nil, err
	}
	if err := verifyBlock(raw); err != nil {
		return nil, err
	}
	r.cache.Put(key, raw)
	return raw, nil
}

// Get 点查。找到返回 Entry（可能 Deleted=true 的墓碑）；
// 确认不存在返回 model.ErrNotFound；损坏返回 model.ErrCorrupt。
func (r *Reader) Get(key string) (Entry, error) {
	if !r.bloom.MayContain(key) {
		if r.counter != nil {
			r.counter.BloomSkips.Add(1)
		}
		return Entry{}, ErrNotFound
	}
	bi := r.blockFor(key)
	if bi < 0 {
		return Entry{}, ErrNotFound
	}
	block, err := r.readBlock(bi)
	if err != nil {
		return Entry{}, err
	}
	e, found, err := findInBlock(block, key)
	if err != nil {
		return Entry{}, err
	}
	if !found {
		return Entry{}, ErrNotFound
	}
	return e, nil
}

// --- 流式迭代器（压缩归并用，不经过块缓存） ---

// BlockIterator 按块顺序、块内顺序遍历整个 SST。
type BlockIterator struct {
	r      *Reader
	block  []byte
	off    int
	bi     int
	cur    Entry
	hasCur bool
	err    error
}

// NewIterator 创建从头开始的迭代器。
func (r *Reader) NewIterator() *BlockIterator {
	return &BlockIterator{r: r, bi: -1}
}

func (it *BlockIterator) loadNextBlock() bool {
	it.bi++
	it.off = 0
	it.block = nil
	if it.bi >= len(it.r.index) {
		return false
	}
	ie := it.r.index[it.bi]
	raw := make([]byte, ie.Length)
	if err := it.r.readAt(raw, int64(ie.Offset)); err != nil {
		it.err = err
		return false
	}
	if it.err = verifyBlock(raw); it.err != nil {
		return false
	}
	it.block = raw[:len(raw)-4]
	return true
}

// Next 前进到下一条；返回 false 表示结束或出错（用 Err 查看）。
func (it *BlockIterator) Next() bool {
	for {
		if it.block != nil && it.off < len(it.block) {
			e, next, err := decodeEntryAt(it.block, it.off)
			if err != nil {
				it.err = err
				return false
			}
			it.off = next
			it.cur = e
			it.hasCur = true
			return true
		}
		if !it.loadNextBlock() {
			return false
		}
	}
}

// Entry 返回当前条目（Next 成功后有效）。
func (it *BlockIterator) Entry() Entry { return it.cur }

// Err 返回迭代中遇到的错误。
func (it *BlockIterator) Err() error { return it.err }
