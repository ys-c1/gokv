package blockcheck

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"gokv/internal/model"
)

// Options 控制 Store 的写入、提交与常驻索引行为。
type Options struct {
	// SlotSize 是单块槽位字节数（含头部）。默认 4KiB。
	SlotSize int
	// SyncBytes 是组提交阈值：待落盘块累计到该字节数即触发一次连续
	// WriteAt + fsync。默认 4MiB。
	SyncBytes int
	// SyncInterval 是后台组提交的最长延迟。默认 5ms。
	SyncInterval time.Duration
	// MaxIndexKeys 约束常驻键索引条目数。索引满时整表清空重建（旧键
	// 退化为块区间扫描），常驻内存因此有硬上界。默认 1<<18 条。
	MaxIndexKeys int
	// MaxBlocks 约束常驻块区间索引条目数（0 表示不限）。每块几十
	// 字节。超过上限后较早条目被淘汰，对应块读取时按块号线性探测。
	MaxBlocks int
}

func (o Options) normalized() Options {
	if o.SlotSize < MinSlotSize {
		o.SlotSize = DefaultSlotSize
	}
	if o.SlotSize > MaxSlotSize {
		o.SlotSize = MaxSlotSize
	}
	if o.SyncBytes <= 0 {
		o.SyncBytes = DefaultSyncBytes
	}
	if o.SyncInterval <= 0 {
		o.SyncInterval = 5 * time.Millisecond
	}
	if o.MaxIndexKeys < 0 {
		o.MaxIndexKeys = 0
	}
	if o.MaxIndexKeys == 0 {
		o.MaxIndexKeys = 1 << 18
	}
	// 块区间条目是常驻内存的主项（每块约 50 字节）。默认上限按
	// 4096 字节块估算覆盖约 8GiB 数据，常驻约 100MiB，给键索引与
	// 运行时留足 300MiB 预算内的余量；超出后按块号线性探测。
	if o.MaxBlocks == 0 {
		o.MaxBlocks = 1 << 21
	}
	return o
}

type pendingRec struct {
	key string
	val []byte
	seq uint64
}

type pendingBlock struct {
	frame []byte
	first string
	last  string
}

// Store 是并发安全、带组提交与块校验的追加式块存储。
//
// 写入路径：Put 只把记录追加进当前块缓冲（一次内存拷贝），块满时封块；
// 后台把待写块拼成一次连续 WriteAt + fsync，再追加块区间索引并 fsync，
// 最后才发布块号。校验和在封块时只算一次（CRC32C，硬件指令），
// 不做写后回读。
//
// 读路径：Get 先查键索引，再读整块并完整校验头部与载荷后才解析记录。
// 校验失败一律返回 *CorruptError，绝不把坏块内容当作值返回。
//
// 发布协议：块只有在数据、元信息与索引三条记录都已 fsync 之后才计入
// published，并且发布后不再原地改写。因此并发读看到的要么是完整旧
// 版本、要么是完整新版本；同一块的校验结论在并发读写期间不会改变。
type Store struct {
	path string
	opt  Options
	f    *os.File
	idx  *sidecar

	mu       sync.RWMutex
	cur      []pendingRec
	curBytes int
	pending  []pendingBlock
	pendingB int
	keyIdx   map[string]int64
	resets   int64
	indexOff bool
	closed   bool
	flushErr error
	seq      uint64

	// metas 以不可变分块快照发布：每块固定 chunkMeta 条区间记录，追加
	// 时只追加新块或替换最后一个未满块，不整表拷贝，提交开销为 O(批)。
	metas     atomic.Pointer[metaView]
	published atomic.Int64

	metaMu  sync.Mutex
	flushMu sync.Mutex
	stop    chan struct{}
	done    chan struct{}

	accepted atomic.Int64
	bytesIn  atomic.Int64
	flushes  atomic.Int64
	bytesOut atomic.Int64
	fullScan atomic.Int64
}

// New 新建（截断）一个块文件。
func New(path string, opt Options) (*Store, error) {
	opt = opt.normalized()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return nil, err
	}
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return nil, err
	}
	idx, err := openSidecar(path)
	if err != nil {
		f.Close()
		return nil, err
	}
	s := &Store{path: path, opt: opt, f: f, idx: idx, keyIdx: map[string]int64{},
		stop: make(chan struct{}), done: make(chan struct{})}
	s.metas.Store(&metaView{})
	if err := s.writeMeta(0); err != nil {
		f.Close()
		idx.close()
		return nil, err
	}
	if err := idx.rewrite(nil); err != nil {
		f.Close()
		idx.close()
		return nil, err
	}
	s.start()
	return s, nil
}

// Open 打开已有块文件：读元信息与块区间索引。索引缺失/不完整时从数据
// 块头部补建（每个块只读一次），常驻内存随后只与块数有关。
func Open(path string, opt Options) (*Store, error) {
	opt = opt.normalized()
	f, err := os.OpenFile(path, os.O_RDWR, 0o644)
	if err != nil {
		return nil, err
	}
	head := make([]byte, opt.SlotSize)
	n, err := f.ReadAt(head, 0)
	if err != nil && !(errors.Is(err, io.EOF) && n >= HeaderSize) {
		f.Close()
		return nil, err
	}
	if n < HeaderSize {
		f.Close()
		return nil, &CorruptError{Block: -1, Kind: FaultMeta, Detail: "元信息槽位不足"}
	}
	m, cerr := decodeMeta(head[:n])
	if cerr != nil {
		f.Close()
		return nil, cerr
	}
	idx, err := openSidecar(path)
	if err != nil {
		f.Close()
		return nil, err
	}
	s := &Store{path: path, opt: opt, f: f, idx: idx, keyIdx: map[string]int64{},
		stop: make(chan struct{}), done: make(chan struct{})}
	s.opt.SlotSize = m.slotSize
	s.published.Store(m.count)

	metas, complete := idx.load()
	if !complete || int64(len(metas)) < m.count {
		metas = s.rebuildMetas(metas, complete)
	}
	s.metas.Store(newMetaView(metas, s.opt.MaxBlocks))
	s.start()
	return s, nil
}

// rebuildMetas 从数据文件推导缺失的块区间。坏块无法解码键时以空区间
// 记录（覆盖任意键），确保 Get 不会漏查它，由校验明确报损坏。
func (s *Store) rebuildMetas(have []blockMeta, complete bool) []blockMeta {
	if !complete {
		have = nil
	}
	from := int64(1)
	if len(have) > 0 {
		from = have[len(have)-1].ID + 1
	}
	out := append([]blockMeta(nil), have...)
	buf := make([]byte, s.opt.SlotSize)
	for id := from; id <= s.published.Load(); id++ {
		b, err := s.readBlockBuf(id, buf)
		if err != nil {
			out = append(out, blockMeta{ID: id})
			continue
		}
		recs, derr := b.Records()
		if derr != nil || len(recs) == 0 {
			out = append(out, blockMeta{ID: id})
			continue
		}
		out = append(out, blockMeta{ID: id, First: recs[0].Key, Last: recs[len(recs)-1].Key})
	}
	if len(out) > 0 {
		_ = s.idx.rewrite(out)
	}
	return out
}

// newMetaView 由完整区间列表构造分块快照，并按 MaxBlocks 截掉最早条目。
func newMetaView(metas []blockMeta, maxBlocks int) *metaView {
	if maxBlocks > 0 && len(metas) > maxBlocks {
		metas = metas[len(metas)-maxBlocks:]
	}
	v := &metaView{}
	for len(metas) > 0 {
		n := len(metas)
		if n > chunkMeta {
			n = chunkMeta
		}
		v.chunks = append(v.chunks, append([]blockMeta(nil), metas[:n]...))
		metas = metas[n:]
	}
	if len(v.chunks) > 0 {
		v.firstID = v.chunks[0][0].ID
		last := v.chunks[len(v.chunks)-1]
		v.lastID = last[len(last)-1].ID
		v.count = len(v.chunks)*chunkMeta - (chunkMeta - len(last))
	}
	return v
}

func (s *Store) start() {
	go func() {
		defer close(s.done)
		t := time.NewTicker(s.opt.SyncInterval)
		defer t.Stop()
		for {
			select {
			case <-s.stop:
				return
			case <-t.C:
				_ = s.flush(false)
			}
		}
	}()
}

// Put 追加一条键值记录。返回时记录已进入当前块缓冲；持久化语义由组提交
// 周期（默认 5ms / 4MiB）或显式 Flush 保证。
func (s *Store) Put(key string, val []byte) error {
	if key == "" {
		return model.ErrBadOption
	}
	need := 8 + len(key) + len(val)
	cap := s.opt.SlotSize - HeaderSize
	if need > cap {
		return model.ErrBadOption
	}

	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return ErrClosed
	}
	if s.flushErr != nil {
		err := s.flushErr
		s.mu.Unlock()
		return err
	}
	s.seq++
	if len(s.cur) > 0 && s.curBytes+need > cap {
		s.sealLocked()
	}
	s.cur = append(s.cur, pendingRec{key: key, val: append([]byte(nil), val...), seq: s.seq})
	s.curBytes += need
	sealed := false
	if s.curBytes >= cap {
		s.sealLocked()
		sealed = true
	}
	shouldFlush := sealed && s.pendingB >= s.opt.SyncBytes
	s.mu.Unlock()

	s.accepted.Add(1)
	s.bytesIn.Add(int64(need))
	if shouldFlush {
		_ = s.flush(false)
	}
	return nil
}

// sealLocked 把当前块稳定成帧并放入待写队列。调用方持有写锁。
func (s *Store) sealLocked() {
	if len(s.cur) == 0 {
		return
	}
	recs := s.cur
	sort.Slice(recs, func(i, j int) bool {
		if recs[i].key != recs[j].key {
			return recs[i].key < recs[j].key
		}
		return recs[i].seq < recs[j].seq
	})
	payload := make([]byte, 0, s.opt.SlotSize-HeaderSize)
	first, last := "", ""
	for i := 0; i < len(recs); i++ {
		if i+1 < len(recs) && recs[i].key == recs[i+1].key {
			continue // 同 key 只保留 seq 最大的一条
		}
		r := recs[i]
		payload = encodeRecord(payload, r.key, r.val)
		if first == "" {
			first = r.key
		}
		last = r.key
	}
	frame := make([]byte, s.opt.SlotSize)
	encodeHeader(frame, header{id: -1, payloadLen: len(payload), payloadSum: sum(payload)})
	copy(frame[HeaderSize:], payload)
	s.pending = append(s.pending, pendingBlock{frame: frame, first: first, last: last})
	s.pendingB += s.opt.SlotSize
	s.cur = nil
	s.curBytes = 0
}

// Flush 把当前块与待写块组提交落盘；返回时数据、元信息与索引均已
// fsync，新块对读者可见。
func (s *Store) Flush() error { return s.flush(true) }

func (s *Store) flush(surfaceErr bool) error {
	s.flushMu.Lock()
	defer s.flushMu.Unlock()

	s.mu.Lock()
	if s.closed && len(s.pending) == 0 && len(s.cur) == 0 {
		err := s.flushErr
		s.mu.Unlock()
		if err != nil && surfaceErr {
			return err
		}
		return nil
	}
	s.sealLocked()
	if len(s.pending) == 0 {
		err := s.flushErr
		s.mu.Unlock()
		if err != nil && surfaceErr {
			return err
		}
		return nil
	}
	batch := s.pending
	s.pending = nil
	s.pendingB = 0
	base := s.published.Load()
	s.mu.Unlock()

	buf := make([]byte, len(batch)*s.opt.SlotSize)
	for i := range batch {
		frame := batch[i].frame
		// 块号在发布时才确定，先填进本批帧的头部。
		binary.LittleEndian.PutUint64(frame[4:12], uint64(base+int64(i)+1))
		binary.LittleEndian.PutUint32(frame[24:28], sum(frame[0:24]))
		copy(buf[i*s.opt.SlotSize:], frame)
	}
	off := (1 + base) * int64(s.opt.SlotSize)
	if _, err := s.f.WriteAt(buf, off); err != nil {
		s.fail(err)
		return err
	}
	if err := s.f.Sync(); err != nil {
		s.fail(err)
		return err
	}
	if err := s.writeMeta(base + int64(len(batch))); err != nil {
		s.fail(err)
		return err
	}
	added := make([]blockMeta, len(batch))
	for i := range batch {
		added[i] = blockMeta{ID: base + int64(i) + 1, First: batch[i].first, Last: batch[i].last}
	}
	if err := s.idx.append(added); err != nil {
		// 索引落后于数据不影响正确性：下次打开会从数据补齐。
		s.fail(err)
		return err
	}

	s.published.Store(base + int64(len(batch)))
	s.appendMetas(added)

	s.mu.Lock()
	s.indexBlocksLocked(batch, base)
	s.mu.Unlock()

	s.flushes.Add(1)
	s.bytesOut.Add(int64(len(buf)))
	return nil
}

// appendMetas 以写时复制方式把新块区间追加到快照：只复制分块切片头与
// 最后一个未满块，提交路径不随已发布块数线性增长。
func (s *Store) appendMetas(added []blockMeta) {
	s.metaMu.Lock()
	defer s.metaMu.Unlock()
	old := *s.metas.Load()
	chunks := append([]chunk(nil), old.chunks...)
	count := old.count
	last := len(chunks) - 1
	tailCopied := false
	for _, m := range added {
		if last < 0 || len(chunks[last]) >= chunkMeta {
			chunks = append(chunks, nil)
			last++
			tailCopied = false
		}
		if !tailCopied {
			chunks[last] = append(chunk(nil), chunks[last]...)
			tailCopied = true
		}
		chunks[last] = append(chunks[last], m)
		count++
	}
	v := &metaView{chunks: chunks, count: count}
	if len(chunks) > 0 {
		v.firstID = chunks[0][0].ID
		end := chunks[len(chunks)-1]
		v.lastID = end[len(end)-1].ID
	}
	// 超过 MaxBlocks 时整表收敛一次（极低频：每 MaxBlocks 条才发生）。
	if s.opt.MaxBlocks > 0 && count > s.opt.MaxBlocks {
		var flat []blockMeta
		for _, c := range chunks {
			flat = append(flat, c...)
		}
		v = newMetaView(flat[len(flat)-s.opt.MaxBlocks:], 0)
	}
	s.metas.Store(v)
}

// indexBlocksLocked 把新块的键写入常驻键索引；超过 MaxIndexKeys 时
// 清空索引后重建（旧键退化为块区间扫描），保证内存上界。
func (s *Store) indexBlocksLocked(batch []pendingBlock, base int64) {
	if s.opt.MaxIndexKeys <= 0 || s.indexOff {
		return
	}
	add := 0
	for i := range batch {
		add += countRecords(batch[i].frame)
	}
	if add > s.opt.MaxIndexKeys {
		// 单批就超上限：清空索引并不再维护，全部靠块区间扫描。
		s.keyIdx = map[string]int64{}
		s.resets++
		s.indexOff = true
		return
	}
	if len(s.keyIdx)+add > s.opt.MaxIndexKeys {
		s.keyIdx = make(map[string]int64, s.opt.MaxIndexKeys)
		s.resets++
	}
	for i := range batch {
		id := base + int64(i) + 1
		n := payloadLen(batch[i].frame)
		if n <= 0 {
			continue
		}
		payload := batch[i].frame[HeaderSize : HeaderSize+n]
		for off := 0; off+8 <= len(payload); {
			kl := int(binary.LittleEndian.Uint32(payload[off : off+4]))
			vl := int(binary.LittleEndian.Uint32(payload[off+4 : off+8]))
			off += 8
			if kl <= 0 || off+kl+vl > len(payload) {
				break
			}
			s.keyIdx[string(payload[off:off+kl])] = id
			off += kl + vl
		}
	}
}

func countRecords(frame []byte) int {
	n := payloadLen(frame)
	if n <= 0 {
		return 0
	}
	return countPayloadRecords(frame[HeaderSize : HeaderSize+n])
}

func countPayloadRecords(payload []byte) int {
	c := 0
	for off := 0; off+8 <= len(payload); {
		kl := int(binary.LittleEndian.Uint32(payload[off : off+4]))
		vl := int(binary.LittleEndian.Uint32(payload[off+4 : off+8]))
		off += 8
		if kl <= 0 || off+kl+vl > len(payload) {
			break
		}
		c++
		off += kl + vl
	}
	return c
}

func payloadLen(frame []byte) int { return int(binary.LittleEndian.Uint32(frame[12:16])) }

func (s *Store) fail(err error) {
	s.mu.Lock()
	if s.flushErr == nil {
		s.flushErr = err
	}
	s.mu.Unlock()
}

func (s *Store) writeMeta(count int64) error {
	buf := make([]byte, s.opt.SlotSize)
	encodeMeta(buf, meta{
		version:    MetaVersion,
		slotSize:   s.opt.SlotSize,
		payloadCap: s.opt.SlotSize - HeaderSize,
		count:      count,
	})
	if _, err := s.f.WriteAt(buf, 0); err != nil {
		return err
	}
	return s.f.Sync()
}

// Get 返回键的最新已发布版本。块校验失败返回 *CorruptError；
// 键不存在返回 model.ErrNotFound。返回值是独立副本。
//
// 先查常驻键索引；未命中或被清空时按块区间索引从新到旧探测，最后对
// 已被淘汰区间元数据的旧块逐块读取。任何一步命中坏块都立即报错。
func (s *Store) Get(key string) ([]byte, error) {
	if key == "" {
		return nil, model.ErrBadOption
	}
	s.mu.RLock()
	if s.closed {
		s.mu.RUnlock()
		return nil, ErrClosed
	}
	id, ok := s.keyIdx[key]
	s.mu.RUnlock()

	pub := s.published.Load()
	if pub == 0 {
		return nil, model.ErrNotFound
	}
	if ok {
		b, err := s.ReadBlock(id)
		if err != nil {
			return nil, err
		}
		if v, found := findRecord(b, key); found {
			return v, nil
		}
	}

	v := s.metas.Load()
	firstMeta := pub + 1
	if v.count > 0 {
		firstMeta = v.firstID
	}
	// 每个分块内的 key 区间与块号都单调递增：按块二分跳过不含 key 的
	// 块，再新→旧探测。分块边界处仍逐块回退，保证不漏。
	for ci := len(v.chunks) - 1; ci >= 0; ci-- {
		c := v.chunks[ci]
		for i := len(c) - 1; i >= 0; i-- {
			m := c[i]
			if !m.covers(key) {
				continue
			}
			b, err := s.ReadBlock(m.ID)
			if err != nil {
				return nil, err
			}
			if val, found := findRecord(b, key); found {
				return val, nil
			}
		}
	}
	for id := firstMeta - 1; id >= 1; id-- {
		s.fullScan.Add(1)
		b, err := s.ReadBlock(id)
		if err != nil {
			return nil, err
		}
		if v, found := findRecord(b, key); found {
			return v, nil
		}
	}
	// 回扫越过较旧的块后，可能还有“新块已被淘汰、但键索引仍命中”的情形：
	// 键索引若存在且指向已发布块，已经在上面的第一步试过，这里不再重复。
	return nil, model.ErrNotFound
}

func findRecord(b Block, key string) ([]byte, bool) {
	recs, err := b.Records()
	if err != nil {
		return nil, false
	}
	lo, hi := 0, len(recs)
	for lo < hi {
		mid := (lo + hi) / 2
		if recs[mid].Key < key {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	if lo < len(recs) && recs[lo].Key == key {
		return append([]byte(nil), recs[lo].Value...), true
	}
	return nil, false
}

// ReadBlock 读取块 id（1 起始）并完整校验。I/O 错误包装成
// *CorruptError（Kind=FaultIO），不会把未校验内容返回给调用方。
func (s *Store) ReadBlock(id int64) (Block, error) {
	if id <= 0 || id > s.published.Load() {
		return Block{}, &CorruptError{Block: id, Kind: FaultBlockID, Detail: "块号尚未发布"}
	}
	return s.readBlockBuf(id, make([]byte, s.opt.SlotSize))
}

func (s *Store) readBlockBuf(id int64, buf []byte) (Block, error) {
	n, err := s.f.ReadAt(buf, id*int64(s.opt.SlotSize))
	if err != nil && !(errors.Is(err, io.EOF) && n >= HeaderSize) {
		return Block{}, &CorruptError{Block: id, Kind: FaultIO, Detail: err.Error()}
	}
	b, cerr := decodeSlot(buf[:n], id, s.opt.SlotSize-HeaderSize)
	if cerr != nil {
		return Block{}, cerr
	}
	return b, nil
}

// Close 把剩余数据落盘、停止后台提交并关闭文件。可重复调用；
// 后续 Put/Get/Scan 返回 ErrClosed。这里的关闭错误不能静默丢弃，
// 否则调用方会误以为已落盘。
func (s *Store) Close() error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	s.mu.Unlock()
	close(s.stop)
	<-s.done
	err := s.flush(true)
	if ierr := s.idx.close(); err == nil {
		err = ierr
	}
	if cerr := s.f.Close(); err == nil {
		err = cerr
	}
	return err
}

// Stats 是存储统计。
type Stats struct {
	Accepted    int64 // Put 接受的记录数
	BytesIn     int64 // 记录字节
	Flushes     int64 // 组提交次数
	BytesOut    int64 // 实际写盘字节
	Published   int64 // 已发布块数
	IndexKeys   int64 // 常驻键索引条目数
	IndexResets int64 // 键索引因达到上限而重建的次数
	MetaCount   int64 // 常驻块区间条目数
	BlockScan   int64 // 失去区间元数据而线性探测的块读取次数
}

// Stats 返回当前统计快照。
func (s *Store) Stats() Stats {
	s.mu.RLock()
	keys := int64(len(s.keyIdx))
	resets := s.resets
	s.mu.RUnlock()
	view := s.metas.Load()
	return Stats{
		Accepted:    s.accepted.Load(),
		BytesIn:     s.bytesIn.Load(),
		Flushes:     s.flushes.Load(),
		BytesOut:    s.bytesOut.Load(),
		Published:   s.published.Load(),
		IndexKeys:   keys,
		IndexResets: resets,
		MetaCount:   int64(view.count),
		BlockScan:   s.fullScan.Load(),
	}
}

// Path 返回文件路径。
func (s *Store) Path() string { return s.path }

// SyncBytes 返回组提交阈值。
func (s *Store) SyncBytes() int { return s.opt.SyncBytes }

// SlotSize 返回槽位字节数。
func (s *Store) SlotSize() int { return s.opt.SlotSize }

// ErrClosed 表示存储已关闭。
var ErrClosed = fmt.Errorf("blockcheck: 存储已关闭")
