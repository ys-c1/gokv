// Package engine 提供支持快照一致导出的 LSM 存储引擎。
package engine

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"sort"
	"sync/atomic"
)

const (
	segMagic  = "GKVSEG01"
	fsecMagic = "GKVFOOT1"

	// 每条记录头：LSN(8)+op(1)+keyLen(4)+valLen(4)。
	recHeaderLen = 17

	// 稀疏索引每 indexStride 条记录一项，用于点查定位块。
	indexStride = 64

	// 段尾：indexOff(8)+indexCount(8)+count(8)+minLSN(8)+maxLSN(8)+magic(8)。
	footerLen = 48
)

var errCorrupt = errors.New("段文件损坏")

// Record 是一条带版本位点的键值记录，同一 key 在段内按 LSN 递增排列。
type Record struct {
	Key string
	LSN uint64
	Del bool
	Val []byte
}

func encodeHeader(dst []byte, r Record) {
	binary.LittleEndian.PutUint64(dst[0:8], r.LSN)
	if r.Del {
		dst[8] = 1
	} else {
		dst[8] = 0
	}
	binary.LittleEndian.PutUint32(dst[9:13], uint32(len(r.Key)))
	binary.LittleEndian.PutUint32(dst[13:17], uint32(len(r.Val)))
}

// readRecord 从 br 读取一条记录；任何截断都视为损坏。
func readRecord(br *bufio.Reader) (Record, error) {
	var hdr [recHeaderLen]byte
	n, err := io.ReadFull(br, hdr[:])
	if err == io.EOF && n == 0 {
		return Record{}, io.EOF
	}
	if err != nil {
		return Record{}, errCorrupt
	}
	r := Record{
		LSN: binary.LittleEndian.Uint64(hdr[0:8]),
		Del: hdr[8] == 1,
	}
	kl := int(binary.LittleEndian.Uint32(hdr[9:13]))
	vl := int(binary.LittleEndian.Uint32(hdr[13:17]))
	if kl < 0 || vl < 0 || kl > 1<<20 || vl > 1<<30 {
		return Record{}, fmt.Errorf("%w: 记录头长度异常 kl=%d vl=%d", errCorrupt, kl, vl)
	}
	kb := make([]byte, kl)
	if _, err := io.ReadFull(br, kb); err != nil {
		return Record{}, fmt.Errorf("%w: 截断在键（kl=%d）：%v", errCorrupt, kl, err)
	}
	r.Key = string(kb)
	if vl > 0 {
		r.Val = make([]byte, vl)
		if _, err := io.ReadFull(br, r.Val); err != nil {
			return Record{}, fmt.Errorf("%w: 截断在值（vl=%d）：%v", errCorrupt, vl, err)
		}
	}
	return r, nil
}

type segIndexEntry struct {
	key string
	off int64
}

// segWriter 把已按 (key, LSN) 有序的记录流式写成段文件。
type segWriter struct {
	path   string
	f      *os.File
	w      *bufio.Writer
	off    int64
	count  int
	minLSN uint64
	maxLSN uint64
	idx    []segIndexEntry
}

func newSegWriter(path string) (*segWriter, error) {
	f, err := os.Create(path)
	if err != nil {
		return nil, err
	}
	w := &segWriter{path: path, f: f, w: bufio.NewWriterSize(f, 256<<10), off: int64(len(segMagic))}
	if _, err := f.Write([]byte(segMagic)); err != nil {
		f.Close()
		return nil, err
	}
	return w, nil
}

func (w *segWriter) add(r Record) error {
	if w.count == 0 || r.LSN < w.minLSN {
		w.minLSN = r.LSN
	}
	if w.count == 0 || r.LSN > w.maxLSN {
		w.maxLSN = r.LSN
	}
	if w.count%indexStride == 0 {
		w.idx = append(w.idx, segIndexEntry{key: r.Key, off: w.off})
	}
	var hdr [recHeaderLen]byte
	encodeHeader(hdr[:], r)
	if _, err := w.w.Write(hdr[:]); err != nil {
		return err
	}
	if _, err := w.w.WriteString(r.Key); err != nil {
		return err
	}
	if _, err := w.w.Write(r.Val); err != nil {
		return err
	}
	w.off += int64(recHeaderLen + len(r.Key) + len(r.Val))
	w.count++
	return nil
}

func (w *segWriter) finish() error {
	if err := w.w.Flush(); err != nil {
		return err
	}
	indexOff := w.off
	for _, e := range w.idx {
		var kl [4]byte
		binary.LittleEndian.PutUint32(kl[:], uint32(len(e.key)))
		var ob [8]byte
		binary.LittleEndian.PutUint64(ob[:], uint64(e.off))
		if _, err := w.f.Write(kl[:]); err != nil {
			return err
		}
		if _, err := w.f.WriteString(e.key); err != nil {
			return err
		}
		if _, err := w.f.Write(ob[:]); err != nil {
			return err
		}
		indexOff += int64(4 + len(e.key) + 8)
	}
	var ft [footerLen]byte
	binary.LittleEndian.PutUint64(ft[0:8], uint64(w.off))
	binary.LittleEndian.PutUint64(ft[8:16], uint64(len(w.idx)))
	binary.LittleEndian.PutUint64(ft[16:24], uint64(w.count))
	binary.LittleEndian.PutUint64(ft[24:32], w.minLSN)
	binary.LittleEndian.PutUint64(ft[32:40], w.maxLSN)
	copy(ft[40:48], fsecMagic)
	if _, err := w.f.Write(ft[:]); err != nil {
		return err
	}
	if err := w.f.Sync(); err != nil {
		return err
	}
	return w.f.Close()
}

func (w *segWriter) abort() {
	w.w.Flush()
	w.f.Close()
	os.Remove(w.path)
}

// segment 是一个不可变有序段。文件在租约归零前不会被真正关闭，
// 因此导出/点查持有的段在压缩删除时仍然可读。
type segment struct {
	path   string
	f      *os.File
	idx    []segIndexEntry
	count  int
	minLSN uint64
	maxLSN uint64
	recEnd int64 // 记录区结束偏移（索引区起点）
	refs   int32 // atomic
	gone   int32 // atomic
}

func openSegment(path string) (*segment, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	st, err := f.Stat()
	if err != nil {
		f.Close()
		return nil, err
	}
	if st.Size() < int64(len(segMagic))+footerLen {
		f.Close()
		return nil, errCorrupt
	}
	var magic [8]byte
	if _, err := f.ReadAt(magic[:], 0); err != nil || string(magic[:]) != segMagic {
		f.Close()
		return nil, errCorrupt
	}
	var ft [footerLen]byte
	if _, err := f.ReadAt(ft[:], st.Size()-footerLen); err != nil {
		f.Close()
		return nil, errCorrupt
	}
	if string(ft[40:48]) != fsecMagic {
		f.Close()
		return nil, errCorrupt
	}
	s := &segment{
		path:   path,
		f:      f,
		count:  int(binary.LittleEndian.Uint64(ft[16:24])),
		minLSN: binary.LittleEndian.Uint64(ft[24:32]),
		maxLSN: binary.LittleEndian.Uint64(ft[32:40]),
		recEnd: int64(binary.LittleEndian.Uint64(ft[0:8])),
	}
	indexCount := int(binary.LittleEndian.Uint64(ft[8:16]))
	if s.recEnd < int64(len(segMagic)) || s.recEnd > st.Size()-footerLen {
		f.Close()
		return nil, errCorrupt
	}
	s.idx = make([]segIndexEntry, 0, indexCount)
	br := bufio.NewReaderSize(io.NewSectionReader(f, s.recEnd, st.Size()-footerLen-s.recEnd), 64<<10)
	for i := 0; i < indexCount; i++ {
		var kl [4]byte
		if _, err := io.ReadFull(br, kl[:]); err != nil {
			f.Close()
			return nil, errCorrupt
		}
		kb := make([]byte, int(binary.LittleEndian.Uint32(kl[:])))
		if _, err := io.ReadFull(br, kb); err != nil {
			f.Close()
			return nil, errCorrupt
		}
		var ob [8]byte
		if _, err := io.ReadFull(br, ob[:]); err != nil {
			f.Close()
			return nil, errCorrupt
		}
		s.idx = append(s.idx, segIndexEntry{key: string(kb), off: int64(binary.LittleEndian.Uint64(ob[:]))})
	}
	if len(s.idx) == 0 && s.count > 0 {
		f.Close()
		return nil, errCorrupt
	}
	return s, nil
}

func (s *segment) acquire() bool {
	for {
		n := atomic.LoadInt32(&s.refs)
		if atomic.LoadInt32(&s.gone) == 1 {
			return false
		}
		if atomic.CompareAndSwapInt32(&s.refs, n, n+1) {
			return true
		}
	}
}

func (s *segment) release() {
	if atomic.AddInt32(&s.refs, -1) == 0 && atomic.LoadInt32(&s.gone) == 1 {
		s.f.Close()
	}
}

// markGone 在压缩替换后调用：无租约时立即关闭句柄。
func (s *segment) markGone() {
	atomic.StoreInt32(&s.gone, 1)
	if atomic.LoadInt32(&s.refs) == 0 {
		s.f.Close()
	}
}

// newIter 返回一个段内全量顺序迭代器；调用方不需要持有租约，
// 但仍应在 DB 层保证段对象存活于整个迭代期间。
func (s *segment) newIter() *segIter { return s.newIterFrom(int64(len(segMagic))) }

// newIterFrom 返回从记录区绝对偏移 start 开始的顺序迭代器。
func (s *segment) newIterFrom(start int64) *segIter {
	br := bufio.NewReaderSize(io.NewSectionReader(s.f, start, s.recEnd-start), 64<<10)
	it := &segIter{br: br}
	it.advance()
	return it
}

type segIter struct {
	br  *bufio.Reader
	cur Record
	ok  bool
	err error
}

// close 释放迭代器持有的读缓冲；底层 os.File 归段对象所有。
func (it *segIter) close() {
	it.br = nil
	it.ok = false
}

func (it *segIter) advance() {
	r, err := readRecord(it.br)
	if err == io.EOF {
		it.ok = false
		return
	}
	if err != nil {
		it.ok = false
		it.err = err
		return
	}
	it.cur = r
	it.ok = true
}

func (it *segIter) current() (Record, bool, error) { return it.cur, it.ok, it.err }

func (it *segIter) next() {
	if it.ok {
		it.advance()
	}
}

// lookup 返回 key 在 LSN<=maxLSN 的最新记录。
func (s *segment) lookup(key string, maxLSN uint64) (Record, bool, error) {
	if s.count == 0 {
		return Record{}, false, nil
	}
	i := sort.Search(len(s.idx), func(i int) bool { return s.idx[i].key > key })
	if i == 0 {
		// 首索引项大于 key：段内不可能存在该 key。
		return Record{}, false, nil
	}
	i--
	// 索引项按“每 indexStride 条记录”取样，同 key 的多个版本可能跨索引项；
	// 因此从该项偏移一路扫到记录区结尾，不能假定 key 在下一个索引项前结束。
	it := s.newIterFrom(s.idx[i].off)
	defer it.close()
	var best Record
	found := false
	for {
		r, ok, err := it.current()
		if err != nil {
			return Record{}, false, err
		}
		if !ok {
			break
		}
		it.next()
		if r.Key < key {
			continue
		}
		if r.Key > key {
			break
		}
		if r.LSN <= maxLSN && (!found || r.LSN >= best.LSN) {
			best = r
			found = true
		}
	}
	return best, found, nil
}

func leU64(b []byte) uint64 { return binary.LittleEndian.Uint64(b) }

// segPath 生成段文件名。
func segPath(dir string, n int) string { return fmt.Sprintf("%s/seg-%08d.sst", dir, n) }
