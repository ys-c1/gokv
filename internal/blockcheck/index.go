package blockcheck

import (
	"encoding/binary"
	"errors"
	"os"
	"sort"
)

// blockMeta 是一个已发布块的键区间。块内记录按 key 升序且块内唯一，
// 因此 firstKey/lastKey 足以做“该块是否可能包含某键”的剪枝。
type blockMeta struct {
	ID    int64
	First string
	Last  string
}

// covers 判断块是否可能包含 key。First/Last 为空表示该块无法解码
// （例如已损坏），必须保守地认为它覆盖任意键，让读取路径命中它并明确
// 报出损坏，而不是静默跳过。
// chunkMeta 是每个不可变快照分块容纳的区间记录条数。分块后追加提交只
// 复制分块切片头与最后一个未满块，代价为 O(批) 而非 O(已发布块数)。
const chunkMeta = 1024

type chunk = []blockMeta

// metaView 是一份不可变块区间快照（原子整体替换，读者无锁取用）。
type metaView struct {
	chunks  []chunk
	count   int
	firstID int64
	lastID  int64
}

func (m blockMeta) covers(key string) bool {
	if m.First == "" && m.Last == "" {
		return true
	}
	return m.First <= key && key <= m.Last
}

// sidecar 是块区间索引文件（与数据文件同名，后缀 .idx）。每个已发布
// 块追加一条带 CRC 的记录；打开时只读这个小文件，常驻内存与块数同
// 量级（默认每 4KiB 数据一块，每块几十字节），不随记录数增长。
//
// 写协议：先写数据 + fsync，再追加索引记录 + fsync 索引。索引记录
// 落后于数据时，打开会从数据文件头部补回缺的部分。
type sidecar struct {
	path string
	f    *os.File
}

const (
	idxMagic   uint32 = 0x474b5649 // "IVKG"
	idxVersion uint32 = 1
	idxHdrSize        = 16
	idxRecHdr         = 8 // 记录长度 + CRC
)

func openSidecar(dataPath string) (*sidecar, error) {
	f, err := os.OpenFile(dataPath+".idx", os.O_RDWR|os.O_CREATE, 0o644)
	if err != nil {
		return nil, err
	}
	return &sidecar{path: f.Name(), f: f}, nil
}

// load 读出全部块区间。尾部撕裂或记录损坏时保留有效前缀，
// 返回已读块数与是否完整。
func (s *sidecar) load() (metas []blockMeta, complete bool) {
	if s == nil {
		return nil, true
	}
	raw, err := os.ReadFile(s.path)
	if err != nil || len(raw) < idxHdrSize {
		return nil, true
	}
	if binary.LittleEndian.Uint32(raw[0:4]) != idxMagic ||
		binary.LittleEndian.Uint32(raw[4:8]) != idxVersion ||
		binary.LittleEndian.Uint32(raw[12:16]) != sum(raw[0:12]) {
		return nil, false
	}
	n := int64(binary.LittleEndian.Uint32(raw[8:12]))
	off := idxHdrSize
	for i := int64(0); i < n; i++ {
		if off+idxRecHdr > len(raw) {
			return metas, false
		}
		flen := int(binary.LittleEndian.Uint32(raw[off : off+4]))
		wsum := binary.LittleEndian.Uint32(raw[off+4 : off+8])
		off += idxRecHdr
		if flen < 8 || off+flen > len(raw) {
			return metas, false
		}
		if sum(raw[off:off+flen]) != wsum {
			return metas, false
		}
		m, ok := decodeMetaRecord(raw[off : off+flen])
		if !ok {
			return metas, false
		}
		metas = append(metas, m)
		off += flen
	}
	sort.Slice(metas, func(i, j int) bool { return metas[i].ID < metas[j].ID })
	return metas, true
}

func decodeMetaRecord(b []byte) (blockMeta, bool) {
	if len(b) < 8 {
		return blockMeta{}, false
	}
	id := int64(binary.LittleEndian.Uint64(b[0:8]))
	fk, rest, ok := decodeKey(b[8:])
	if !ok {
		return blockMeta{}, false
	}
	lk, _, ok := decodeKey(rest)
	if !ok {
		return blockMeta{}, false
	}
	return blockMeta{ID: id, First: fk, Last: lk}, true
}

func decodeKey(b []byte) (key string, rest []byte, ok bool) {
	if len(b) < 4 {
		return "", nil, false
	}
	n := int(binary.LittleEndian.Uint32(b[0:4]))
	if n < 0 || 4+n > len(b) {
		return "", nil, false
	}
	return string(b[4 : 4+n]), b[4+n:], true
}

func encodeMetaRecord(m blockMeta) []byte {
	buf := make([]byte, 0, 8+8+len(m.First)+len(m.Last))
	var id [8]byte
	binary.LittleEndian.PutUint64(id[:], uint64(m.ID))
	buf = append(buf, id[:]...)
	buf = appendKey(buf, m.First)
	buf = appendKey(buf, m.Last)
	return buf
}

func appendKey(dst []byte, key string) []byte {
	var n [4]byte
	binary.LittleEndian.PutUint32(n[:], uint32(len(key)))
	dst = append(dst, n[:]...)
	return append(dst, key...)
}

// append 追加若干块区间记录并 fsync。文件不存在头部时先写头部。
func (s *sidecar) append(metas []blockMeta) error {
	if s == nil || len(metas) == 0 {
		return nil
	}
	raw, err := os.ReadFile(s.path)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	var count int64
	var end int64
	var frames []byte
	if len(raw) >= idxHdrSize &&
		binary.LittleEndian.Uint32(raw[0:4]) == idxMagic &&
		binary.LittleEndian.Uint32(raw[4:8]) == idxVersion &&
		binary.LittleEndian.Uint32(raw[12:16]) == sum(raw[0:12]) {
		count = int64(binary.LittleEndian.Uint32(raw[8:12]))
		// 沿用已验证的头部与有效记录区，截掉可能的撕裂尾部。
		end = idxHdrSize
		for i := int64(0); i < count; i++ {
			if end+idxRecHdr > int64(len(raw)) {
				count = i
				break
			}
			flen := int64(binary.LittleEndian.Uint32(raw[end : end+4]))
			end += idxRecHdr + flen
		}
		if end > int64(len(raw)) {
			end = int64(len(raw))
			// 记录跨越尾部视为少一条。
			count--
		}
	} else {
		count, end = 0, idxHdrSize
	}
	for _, m := range metas {
		rec := encodeMetaRecord(m)
		var hdr [idxRecHdr]byte
		binary.LittleEndian.PutUint32(hdr[0:4], uint32(len(rec)))
		binary.LittleEndian.PutUint32(hdr[4:8], sum(rec))
		frames = append(frames, hdr[:]...)
		frames = append(frames, rec...)
	}
	if _, err := s.f.WriteAt(frames, end); err != nil {
		return err
	}
	count += int64(len(metas))
	hdr := make([]byte, idxHdrSize)
	binary.LittleEndian.PutUint32(hdr[0:4], idxMagic)
	binary.LittleEndian.PutUint32(hdr[4:8], idxVersion)
	binary.LittleEndian.PutUint32(hdr[8:12], uint32(count))
	binary.LittleEndian.PutUint32(hdr[12:16], sum(hdr[0:12]))
	if _, err := s.f.WriteAt(hdr, 0); err != nil {
		return err
	}
	return s.f.Sync()
}

func (s *sidecar) close() error {
	if s == nil || s.f == nil {
		return nil
	}
	return s.f.Close()
}

// rewrite 用给定块区间整体重写索引（重建或压缩后使用）。
func (s *sidecar) rewrite(metas []blockMeta) error {
	if s == nil {
		return nil
	}
	if err := s.f.Truncate(0); err != nil {
		return err
	}
	return s.append(metas)
}
