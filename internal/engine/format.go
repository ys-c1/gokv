package engine

import (
	"encoding/binary"
	"hash/crc32"
)

// Record 是 SST/WAL 中的一条带序号记录；Deleted=true 表示墓碑。
type Record struct {
	Seq     uint64
	Key     string
	Value   []byte
	Deleted bool
}

const (
	recHeaderSize = 8 + 4 + 4 + 1 // seq + keyLen + valLen + flags
	flagDeleted   = 1 << 0
)

// encodeRecord 把记录追加到 dst 并返回新切片。布局：
// u64 seq | u32 keyLen | u32 valLen | u8 flags | key | value。
func encodeRecord(dst []byte, r Record) []byte {
	var hdr [recHeaderSize]byte
	binary.LittleEndian.PutUint64(hdr[0:8], r.Seq)
	binary.LittleEndian.PutUint32(hdr[8:12], uint32(len(r.Key)))
	binary.LittleEndian.PutUint32(hdr[12:16], uint32(len(r.Value)))
	if r.Deleted {
		hdr[16] = flagDeleted
	}
	dst = append(dst, hdr[:]...)
	dst = append(dst, r.Key...)
	dst = append(dst, r.Value...)
	return dst
}

// decodeRecordAt 从 p[off:] 解码一条记录，返回记录与下一偏移。
func decodeRecordAt(p []byte, off int) (Record, int, error) {
	var r Record
	if off+recHeaderSize > len(p) {
		return r, off, errCorrupt("记录头截断")
	}
	r.Seq = binary.LittleEndian.Uint64(p[off : off+8])
	kl := int(binary.LittleEndian.Uint32(p[off+8 : off+12]))
	vl := int(binary.LittleEndian.Uint32(p[off+12 : off+16]))
	flags := p[off+16]
	off += recHeaderSize
	if kl < 0 || vl < 0 || off+kl+vl > len(p) {
		return r, off, errCorrupt("记录长度越界")
	}
	r.Key = string(p[off : off+kl])
	off += kl
	if vl > 0 {
		r.Value = append([]byte(nil), p[off:off+vl]...)
	}
	off += vl
	r.Deleted = flags&flagDeleted != 0
	return r, off, nil
}

// decodeRecords 解码一个块载荷内的全部记录。
func decodeRecords(p []byte) ([]Record, error) {
	out := make([]Record, 0, 16)
	off := 0
	for off < len(p) {
		r, next, err := decodeRecordAt(p, off)
		if err != nil {
			return nil, err
		}
		out = append(out, r)
		off = next
	}
	return out, nil
}

// frame 是磁盘上的自校验帧：u32 payloadLen | u32 crc32(payload) | payload。
// 帧头固定 8 字节。
const frameHeaderSize = 8

func appendFrame(dst []byte, payload []byte) []byte {
	var hdr [frameHeaderSize]byte
	binary.LittleEndian.PutUint32(hdr[0:4], uint32(len(payload)))
	binary.LittleEndian.PutUint32(hdr[4:8], crc32.ChecksumIEEE(payload))
	dst = append(dst, hdr[:]...)
	dst = append(dst, payload...)
	return dst
}

// readFrameAt 从 f 的 off 处读取并校验一帧，返回载荷（副本）与帧总长度。
func readFrameAt(f interface {
	ReadAt(p []byte, off int64) (int, error)
}, off int64) (payload []byte, frameLen int64, err error) {
	var hdr [frameHeaderSize]byte
	n, err := f.ReadAt(hdr[:], off)
	if err != nil || n != frameHeaderSize {
		return nil, 0, errCorrupt("帧头读取失败")
	}
	plen := int64(binary.LittleEndian.Uint32(hdr[0:4]))
	sum := binary.LittleEndian.Uint32(hdr[4:8])
	if plen <= 0 || plen > 256<<20 {
		return nil, 0, errCorrupt("帧长度非法")
	}
	payload = make([]byte, plen)
	n, err = f.ReadAt(payload, off+frameHeaderSize)
	if err != nil || int64(n) != plen {
		return nil, 0, errCorrupt("帧载荷读取失败")
	}
	if crc32.ChecksumIEEE(payload) != sum {
		return nil, 0, errCorrupt("帧 CRC 不匹配")
	}
	return payload, frameHeaderSize + plen, nil
}

type corruptError string

func (e corruptError) Error() string { return "engine: 数据损坏: " + string(e) }

func errCorrupt(msg string) error { return corruptError(msg) }
