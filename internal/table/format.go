// Package table 实现块式有序 SSTable：
// 数据块 + 稀疏索引 + 布隆过滤器 + 固定尾部，支持 pread 定点读、
// 字节有界块缓存与精确的磁盘 I/O 计数。
package table

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"

	"gokv/internal/model"
)

// 格式常量。
const (
	magic0 = 'G'
	magic1 = 'K'
	magic2 = 'V'
	magic3 = '1'

	formatVersion uint32 = 1

	// footerSize 是文件尾部固定长度（不含任何变长段）。
	footerSize = 48

	flagTombstone byte = 1 << 0
)

var (
	// ErrNotFound 透传 model.ErrNotFound，便于调用方统一判断。
	ErrNotFound = model.ErrNotFound
)

func errCorrupt(msg string) error { return fmt.Errorf("%w: %s", model.ErrCorrupt, msg) }

// Entry 是 SST 中的一条记录。
type Entry struct {
	Key     string
	Value   []byte
	Deleted bool
}

// IndexEntry 是一个数据块的稀疏索引项：块内首键与块位置。
type IndexEntry struct {
	FirstKey string
	Offset   uint64
	Length   uint32 // 整个块（含块尾 CRC）的字节数
}

// FileInfo 是 Writer.Finish 返回的文件元信息。
type FileInfo struct {
	Path        string
	NumEntries  uint64
	Bytes       int64
	MinKey      string
	MaxKey      string
	IndexOffset uint64
	IndexLen    uint32
	BloomOffset uint64
	BloomLen    uint32
}

// encodeEntry 把一条记录追加到 dst：flags + klen + vlen + key + value。
func appendEntry(dst []byte, e Entry) []byte {
	var hdr [9]byte
	var flags byte
	if e.Deleted {
		flags = flagTombstone
	}
	hdr[0] = flags
	binary.LittleEndian.PutUint32(hdr[1:5], uint32(len(e.Key)))
	binary.LittleEndian.PutUint32(hdr[5:9], uint32(len(e.Value)))
	dst = append(dst, hdr[:]...)
	dst = append(dst, e.Key...)
	dst = append(dst, e.Value...)
	return dst
}

// decodeEntryAt 从块载荷（不含块 CRC）的 off 处解析一条记录，返回条目与新偏移。
func decodeEntryAt(raw []byte, off int) (Entry, int, error) {
	if off+9 > len(raw) {
		return Entry{}, off, errCorrupt("记录头越界")
	}
	flags := raw[off]
	kl := int(binary.LittleEndian.Uint32(raw[off+1 : off+5]))
	vl := int(binary.LittleEndian.Uint32(raw[off+5 : off+9]))
	off += 9
	if kl < 0 || vl < 0 || off+kl+vl > len(raw) {
		return Entry{}, off, errCorrupt("记录长度越界")
	}
	key := string(raw[off : off+kl])
	off += kl
	var val []byte
	if vl > 0 {
		val = raw[off : off+vl]
	}
	off += vl
	return Entry{Key: key, Value: val, Deleted: flags&flagTombstone != 0}, off, nil
}

// blockPayload 是一个数据块去掉尾部 CRC 后的字节。
func blockChecksum(payload []byte) uint32 { return crc32.ChecksumIEEE(payload) }

// verifyBlock 校验块尾 CRC。
func verifyBlock(block []byte) error {
	if len(block) < 4 {
		return errCorrupt("块过短")
	}
	want := binary.LittleEndian.Uint32(block[len(block)-4:])
	if crc32.ChecksumIEEE(block[:len(block)-4]) != want {
		return errCorrupt("块校验和失败")
	}
	return nil
}

// findInBlock 在已校验的块中二分/线性查找 key。块内按键有序，
// 但条目数通常只有几十到上百，线性扫描配合缓存解码足够快且避免构造索引。
func findInBlock(block []byte, key string) (Entry, bool, error) {
	if err := verifyBlock(block); err != nil {
		return Entry{}, false, err
	}
	body := block[:len(block)-4]
	off := 0
	for off < len(body) {
		e, next, err := decodeEntryAt(body, off)
		if err != nil {
			return Entry{}, false, err
		}
		if e.Key == key {
			return e, true, nil
		}
		if e.Key > key {
			return Entry{}, false, nil
		}
		off = next
	}
	return Entry{}, false, nil
}

// encodeFooter 组装固定尾部。
func encodeFooter(indexOff uint64, indexLen uint32, bloomOff uint64, bloomLen uint32, n uint64) []byte {
	f := make([]byte, footerSize)
	f[0] = magic0
	f[1] = magic1
	f[2] = magic2
	f[3] = magic3
	binary.LittleEndian.PutUint32(f[4:8], formatVersion)
	binary.LittleEndian.PutUint64(f[8:16], indexOff)
	binary.LittleEndian.PutUint32(f[16:20], indexLen)
	binary.LittleEndian.PutUint64(f[20:28], bloomOff)
	binary.LittleEndian.PutUint32(f[28:32], bloomLen)
	binary.LittleEndian.PutUint64(f[32:40], n)
	// [40:44] flags 保留为 0
	binary.LittleEndian.PutUint32(f[44:48], crc32.ChecksumIEEE(f[:44]))
	return f
}

// decodeFooter 解析并校验尾部。
func decodeFooter(raw []byte) (indexOff uint64, indexLen uint32, bloomOff uint64, bloomLen uint32, n uint64, err error) {
	if len(raw) != footerSize {
		return 0, 0, 0, 0, 0, errCorrupt("尾部长度不对")
	}
	if raw[0] != magic0 || raw[1] != magic1 || raw[2] != magic2 || raw[3] != magic3 {
		return 0, 0, 0, 0, 0, errCorrupt("魔数不对")
	}
	if binary.LittleEndian.Uint32(raw[4:8]) != formatVersion {
		return 0, 0, 0, 0, 0, errCorrupt("格式版本不支持")
	}
	if crc32.ChecksumIEEE(raw[:44]) != binary.LittleEndian.Uint32(raw[44:48]) {
		return 0, 0, 0, 0, 0, errCorrupt("尾部校验和失败")
	}
	indexOff = binary.LittleEndian.Uint64(raw[8:16])
	indexLen = binary.LittleEndian.Uint32(raw[16:20])
	bloomOff = binary.LittleEndian.Uint64(raw[20:28])
	bloomLen = binary.LittleEndian.Uint32(raw[28:32])
	n = binary.LittleEndian.Uint64(raw[32:40])
	return
}

// encodeIndex 编码稀疏索引段（条目 + CRC）。
func encodeIndex(entries []IndexEntry) []byte {
	var body []byte
	for _, ie := range entries {
		var hdr [4]byte
		binary.LittleEndian.PutUint32(hdr[:], uint32(len(ie.FirstKey)))
		body = append(body, hdr[:]...)
		body = append(body, ie.FirstKey...)
		var loc [12]byte
		binary.LittleEndian.PutUint64(loc[0:8], ie.Offset)
		binary.LittleEndian.PutUint32(loc[8:12], ie.Length)
		body = append(body, loc[:]...)
	}
	out := make([]byte, 0, len(body)+4)
	out = append(out, body...)
	var crc [4]byte
	binary.LittleEndian.PutUint32(crc[:], crc32.ChecksumIEEE(body))
	out = append(out, crc[:]...)
	return out
}

// decodeIndex 解析索引段。
func decodeIndex(raw []byte) ([]IndexEntry, error) {
	if len(raw) < 4 {
		return nil, errCorrupt("索引段过短")
	}
	body := raw[:len(raw)-4]
	wantCRC := binary.LittleEndian.Uint32(raw[len(raw)-4:])
	if crc32.ChecksumIEEE(body) != wantCRC {
		return nil, errCorrupt("索引校验和失败")
	}
	var out []IndexEntry
	off := 0
	for off < len(body) {
		if off+4 > len(body) {
			return nil, errCorrupt("索引键长越界")
		}
		kl := int(binary.LittleEndian.Uint32(body[off : off+4]))
		off += 4
		if off+kl+12 > len(body) {
			return nil, errCorrupt("索引条目越界")
		}
		key := string(body[off : off+kl])
		off += kl
		ie := IndexEntry{
			FirstKey: string(append([]byte(nil), key...)),
			Offset:   binary.LittleEndian.Uint64(body[off : off+8]),
			Length:   binary.LittleEndian.Uint32(body[off+8 : off+12]),
		}
		off += 12
		out = append(out, ie)
	}
	return out, nil
}

// IsCorrupt 判断是否为损坏类错误。
func IsCorrupt(err error) bool { return errors.Is(err, model.ErrCorrupt) }
