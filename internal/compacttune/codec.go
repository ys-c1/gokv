// Package compacttune 解决「合并调优」的取舍问题：
// 在写放大（WA）、空间放大（SA）、前台写 p99、常驻内存四条预算内，
// 用分层批量归并 + 自适应回收替代「每次都全量合并」的激进空间策略。
//
// 可靠性：所有合并都是「先写临时表并校验、再原子换 manifest、最后删旧文件」
// 的事务；合并过程中被强杀（SIGKILL）后，重启按 manifest 与 WAL 恢复，
// 已确认写入不丢、同 key 按序列号去重不重、每个数据块 CRC 校验一致。
package compacttune

import (
	"encoding/binary"
	"hash/crc32"
)

// Record 是一条带全局序列号的记录；Deleted=true 表示墓碑。
type Record struct {
	Seq     uint64
	Key     string
	Value   []byte
	Deleted bool
}

const (
	flagDelete byte = 1 << 0
)

// encodeRecord 把记录编码为自描述帧：
// seq(uvarint) flags(1) klen(uvarint) key vlen(uvarint) value。
func encodeRecord(r Record) []byte {
	n := uvarintLen(r.Seq) + 1 + uvarintLen(uint64(len(r.Key))) + len(r.Key) +
		uvarintLen(uint64(len(r.Value))) + len(r.Value)
	b := make([]byte, 0, n)
	b = binary.AppendUvarint(b, r.Seq)
	var flags byte
	if r.Deleted {
		flags |= flagDelete
	}
	b = append(b, flags)
	b = binary.AppendUvarint(b, uint64(len(r.Key)))
	b = append(b, r.Key...)
	b = binary.AppendUvarint(b, uint64(len(r.Value)))
	b = append(b, r.Value...)
	return b
}

// decodeRecord 解析一帧，返回记录与消耗字节数。
func decodeRecord(b []byte) (Record, int, error) {
	var r Record
	off := 0
	seq, n := binary.Uvarint(b[off:])
	if n <= 0 {
		return r, 0, errCorrupt("记录序列号非法")
	}
	r.Seq = seq
	off += n
	if off >= len(b) {
		return r, 0, errCorrupt("记录缺 flags")
	}
	if b[off]&flagDelete != 0 {
		r.Deleted = true
	}
	off++
	kl, n := binary.Uvarint(b[off:])
	if n <= 0 {
		return r, 0, errCorrupt("key 长度非法")
	}
	off += n
	if off+int(kl) > len(b) {
		return r, 0, errCorrupt("key 越界")
	}
	r.Key = string(b[off : off+int(kl)])
	off += int(kl)
	vl, n := binary.Uvarint(b[off:])
	if n <= 0 {
		return r, 0, errCorrupt("value 长度非法")
	}
	off += n
	if off+int(vl) > len(b) {
		return r, 0, errCorrupt("value 越界")
	}
	r.Value = append([]byte(nil), b[off:off+int(vl)]...)
	off += int(vl)
	return r, off, nil
}

func uvarintLen(x uint64) int {
	if x < 1<<7 {
		return 1
	}
	if x < 1<<14 {
		return 2
	}
	if x < 1<<21 {
		return 3
	}
	if x < 1<<28 {
		return 4
	}
	if x < 1<<35 {
		return 5
	}
	if x < 1<<42 {
		return 6
	}
	if x < 1<<49 {
		return 7
	}
	if x < 1<<56 {
		return 8
	}
	return 9
}

func crc32Bytes(b []byte) uint32 { return crc32.ChecksumIEEE(b) }

func putU32(b []byte, v uint32) { binary.LittleEndian.PutUint32(b, v) }
func getU32(b []byte) uint32       { return binary.LittleEndian.Uint32(b) }
func putU64(b []byte, v uint64)   { binary.LittleEndian.PutUint64(b, v) }
func getU64(b []byte) uint64       { return binary.LittleEndian.Uint64(b) }
