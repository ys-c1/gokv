package engine

import (
	"encoding/binary"
	"hash/crc32"

	"gokv/internal/model"
)

// WAL 载荷帧（外层 wal.WAL 已有长度+CRC，这里再带魔数/操作/自校验，
// 便于重放时定位与区分写/删）。
const (
	frameMagic0 = 'G'
	frameMagic1 = 'K'
	frameMagic2 = 'F'
	frameMagic3 = '1'

	opPut    byte = 1
	opDelete byte = 2
)

// encodeFrame 编码一条 WAL 记录：
// magic[4] op[1] klen[4] vlen[4] key value crc[4]。
func encodeFrame(op byte, key string, value []byte) []byte {
	size := 4 + 1 + 4 + 4 + len(key) + len(value) + 4
	buf := make([]byte, 0, size)
	buf = append(buf, frameMagic0, frameMagic1, frameMagic2, frameMagic3)
	buf = append(buf, op)
	var hdr [8]byte
	binary.LittleEndian.PutUint32(hdr[0:4], uint32(len(key)))
	binary.LittleEndian.PutUint32(hdr[4:8], uint32(len(value)))
	buf = append(buf, hdr[:]...)
	buf = append(buf, key...)
	buf = append(buf, value...)
	var crc [4]byte
	binary.LittleEndian.PutUint32(crc[:], crc32.ChecksumIEEE(buf))
	buf = append(buf, crc[:]...)
	return buf
}

// decodeFrame 解析一帧；尾部不完整或校验失败返回错误。
func decodeFrame(raw []byte) (op byte, key string, value []byte, err error) {
	if len(raw) < 4+1+8+4 {
		return 0, "", nil, model.ErrCorrupt
	}
	if raw[0] != frameMagic0 || raw[1] != frameMagic1 || raw[2] != frameMagic2 || raw[3] != frameMagic3 {
		return 0, "", nil, model.ErrCorrupt
	}
	wantCRC := binary.LittleEndian.Uint32(raw[len(raw)-4:])
	if crc32.ChecksumIEEE(raw[:len(raw)-4]) != wantCRC {
		return 0, "", nil, model.ErrCorrupt
	}
	op = raw[4]
	kl := int(binary.LittleEndian.Uint32(raw[5:9]))
	vl := int(binary.LittleEndian.Uint32(raw[9:13]))
	off := 13
	if off+kl+vl != len(raw)-4 {
		return 0, "", nil, model.ErrCorrupt
	}
	key = string(raw[off : off+kl])
	off += kl
	if vl > 0 {
		value = append([]byte(nil), raw[off:off+vl]...)
	}
	return op, key, value, nil
}
