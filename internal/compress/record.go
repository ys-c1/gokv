package compress

import (
	"encoding/binary"
	"fmt"
)

// 记录在块内的分帧格式：
//
//	[u32 keyLen][key][u32 valueLen][value]
//
// 长度前缀让一个压缩块可以容纳任意多条键值记录，解码后逐条切回。
// 键也一起进压缩上下文：相邻键（如 evt-00000123）的公共前缀是块压缩
// 相对“逐条压缩值”的主要收益来源之一。

// AppendRecordFrame 把一条记录的帧追加到 dst，返回新切片。
func AppendRecordFrame(dst, key, value []byte) []byte {
	if len(key) > MaxBlockRaw || len(value) > MaxBlockRaw {
		// 单条记录不可能超过块上限；这是防御性检查。
		panic("compress: record too large")
	}
	var lenBuf [4]byte
	binary.LittleEndian.PutUint32(lenBuf[:], uint32(len(key)))
	dst = append(dst, lenBuf[:]...)
	dst = append(dst, key...)
	binary.LittleEndian.PutUint32(lenBuf[:], uint32(len(value)))
	dst = append(dst, lenBuf[:]...)
	dst = append(dst, value...)
	return dst
}

// EncodeRecordFrame 分配并返回一条记录的完整帧。
func EncodeRecordFrame(key, value []byte) []byte {
	size := 8 + len(key) + len(value)
	out := make([]byte, 0, size)
	return AppendRecordFrame(out, key, value)
}

// ForEachRecord 顺序解析块原始载荷中的全部记录，对每条调用 fn。
// fn 返回错误会中止遍历并原样返回。任何越界或长度不一致都返回 ErrCorrupt。
func ForEachRecord(raw []byte, fn func(key, value []byte) error) error {
	pos := 0
	for pos < len(raw) {
		if pos+4 > len(raw) {
			return fmt.Errorf("%w: truncated key length at %d", ErrCorrupt, pos)
		}
		kl := int(binary.LittleEndian.Uint32(raw[pos : pos+4]))
		pos += 4
		if kl < 0 || pos+kl+4 > len(raw) {
			return fmt.Errorf("%w: bad key length %d at %d", ErrCorrupt, kl, pos)
		}
		key := raw[pos : pos+kl]
		pos += kl

		vlOff := pos
		if vlOff+4 > len(raw) {
			return fmt.Errorf("%w: truncated value length at %d", ErrCorrupt, vlOff)
		}
		vl := int(binary.LittleEndian.Uint32(raw[vlOff : vlOff+4]))
		pos += 4
		if vl < 0 || pos+vl > len(raw) {
			return fmt.Errorf("%w: bad value length %d at %d", ErrCorrupt, vl, pos)
		}
		value := raw[pos : pos+vl]
		pos += vl

		if err := fn(key, value); err != nil {
			return err
		}
	}
	return nil
}

// CountRecords 返回块载荷里的记录条数（不回调，便于计数核对）。
func CountRecords(raw []byte) (int, error) {
	n := 0
	err := ForEachRecord(raw, func(key, value []byte) error {
		n++
		return nil
	})
	return n, err
}
