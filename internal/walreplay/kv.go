package walreplay

import (
	"encoding/binary"

	"gokv/internal/model"
)

// KV 记录编码（小端）：
//
//	uint8  flags（1=墓碑）
//	uint16 keyLen | key 字节
//	uint32 valLen | value 字节
//
// 同一键的多次写入按帧顺序追加；重放按序应用，最终值等于最后一次已确认写入。
const (
	flagTombstone byte = 1
)

// EncodeEntry 把一条键值记录编码为 WAL 载荷。
func EncodeEntry(e model.Entry) []byte {
	kb := []byte(e.Key)
	out := make([]byte, 1+2+len(kb)+4+len(e.Value))
	pos := 0
	if e.Deleted {
		out[pos] = flagTombstone
	}
	pos++
	binary.LittleEndian.PutUint16(out[pos:pos+2], uint16(len(kb)))
	pos += 2
	pos += copy(out[pos:], kb)
	binary.LittleEndian.PutUint32(out[pos:pos+4], uint32(len(e.Value)))
	pos += 4
	copy(out[pos:], e.Value)
	return out
}

// DecodeEntry 从 WAL 载荷解码一条键值记录，载荷损坏返回错误。
func DecodeEntry(b []byte) (model.Entry, error) {
	var e model.Entry
	if len(b) < 1+2 {
		return e, model.ErrCorrupt
	}
	pos := 0
	deleted := b[pos]&flagTombstone != 0
	pos++
	kl := int(binary.LittleEndian.Uint16(b[pos : pos+2]))
	pos += 2
	if pos+kl+4 > len(b) {
		return e, model.ErrCorrupt
	}
	e.Key = string(b[pos : pos+kl])
	pos += kl
	vl := int(binary.LittleEndian.Uint32(b[pos : pos+4]))
	pos += 4
	if pos+vl != len(b) {
		return e, model.ErrCorrupt
	}
	e.Value = append([]byte(nil), b[pos:pos+vl]...)
	e.Deleted = deleted
	return e, nil
}

// ApplyToMap 把一条载荷解码并应用到内存视图：墓碑删除、其余覆盖。
// 重放结束后 m[key] 即该键最后一次已确认写入的值，保证同键一致。
func ApplyToMap(m map[string][]byte, payload []byte) error {
	e, err := DecodeEntry(payload)
	if err != nil {
		return err
	}
	if e.Deleted {
		delete(m, e.Key)
		return nil
	}
	m[e.Key] = e.Value
	return nil
}
