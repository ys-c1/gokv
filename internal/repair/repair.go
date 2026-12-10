// Package repair 检查数据文件尾部是否被截断。
package repair

import "gokv/internal/model"

// Result 是检查结果。
type Result struct {
	Good       int
	Truncated  int
	BadMagic   int
	LastGoodAt int
}

// Scan 逐记录检查长度与魔数，遇到不完整记录就停。
func Scan(raw []byte, magic byte) Result {
	var r Result
	if len(raw) > 0 && raw[0] != magic {
		r.BadMagic++
		return r
	}
	off := 0
	for off+1+4 <= len(raw) {
		if raw[off] != magic {
			r.BadMagic++
			break
		}
		n := int(raw[off+1])<<24 | int(raw[off+2])<<16 | int(raw[off+3])<<8 | int(raw[off+4])
		if n <= 0 || off+5+n > len(raw) {
			r.Truncated++
			break
		}
		off += 5 + n
		r.Good++
		r.LastGoodAt = off
	}
	return r
}

// SafeLength 返回可安全保留的长度。
func SafeLength(r Result) int { return r.LastGoodAt }

// Truncate 生成截断后的副本。
func Truncate(raw []byte, r Result) ([]byte, error) {
	n := SafeLength(r)
	if n < 0 || n > len(raw) {
		return nil, model.ErrBadOption
	}
	return append([]byte(nil), raw[:n]...), nil
}
