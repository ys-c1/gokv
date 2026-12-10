package main

import (
	"encoding/binary"
	"fmt"
)

// 验收负载的记录格式（由验收程序自己生成与校验，压缩包只负责不透明字节）：
//
//	[0:8]   magic "CMPVER1!"
//	[8:16]  seq（u64 LE）
//	[16]    kind：0=结构化主负载（高重复骨架 + 40B 唯一 token），
//	             1=高熵边界负载（除头/校验外全是雪崩伪随机字节）
//	[17:19] writerID（u16 LE，并发阶段区分写者）
//	[19:N-1] 载荷主体
//	[N-1]   校验和：[8:N-1] 逐字节异或
//
// sealedValue 是 (writer,seq,kind,size) 的纯函数，所以回读时可以重新
// 生成期望字节做逐字节比对，不需要在验证进程里保留整张期望表。

const (
	recMagic            = "CMPVER1!"
	valueSize           = 160 // accept/bad/并发阶段的定长记录
	longValueBytes      = 512 // long 边界阶段的大熵值（随机主体占比高，块级也不可压）
	kindStructured byte = 0
	kindRandom     byte = 1
)

// structuredSkeleton 是跨记录逐字节重复的 JSON 骨架（约 97B），
// 固定宽度数字槽位让每条记录的差异集中在已知偏移。
const structuredSkeleton = `{"event":"click","user_id":"%010d","w":"%02d","ts":1700000000,"path":"/api/v1/items/%08d"}`

// sealedValue 生成默认 160B 的定长记录。
func sealedValue(writer uint16, seq uint64, kind byte) []byte {
	return sealedValueSized(writer, seq, kind, valueSize)
}

// sealedValueSized 生成指定总长度的定长、自带校验和的确定性记录。
func sealedValueSized(writer uint16, seq uint64, kind byte, size int) []byte {
	if size < 32 {
		size = 32
	}
	v := make([]byte, size)
	copy(v[0:8], recMagic)
	binary.LittleEndian.PutUint64(v[8:16], seq)
	v[16] = kind
	binary.LittleEndian.PutUint16(v[17:19], writer)

	if kind == kindRandom {
		// [19:size-1] 全部填充雪崩随机字节。
		fillRandom(v, 19, size-1, writer, seq)
	} else {
		// [19:59]：40B 每条唯一的高熵 token（模拟 request id / 随机 nonce）。
		tokenEnd := 59
		if tokenEnd > size-1 {
			tokenEnd = size - 1
		}
		fillRandom(v, 19, tokenEnd, writer, seq^0x517cc1b727220a95)
		// [59:size-1]：固定骨架 + 定宽数字槽，不足补空格。
		if size-1 > 59 {
			body := fmt.Sprintf(structuredSkeleton, seq%10_000_000_000, writer%100, seq%100_000_000)
			copy(v[59:size-1], body)
			if len(body) < size-1-59 {
				for i := 59 + len(body); i < size-1; i++ {
					v[i] = ' '
				}
			}
		}
	}

	var cs byte
	for _, b := range v[8 : size-1] {
		cs ^= b
	}
	v[size-1] = cs
	return v
}

// fillRandom 用 splitmix 派生的 8 字节块填充 v[off:end]。
func fillRandom(v []byte, off, end int, writer uint16, seed uint64) {
	for off < end {
		x := splitmix64(uint64(writer)<<40 ^ seed*0x9e3779b97f4a7c15 ^ uint64(off)*0xd1b54a32d192ed03)
		for j := 0; j < 8 && off < end; j++ {
			v[off] = byte(x >> (uint(j) * 8))
			off++
		}
	}
}

// parsedRecord 是从回读字节解析出的记录身份。
type parsedRecord struct {
	Writer uint16
	Seq    uint64
	Kind   byte
}

// parseSealed 校验默认 160B 记录的 magic 与异或和，并返回记录身份。
func parseSealed(v []byte) (parsedRecord, bool) {
	return parseSealedSized(v, valueSize)
}

// parseSealedSized 校验指定长度记录。
func parseSealedSized(v []byte, size int) (parsedRecord, bool) {
	var p parsedRecord
	if len(v) != size || string(v[0:8]) != recMagic {
		return p, false
	}
	var cs byte
	for _, b := range v[8 : size-1] {
		cs ^= b
	}
	if cs != v[size-1] {
		return p, false
	}
	p.Seq = binary.LittleEndian.Uint64(v[8:16])
	p.Kind = v[16]
	p.Writer = binary.LittleEndian.Uint16(v[17:19])
	if p.Kind != kindStructured && p.Kind != kindRandom {
		return p, false
	}
	return p, true
}

// mainKey 是 accept 主负载的键：evt-0000000000（12B，前缀高度重复）。
func mainKey(seq uint64) []byte {
	return []byte(fmt.Sprintf("evt-%08d", seq%100_000_000))
}

// concurrencyKey 是并发阶段的键：w00-k00000000。
func concurrencyKey(writer int, seq int) []byte {
	return []byte(fmt.Sprintf("w%02d-k%08d", writer, seq))
}

// randomKey 是 long 边界阶段的键：rnd-00000000（12B）。
func randomKey(seq uint64) []byte {
	return []byte(fmt.Sprintf("rnd-%08d", seq%100_000_000))
}
