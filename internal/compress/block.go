package compress

import (
	"encoding/binary"
	"fmt"
	"hash/crc32"
)

// 块帧是压缩管线落盘/在途的最小自描述单元：
//
//	偏移  长度  字段
//	0     4    magic = "GCB1"
//	4     1    version = 1
//	5     1    codec id（见 CodecID）
//	6     1    flags（保留，恒 0）
//	7     1    reserved（恒 0）
//	8     4    rawLen：未压缩块载荷长度（小端）
//	12    4    crc32IEEE：对帧头前 12 字节 + 压缩载荷计算
//	16    ..   压缩载荷（codec 产物；CodecNone 时即原始记录帧）
//
// CRC 覆盖帧头与载荷，任何截断/翻位都会在 DecodeBlock 阶段明确报错，
// 不会把错误内容当正常值读出去。

const (
	blockMagic   = "GCB1"
	blockVersion = 1
	blockHeader  = 16
)

// Block 是解码后的一个块。
type Block struct {
	Codec  CodecID
	RawLen int
	Raw    []byte // 解码后的记录帧载荷
	Frame  []byte // 原始线格式帧（含帧头），保留给记账与独立核对
}

// EncodeBlock 用指定 codec 压缩 raw 并组装成完整块帧。
func EncodeBlock(c Codec, raw []byte) ([]byte, error) {
	if len(raw) > MaxBlockRaw {
		return nil, ErrTooLarge
	}
	payload, err := c.Encode(raw)
	if err != nil {
		return nil, err
	}
	frame := make([]byte, blockHeader+len(payload))
	copy(frame[0:4], blockMagic)
	frame[4] = blockVersion
	frame[5] = byte(c.ID())
	frame[6] = 0
	frame[7] = 0
	binary.LittleEndian.PutUint32(frame[8:12], uint32(len(raw)))

	crc := crc32.NewIEEE()
	crc.Write(frame[:12])
	crc.Write(payload)
	binary.LittleEndian.PutUint32(frame[12:16], crc.Sum32())

	copy(frame[blockHeader:], payload)
	return frame, nil
}

// DecodeBlock 校验并解码一个块帧。
func DecodeBlock(frame []byte) (*Block, error) {
	if len(frame) < blockHeader {
		return nil, fmt.Errorf("%w: frame too short: %d", ErrCorrupt, len(frame))
	}
	if string(frame[0:4]) != blockMagic {
		return nil, fmt.Errorf("%w: bad magic %q", ErrCorrupt, frame[0:4])
	}
	if frame[4] != blockVersion {
		return nil, fmt.Errorf("%w: unsupported version %d", ErrCorrupt, frame[4])
	}
	rawLen := int(binary.LittleEndian.Uint32(frame[8:12]))
	if rawLen > MaxBlockRaw {
		return nil, ErrTooLarge
	}
	wantCRC := binary.LittleEndian.Uint32(frame[12:16])
	payload := frame[blockHeader:]
	crc := crc32.NewIEEE()
	crc.Write(frame[:12])
	crc.Write(payload)
	if got := crc.Sum32(); got != wantCRC {
		return nil, fmt.Errorf("%w: crc mismatch want=%08x got=%08x", ErrCorrupt, wantCRC, got)
	}
	c, err := CodecByID(CodecID(frame[5]))
	if err != nil {
		return nil, err
	}
	raw, err := c.Decode(payload, rawLen)
	if err != nil {
		return nil, err
	}
	return &Block{Codec: c.ID(), RawLen: rawLen, Raw: raw, Frame: frame}, nil
}

// Policy 决定一个块用什么编码。
type Policy int

const (
	// PolicyAuto：先试 LZ4；收益不足（压缩后 > raw*AutoGainThreshold）
	// 就直通 None。高熵块因此只付一次快速探测的代价，且不会膨胀。
	PolicyAuto Policy = iota
	// PolicyNone：不压缩，全部直通。
	PolicyNone
	// PolicyLZ4：始终用 LZ4。
	PolicyLZ4
	// PolicyFlate：始终用 flate BestSpeed。
	PolicyFlate
	// PolicyBest：LZ4 与 flate 都试，取产物更小者（校准/离线用）。
	PolicyBest
)

// AutoGainThreshold 是 Auto 策略接受压缩的最低收益线：
// 编码产物 <= 原始 * 0.95（至少省 5%）才压缩，否则直通。
const AutoGainThreshold = 0.95

// EncodeBlockAuto 按策略编码一个块，返回线帧与实际使用的 codec。
// fallback 为 true 表示 Auto 探测后选择了直通。
func EncodeBlockAuto(policy Policy, raw []byte) (frame []byte, used CodecID, fallback bool, err error) {
	switch policy {
	case PolicyNone:
		f, e := EncodeBlock(registry[CodecNone], raw)
		return f, CodecNone, false, e
	case PolicyLZ4:
		f, e := EncodeBlock(registry[CodecLZ4], raw)
		return f, CodecLZ4, false, e
	case PolicyFlate:
		f, e := EncodeBlock(registry[CodecFlate], raw)
		return f, CodecFlate, false, e
	case PolicyBest:
		lz, e1 := registry[CodecLZ4].Encode(raw)
		fl, e2 := registry[CodecFlate].Encode(raw)
		if e1 != nil {
			return nil, 0, false, e1
		}
		if e2 != nil {
			return nil, 0, false, e2
		}
		if len(fl) < len(lz) {
			f, e := EncodeBlock(registry[CodecFlate], raw) // 注意：会再编一次；PolicyBest 仅校准用
			return f, CodecFlate, false, e
		}
		f, e := EncodeBlock(registry[CodecLZ4], raw)
		return f, CodecLZ4, false, e
	default: // PolicyAuto
		lzPayload, e := registry[CodecLZ4].Encode(raw)
		if e != nil {
			return nil, 0, false, e
		}
		if float64(len(lzPayload)) > float64(len(raw))*AutoGainThreshold {
			f, e := EncodeBlock(registry[CodecNone], raw)
			return f, CodecNone, true, e
		}
		// 复用已经编好的 LZ4 载荷组帧，避免第二次编码。
		frame, e = buildFrame(CodecLZ4, raw, lzPayload)
		return frame, CodecLZ4, false, e
	}
}

// buildFrame 用给定载荷直接组帧（载荷已由对应 codec 产生）。
func buildFrame(id CodecID, raw, payload []byte) ([]byte, error) {
	if len(raw) > MaxBlockRaw {
		return nil, ErrTooLarge
	}
	frame := make([]byte, blockHeader+len(payload))
	copy(frame[0:4], blockMagic)
	frame[4] = blockVersion
	frame[5] = byte(id)
	binary.LittleEndian.PutUint32(frame[8:12], uint32(len(raw)))
	crc := crc32.NewIEEE()
	crc.Write(frame[:12])
	crc.Write(payload)
	binary.LittleEndian.PutUint32(frame[12:16], crc.Sum32())
	copy(frame[blockHeader:], payload)
	return frame, nil
}
