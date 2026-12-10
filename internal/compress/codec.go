package compress

import (
	"errors"
	"fmt"
)

// CodecID 是块帧里记录的编解码器编号，落盘后据此选择解码器。
type CodecID byte

const (
	// CodecNone 不压缩，载荷就是原始块。用于高熵数据的直通边界。
	CodecNone CodecID = 0
	// CodecFlate 是标准库 compress/flate（raw deflate，BestSpeed）。
	CodecFlate CodecID = 1
	// CodecLZ4 是包内实现的 LZ4 块格式（无帧头），面向短块的高吞吐。
	CodecLZ4 CodecID = 2
)

// Codec 是一种块编解码器。实现必须并发安全：Encode/Decode 不得依赖
// 调用方串行化，热路径上的临时表/缓冲由实现自行池化。
type Codec interface {
	// ID 返回帧中使用的编号。
	ID() CodecID
	// Name 返回便于报告与日志阅读的名字。
	Name() string
	// Encode 把 src 压缩成新分配的字节切片。
	Encode(src []byte) ([]byte, error)
	// Decode 把 Encode 的产物还原；rawLen 是块帧记录的原始长度，
	// 用于预分配与长度校验，-1 表示调用方不提供。
	Decode(src []byte, rawLen int) ([]byte, error)
}

// ErrCorrupt 表示压缩帧或载荷损坏、截断或非法。
var ErrCorrupt = errors.New("compress: corrupt block")

// ErrTooLarge 表示输入超过包内允许的块上限。
var ErrTooLarge = errors.New("compress: block too large")

// MaxBlockRaw 是单个块未压缩载荷的硬上限（1 MiB）。
// 验收默认块目标只有数 KiB；上限只用于拦住畸形帧宣称的长度。
const MaxBlockRaw = 1 << 20

var registry = map[CodecID]Codec{
	CodecNone:  noneCodec{},
	CodecFlate: newFlateCodec(),
	CodecLZ4:   lz4Codec{},
}

// CodecByID 按编号取解码器。
func CodecByID(id CodecID) (Codec, error) {
	c, ok := registry[id]
	if !ok {
		return nil, fmt.Errorf("%w: unknown codec id %d", ErrCorrupt, id)
	}
	return c, nil
}

// noneCodec 直通：Encode 返回 src 的副本（调用方不会修改入参，
// 但返回副本可以让“压缩产物”与输入的生命周期解耦）。
type noneCodec struct{}

func (noneCodec) ID() CodecID  { return CodecNone }
func (noneCodec) Name() string { return "none" }

func (noneCodec) Encode(src []byte) ([]byte, error) {
	out := make([]byte, len(src))
	copy(out, src)
	return out, nil
}

func (noneCodec) Decode(src []byte, rawLen int) ([]byte, error) {
	if rawLen >= 0 && rawLen != len(src) {
		return nil, fmt.Errorf("%w: none length %d != raw %d", ErrCorrupt, len(src), rawLen)
	}
	out := make([]byte, len(src))
	copy(out, src)
	return out, nil
}
