package compress

import (
	"bytes"
	"compress/flate"
	"io"
	"sync"
)

// flateCodec 用标准库 raw deflate 的 BestSpeed 级别。块帧自带长度与
// CRC，所以不用 zlib/gzip 外壳，省下每块的头、Adler32 与尾部开销。
type flateCodec struct {
	encPool sync.Pool
}

func newFlateCodec() *flateCodec {
	c := &flateCodec{}
	c.encPool.New = func() any {
		var buf bytes.Buffer
		w, err := flate.NewWriter(&buf, flate.BestSpeed)
		if err != nil {
			// BestSpeed 是合法级别，不会失败；保留 panic 以防标准库行为变化。
			panic(err)
		}
		return &flateEnc{buf: &buf, w: w}
	}
	return c
}

type flateEnc struct {
	buf *bytes.Buffer
	w   *flate.Writer
}

func (c *flateCodec) ID() CodecID  { return CodecFlate }
func (c *flateCodec) Name() string { return "flate-speed" }

func (c *flateCodec) Encode(src []byte) ([]byte, error) {
	if len(src) > MaxBlockRaw {
		return nil, ErrTooLarge
	}
	e := c.encPool.Get().(*flateEnc)
	defer c.encPool.Put(e)

	e.buf.Reset()
	e.w.Reset(e.buf)
	if _, err := e.w.Write(src); err != nil {
		return nil, err
	}
	if err := e.w.Close(); err != nil {
		return nil, err
	}
	// 复制出池化缓冲，调用方持有返回切片的完整所有权。
	out := make([]byte, e.buf.Len())
	copy(out, e.buf.Bytes())
	return out, nil
}

func (c *flateCodec) Decode(src []byte, rawLen int) ([]byte, error) {
	r := flate.NewReader(bytes.NewReader(src))
	defer r.Close()
	out, err := io.ReadAll(r)
	if err != nil {
		return nil, ErrCorrupt
	}
	if rawLen >= 0 && len(out) != rawLen {
		return nil, ErrCorrupt
	}
	if len(out) > MaxBlockRaw {
		return nil, ErrTooLarge
	}
	return out, nil
}
