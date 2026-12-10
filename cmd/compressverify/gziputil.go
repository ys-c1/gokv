package main

import (
	"bytes"
	"compress/gzip"
	"io"
)

// gzipDecodeAll 解开一条独立 gzip 流并返回内容（bad 场景自检故障产物）。
func gzipDecodeAll(src []byte) ([]byte, error) {
	r, err := gzip.NewReader(bytes.NewReader(src))
	if err != nil {
		return nil, err
	}
	defer r.Close()
	return io.ReadAll(r)
}
