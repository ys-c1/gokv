package engine

import (
	"bufio"
	"io"
	"os"
)

// ReadExport 流式读取导出文件，按 key 升序回调。回调不得保留 val 切片。
func ReadExport(path string, fn func(key string, val []byte) error) (int, error) {
	f, err := os.Open(path)
	if err != nil {
		return 0, err
	}
	defer f.Close()
	st, err := f.Stat()
	if err != nil {
		return 0, err
	}
	if st.Size() < int64(len(segMagic))+footerLen {
		return 0, errCorrupt
	}
	var magic [8]byte
	if _, err := f.ReadAt(magic[:], 0); err != nil || string(magic[:]) != segMagic {
		return 0, errCorrupt
	}
	var ft [footerLen]byte
	if _, err := f.ReadAt(ft[:], st.Size()-footerLen); err != nil {
		return 0, errCorrupt
	}
	if string(ft[40:48]) != fsecMagic {
		return 0, errCorrupt
	}
	recEnd := int64(leU64(ft[0:8]))
	if recEnd < int64(len(segMagic)) || recEnd > st.Size()-footerLen {
		return 0, errCorrupt
	}
	br := bufio.NewReaderSize(io.NewSectionReader(f, int64(len(segMagic)), recEnd-int64(len(segMagic))), 256<<10)
	n := 0
	for {
		r, err := readRecord(br)
		if err == io.EOF {
			break
		}
		if err != nil {
			return n, err
		}
		if err := fn(r.Key, r.Val); err != nil {
			return n, err
		}
		n++
	}
	return n, nil
}

// SnapshotScan 按快照位点流式遍历所有可见键（升序）。回调不得保留 val 切片。
func (s *Snapshot) SnapshotScan(fn func(key string, val []byte) error) error {
	return s.stream(func(r Record) error { return fn(r.Key, r.Val) }, nil)
}

// ExportWriter 是按 key 递增写出的导出文件写入器，供基准/对照实现使用。
type ExportWriter struct {
	w    *segWriter
	path string
	done bool
}

// CreateExportWriter 新建导出写入器。
func CreateExportWriter(path string) (*ExportWriter, error) {
	w, err := newSegWriter(path + ".tmp")
	if err != nil {
		return nil, err
	}
	return &ExportWriter{w: w, path: path}, nil
}

// Add 追加一条记录，要求 key 严格递增（导出格式的读取前提）。
func (e *ExportWriter) Add(key string, val []byte) error {
	return e.w.add(Record{Key: key, Val: val})
}

// Finish 落盘并原子替换目标文件。
func (e *ExportWriter) Finish() error {
	if e.done {
		return nil
	}
	e.done = true
	if err := e.w.finish(); err != nil {
		e.w.abort()
		return err
	}
	return os.Rename(e.path+".tmp", e.path)
}
