// Package manifest 是引擎版本变更的提交日志：每条 Edit 以
// “长度 + CRC32 + JSON” 分帧追加并 fsync，是 compaction/flush 的提交点。
// 重放时遇到末尾不完整帧（强杀留下的撕裂写）静默截断；完整帧校验失败才报损坏。
package manifest

import (
	"encoding/binary"
	"encoding/json"
	"hash/crc32"
	"os"
	"path/filepath"

	"gokv/internal/model"
)

// Kind 标识编辑类型。
type Kind string

const (
	// KindFlush 表示一个 memtable 已落为新 SSTable。
	KindFlush Kind = "flush"
	// KindCompact 表示一次归并提交：删除 Inputs，加入 Outputs。
	KindCompact Kind = "compact"
)

// FileEdit 是清单中记录的一个 SSTable 元数据。
type FileEdit struct {
	ID      uint64 `json:"id"`
	Level   int    `json:"level"`
	Path    string `json:"path"`
	MinKey  string `json:"min_key"`
	MaxKey  string `json:"max_key"`
	Records uint64 `json:"records"`
	Bytes   int64  `json:"bytes"`
	MaxSeq  uint64 `json:"max_seq"`
}

// Edit 是一条版本变更。
type Edit struct {
	Kind    Kind       `json:"kind"`
	Flush   *FileEdit  `json:"flush,omitempty"`
	Inputs  []uint64   `json:"inputs,omitempty"`
	Outputs []FileEdit `json:"outputs,omitempty"`
	WAL     string     `json:"wal,omitempty"` // flush 时对应已落盘的 WAL 代际文件名
}

// Log 是追加式清单文件。
type Log struct {
	f *os.File
}

// Open 打开（不存在则创建）清单。
func Open(path string) (*Log, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return nil, err
	}
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_APPEND, 0o644)
	if err != nil {
		return nil, err
	}
	return &Log{f: f}, nil
}

// Append 追加一条编辑并刷盘——这是原子提交点：调用返回成功后，
// 即使进程被强杀，重启也能看到该变更。
func (l *Log) Append(e Edit) error {
	body, err := json.Marshal(e)
	if err != nil {
		return err
	}
	var hdr [8]byte
	binary.LittleEndian.PutUint32(hdr[0:4], uint32(len(body)))
	binary.LittleEndian.PutUint32(hdr[4:8], crc32.ChecksumIEEE(body))
	if _, err := l.f.Write(hdr[:]); err != nil {
		return err
	}
	if _, err := l.f.Write(body); err != nil {
		return err
	}
	return l.f.Sync()
}

// Replay 顺序重放所有完整且校验通过的编辑。末尾撕裂帧被忽略；
// 中间完整帧 CRC 错误返回 model.ErrCorrupt。
func (l *Log) Replay() ([]Edit, error) {
	raw, err := os.ReadFile(l.f.Name())
	if err != nil {
		return nil, err
	}
	var edits []Edit
	for off := 0; off+8 <= len(raw); {
		n := int(binary.LittleEndian.Uint32(raw[off : off+4]))
		sum := binary.LittleEndian.Uint32(raw[off+4 : off+8])
		off += 8
		if n <= 0 || off+n > len(raw) {
			// 尾部撕裂（或长度非法但已到 EOF）：截断到此前的合法前缀。
			break
		}
		body := raw[off : off+n]
		if crc32.ChecksumIEEE(body) != sum {
			return edits, model.ErrCorrupt
		}
		var e Edit
		if err := json.Unmarshal(body, &e); err != nil {
			return edits, model.ErrCorrupt
		}
		edits = append(edits, e)
		off += n
	}
	return edits, nil
}

// Sync 刷盘。
func (l *Log) Sync() error { return l.f.Sync() }

// Close 关闭。
func (l *Log) Close() error { return l.f.Close() }

// Path 返回清单路径。
func (l *Log) Path() string { return l.f.Name() }
