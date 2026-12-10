package engine

import (
	"encoding/binary"
	"encoding/json"
	"hash/crc32"
	"os"
	"path/filepath"
)

// EditKind 标识清单编辑类型。
type EditKind int

const (
	// KindFlush 内存表刷盘：Outputs 是新的 L0 文件。
	KindFlush EditKind = 1
	// KindCompact 整理：Inputs 为被删除文件 ID，Outputs 为新文件，OutLevel 为目标层。
	KindCompact EditKind = 2
)

// Edit 是 MANIFEST 中的一条提交记录。清单是版本切换的唯一提交点：
// SST 先 tmp→rename→fsync，再追加本编辑并 Sync。
type Edit struct {
	Kind     EditKind   `json:"kind"`
	OutLevel int        `json:"out_level,omitempty"`
	Inputs   []uint64   `json:"inputs,omitempty"`
	Outputs  []FileMeta `json:"outputs,omitempty"`
}

// Manifest 是带 CRC 帧的追加式清单日志。
type Manifest struct {
	path string
	f    *os.File
}

// OpenManifest 打开（不存在则创建）清单。
func OpenManifest(path string) (*Manifest, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return nil, err
	}
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_APPEND, 0o644)
	if err != nil {
		return nil, err
	}
	return &Manifest{path: path, f: f}, nil
}

// Append 追加一条编辑并 fsync（提交点持久化）。
func (m *Manifest) Append(e Edit) error {
	payload, err := json.Marshal(e)
	if err != nil {
		return err
	}
	frame := appendFrame(nil, payload)
	if _, err := m.f.Write(frame); err != nil {
		return err
	}
	return m.f.Sync()
}

// Replay 重放全部完整帧。尾部半帧/CRC 错误视为崩溃撕裂：返回已解析编辑
// 与最后一个完好帧之后的字节偏移（调用方可截断），error 为 nil 表示完全干净。
func (m *Manifest) Replay() (edits []Edit, goodEnd int64, err error) {
	raw, err := os.ReadFile(m.path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, 0, nil
		}
		return nil, 0, err
	}
	off := 0
	for off+frameHeaderSize <= len(raw) {
		plen := int(binary.LittleEndian.Uint32(raw[off : off+4]))
		sum := binary.LittleEndian.Uint32(raw[off+4 : off+8])
		if plen <= 0 || plen > 256<<20 || off+frameHeaderSize+plen > len(raw) {
			break // 撕裂帧
		}
		payload := raw[off+frameHeaderSize : off+frameHeaderSize+plen]
		if crc32.ChecksumIEEE(payload) != sum {
			break
		}
		var e Edit
		if jerr := json.Unmarshal(payload, &e); jerr != nil {
			break
		}
		edits = append(edits, e)
		off += frameHeaderSize + plen
		goodEnd = int64(off)
	}
	if off < len(raw) {
		return edits, goodEnd, errTornTail
	}
	return edits, goodEnd, nil
}

// TruncateTo 把清单截断到 goodEnd（清除撕裂尾部）。
func (m *Manifest) TruncateTo(goodEnd int64) error {
	if err := m.f.Truncate(goodEnd); err != nil {
		return err
	}
	return m.f.Sync()
}

// Sync 刷盘。
func (m *Manifest) Sync() error { return m.f.Sync() }

// Close 关闭清单文件。
func (m *Manifest) Close() error {
	if m.f == nil {
		return nil
	}
	return m.f.Close()
}

var errTornTail = corruptError("清单尾部存在撕裂帧，已截断恢复")
