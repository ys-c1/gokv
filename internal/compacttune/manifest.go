package compacttune

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
)

// FileMeta 是 manifest 中一个已发布表文件的元数据。
type FileMeta struct {
	ID      uint64 `json:"id"`
	Name    string `json:"name"` // tables/ 下的文件名
	Tier    int    `json:"tier"` // 0=flush 产出；越大表示归并代际越高
	Size    int64  `json:"size"`
	Records int    `json:"records"`
	MinKey  string `json:"minKey"`
	MaxKey  string `json:"maxKey"`
}

// Manifest 是当前已发布文件集合的唯一权威状态。
type Manifest struct {
	Magic  string     `json:"magic"`
	CRC    uint32     `json:"crc"`
	NextID uint64     `json:"nextID"`
	Files  []FileMeta `json:"files"`
}

const manifestName = "MANIFEST"
const manifestTmp = "MANIFEST.tmp"
const manifestMagic = "gokv-compacttune-manifest-v1"

func manifestPath(dir string) string { return filepath.Join(dir, manifestName) }

// loadManifest 读取并校验 manifest；不存在时返回空 manifest。
func loadManifest(dir string) (*Manifest, error) {
	raw, err := os.ReadFile(manifestPath(dir))
	if err != nil {
		if os.IsNotExist(err) {
			return &Manifest{Magic: manifestMagic, NextID: 1}, nil
		}
		return nil, err
	}
	var m Manifest
	if err := json.Unmarshal(raw, &m); err != nil {
		return nil, fmt.Errorf("%w: manifest JSON: %v", ErrCorrupt, err)
	}
	if m.Magic != manifestMagic {
		return nil, fmt.Errorf("%w: manifest magic 不符", ErrCorrupt)
	}
	// CRC 覆盖除 CRC 字段外的内容：把 CRC 清零后重新序列化。
	crc := m.CRC
	m.CRC = 0
	body, _ := json.Marshal(m)
	if crc32Bytes(body) != crc {
		return nil, fmt.Errorf("%w: manifest CRC 不符", ErrCorrupt)
	}
	m.CRC = crc
	sort.Slice(m.Files, func(i, j int) bool { return m.Files[i].ID < m.Files[j].ID })
	return &m, nil
}

// saveManifestAtomic 写临时 manifest、fsync、rename 覆盖、fsync 目录。
// rename 在同一文件系统上是原子的：任何时刻崩溃，MANIFEST 要么是旧版要么是新版。
func saveManifestAtomic(dir string, m *Manifest) error {
	m.Magic = manifestMagic
	files := append([]FileMeta(nil), m.Files...)
	sort.Slice(files, func(i, j int) bool { return files[i].ID < files[j].ID })
	m.Files = files
	// CRC 基于 CRC 字段清零后的规范（紧凑 JSON、文件按 ID 排序）序列化。
	m.CRC = 0
	base, err := json.Marshal(m)
	if err != nil {
		return err
	}
	m.CRC = crc32Bytes(base)
	body, err := json.Marshal(m)
	if err != nil {
		return err
	}
	tmp := filepath.Join(dir, manifestTmp)
	f, err := os.OpenFile(tmp, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	if _, err := f.Write(body); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmp, manifestPath(dir)); err != nil {
		return err
	}
	return fsyncDir(dir)
}

// fsyncDir 刷目录项，保证 rename/新建文件在掉电后可见。
func fsyncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

// tablesDir 返回表文件目录并确保存在。
func tablesDir(dir string) string { return filepath.Join(dir, "tables") }

// tablePath 按 ID 生成最终表路径。
func tablePath(dir string, id uint64) string {
	return filepath.Join(tablesDir(dir), fmt.Sprintf("t%08d.sst", id))
}

// tableTmpPath 归并/flush 写出中的临时表路径。
func tableTmpPath(dir string, id uint64) string {
	return filepath.Join(tablesDir(dir), fmt.Sprintf("t%08d.sst.tmp", id))
}

// referencedNames 返回 manifest 引用的全部文件名集合。
func (m *Manifest) referencedNames() map[string]bool {
	set := make(map[string]bool, len(m.Files))
	for _, f := range m.Files {
		set[f.Name] = true
	}
	return set
}
