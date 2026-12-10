package engine

import (
	"encoding/json"
	"os"
	"path/filepath"
	"sort"
	"sync/atomic"

	"gokv/internal/table"
)

// manifestFileName 是清单文件名（原子替换）。
const manifestFileName = "MANIFEST"

// fileMeta 是清单中一个 SST 的元数据。
type fileMeta struct {
	FID     uint64 `json:"fid"`
	Level   int    `json:"level"`
	Name    string `json:"name"`
	Bytes   int64  `json:"bytes"`
	Entries uint64 `json:"entries"`
	MinKey  string `json:"min_key"`
	MaxKey  string `json:"max_key"`
}

// manifestData 是 MANIFEST 的落盘结构。
type manifestData struct {
	FormatVersion int        `json:"format_version"`
	NextFID       uint64     `json:"next_fid"`
	Files         []fileMeta `json:"files"`
}

// File 是一个已打开的 SST 及其清单元数据。
// ownerRefs 统计拥有该文件的 Version 数（每个包含它的 Version 持一个所有权）；
// 归零且 obsolete 时关闭 reader 并删除磁盘文件。
type File struct {
	dir       string
	meta      fileMeta
	r         *table.Reader
	ownerRefs atomic.Int32
	obsolete  atomic.Bool
}

func newFile(dir string, meta fileMeta, r *table.Reader) *File {
	f := &File{dir: dir, meta: meta, r: r}
	f.ownerRefs.Store(1)
	return f
}

func (f *File) retainOwner() { f.ownerRefs.Add(1) }

func (f *File) releaseOwner() {
	if f.ownerRefs.Add(-1) == 0 {
		_ = f.r.Close()
		if f.obsolete.Load() {
			_ = os.Remove(filepath.Join(f.dir, f.meta.Name))
		}
	}
}

// Version 是某一时刻的完整文件集合（不可变）。
// snapRefs 统计正在使用该版本的读快照数，外加“当前指针”一个所有权。
type Version struct {
	levels   [][]*File
	snapRefs atomic.Int64
}

func (v *Version) retainSnap() { v.snapRefs.Add(1) }

func (v *Version) releaseSnap() {
	if v.snapRefs.Add(-1) == 0 {
		for _, lvl := range v.levels {
			for _, f := range lvl {
				f.releaseOwner()
			}
		}
	}
}

// allFiles 返回版本内全部文件（按层、层内顺序）。
func (v *Version) allFiles() []*File {
	var out []*File
	for _, lvl := range v.levels {
		out = append(out, lvl...)
	}
	return out
}

// loadManifest 读取清单；不存在时返回空清单。
func loadManifest(path string) (*manifestData, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return &manifestData{FormatVersion: 1}, nil
		}
		return nil, err
	}
	var md manifestData
	if err := json.Unmarshal(raw, &md); err != nil {
		return nil, err
	}
	if md.FormatVersion != 1 {
		return nil, ErrCorruptManifest
	}
	return &md, nil
}

// persistManifest 原子写清单：tmp + fsync + rename + 目录 fsync。
func (s *Store) persistManifest() error {
	s.manifestMu.Lock()
	defer s.manifestMu.Unlock()

	v := s.cur.Load()
	md := manifestData{FormatVersion: 1, NextFID: s.nextFID}
	if v != nil {
		for li, lvl := range v.levels {
			for _, f := range lvl {
				m := f.meta
				m.Level = li
				md.Files = append(md.Files, m)
			}
		}
	}
	// 固定按 FID 排序，便于人工核对与跨运行对比。
	sort.Slice(md.Files, func(i, j int) bool { return md.Files[i].FID < md.Files[j].FID })

	data, err := json.MarshalIndent(&md, "", "  ")
	if err != nil {
		return err
	}
	tmp := s.manifestPath + ".tmp"
	if err := os.WriteFile(tmp, data, 0o644); err != nil {
		return err
	}
	if err := syncFile(tmp); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	if err := os.Rename(tmp, s.manifestPath); err != nil {
		return err
	}
	return syncDir(s.opt.Dir)
}

func syncFile(path string) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	return f.Sync()
}

func syncDir(dir string) error {
	f, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer f.Close()
	return f.Sync()
}
