// Package manifest 记录文件版本与编辑日志。
package manifest

import "gokv/internal/model"

// FileMeta 是一个数据文件。
type FileMeta struct {
	Level int
	Name  string
	Bytes int64
}

// Version 是当前文件集合。
type Version struct {
	files  []FileMeta
	seq    int
	edits  int
}

// New 建版本。
func New() *Version { return &Version{} }

// Apply 应用一条编辑：新增或删除同名文件。
func (v *Version) Apply(f FileMeta, add bool) error {
	if f.Name == "" || f.Level < 0 {
		return model.ErrBadOption
	}
	if add {
		for _, x := range v.files {
			if x.Name == f.Name {
				return model.ErrBadOption
			}
		}
		v.files = append(v.files, f)
	} else {
		found := false
		out := v.files[:0]
		for _, x := range v.files {
			if x.Name == f.Name {
				found = true
				continue
			}
			out = append(out, x)
		}
		if !found {
			return model.ErrNotFound
		}
		v.files = out
	}
	v.seq++
	v.edits++
	return nil
}

// Files 返回文件副本。
func (v *Version) Files() []FileMeta { return append([]FileMeta(nil), v.files...) }

// Seq 返回序号；Edits 返回编辑次数。
func (v *Version) Seq() int   { return v.seq }
func (v *Version) Edits() int { return v.edits }

// Recover 从编辑序列重放，遇到非法编辑返回已应用数与错误。
func Recover(edits []struct {
	File FileMeta
	Add  bool
}) (*Version, int, error) {
	v := New()
	for i, e := range edits {
		if err := v.Apply(e.File, e.Add); err != nil {
			return v, i, err
		}
	}
	return v, len(edits), nil
}
