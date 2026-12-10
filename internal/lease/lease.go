// Package lease 管文件句柄租约与延迟删除。
package lease

import "gokv/internal/model"

// Lease 是一个打开的文件。
type Lease struct {
	Path  string
	Refs  int
	Zombi bool // 已请求删除，仍在被引用
}

// Table 管租约。
type Table struct {
	leases map[string]*Lease
}

// New 建表。
func New() *Table { return &Table{leases: map[string]*Lease{}} }

// Open 打开文件，返回引用数。
func (t *Table) Open(path string) int {
	if l, ok := t.leases[path]; ok {
		l.Refs++
		return l.Refs
	}
	t.leases[path] = &Lease{Path: path, Refs: 1}
	return 1
}

// Close 关闭并返回是否真正删除。
func (t *Table) Close(path string) (bool, error) {
	l, ok := t.leases[path]
	if !ok {
		return false, model.ErrNotFound
	}
	l.Refs--
	if l.Refs <= 0 {
		delete(t.leases, path)
		if l.Zombi {
			return true, nil
		}
	}
	return false, nil
}

// Remove 请求删除：无引用立即删，有引用置僵尸。
func (t *Table) Remove(path string) (bool, error) {
	l, ok := t.leases[path]
	if !ok {
		return true, nil
	}
	if l.Refs == 0 {
		delete(t.leases, path)
		return true, nil
	}
	l.Zombi = true
	return false, nil
}

// Len 返回存活租约数。
func (t *Table) Len() int { return len(t.leases) }
