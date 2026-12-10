// Package lockfile 做多实例互斥。
package lockfile

import "gokv/internal/model"

// Lock 是锁记录。
type Lock struct {
	Owner string
	Seq   int
}

// Table 管锁。
type Table struct {
	held map[string]Lock
}

// New 建表。
func New() *Table { return &Table{held: map[string]Lock{}} }

// Acquire 申请锁，已被他人持有返回 false。
func (t *Table) Acquire(path, owner string, seq int) (bool, error) {
	if path == "" || owner == "" || seq <= 0 {
		return false, model.ErrBadOption
	}
	if l, ok := t.held[path]; ok && l.Owner != owner {
		return false, nil
	}
	t.held[path] = Lock{Owner: owner, Seq: seq}
	return true, nil
}

// Release 释放，只有持有者能释放。
func (t *Table) Release(path, owner string) error {
	l, ok := t.held[path]
	if !ok {
		return model.ErrNotFound
	}
	if l.Owner != owner {
		return model.ErrBadOption
	}
	delete(t.held, path)
	return nil
}

// Holder 返回持有者。
func (t *Table) Holder(path string) (string, bool) {
	l, ok := t.held[path]
	return l.Owner, ok
}
