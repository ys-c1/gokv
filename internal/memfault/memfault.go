// Package memfault 模拟容量耗尽时的写入行为。
package memfault

import "gokv/internal/model"

// Store 是定容存储。
type Store struct {
	limit int
	used  int
	n     int
}

// New 建存储。
func New(limit int) (*Store, error) {
	if limit <= 0 {
		return nil, model.ErrBadOption
	}
	return &Store{limit: limit}, nil
}

// Put 写入，容量不足时返回 ErrFull 且不写入。
func (s *Store) Put(size int) error {
	if size <= 0 {
		return model.ErrBadOption
	}
	if s.used+size > s.limit {
		return model.ErrFull
	}
	s.used += size
	s.n++
	return nil
}

// Used 返回已用字节；Count 返回条数。
func (s *Store) Used() int  { return s.used }
func (s *Store) Count() int { return s.n }

// Headroom 返回剩余字节。
func (s *Store) Headroom() int { return s.limit - s.used }
