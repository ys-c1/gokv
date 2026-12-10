// Package iterator 合并多个有序迭代器，并支持快照钉住。
package iterator

import "gokv/internal/model"

// Item 是一条键值。
type Item struct {
	Key     string
	Value   []byte
	Deleted bool
}

// Source 是有序来源。
type Source struct {
	Name  string
	Items []Item
}

// Merged 把多个来源按 key 归并，同 key 后出现的覆盖前者。
type Merged struct {
	out []Item
	pos int
}

// New 建归并结果，按 key 去重排序。
func New(srcs []Source) *Merged {
	best := map[string]Item{}
	order := []string{}
	for _, s := range srcs {
		for _, it := range s.Items {
			if _, ok := best[it.Key]; !ok {
				order = append(order, it.Key)
			}
			best[it.Key] = it
		}
	}
	m := &Merged{}
	for _, k := range order {
		it := best[k]
		if it.Deleted {
			continue
		}
		m.out = append(m.out, it)
	}
	m.sort()
	return m
}

func (m *Merged) sort() {
	for i := 1; i < len(m.out); i++ {
		for j := i; j > 0 && m.out[j].Key < m.out[j-1].Key; j-- {
			m.out[j], m.out[j-1] = m.out[j-1], m.out[j]
		}
	}
}

// Next 取下一条。
func (m *Merged) Next() (Item, bool) {
	if m.pos >= len(m.out) {
		return Item{}, false
	}
	it := m.out[m.pos]
	m.pos++
	return it, true
}

// Len 返回剩余条数。
func (m *Merged) Len() int { return len(m.out) - m.pos }

// Snapshot 记录当前位点用于回放。
func (m *Merged) Snapshot() int { return m.pos }

// Rewind 回到快照位点。
func (m *Merged) Rewind(pos int) error {
	if pos < 0 || pos > len(m.out) {
		return model.ErrBadOption
	}
	m.pos = pos
	return nil
}
