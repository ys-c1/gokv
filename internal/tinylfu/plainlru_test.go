package tinylfu

import "container/list"

// plainLRU 是按条数定容的朴素 LRU，作为回归对照（等价于 internal/cache 的实现），
// 不按字节计容、无频率准入，扫描流量会直接冲掉热键。
type plainLRU struct {
	cap     int
	valSize int
	ll      *list.List
	items   map[string]*list.Element
	hits    int
	misses  int
}

type plainEntry struct {
	key string
	val []byte
}

// NewPlainLRU 建对照缓存，cap 为条目数。
func NewPlainLRU(cap, valSize int) *plainLRU {
	if cap < 1 {
		cap = 1
	}
	return &plainLRU{cap: cap, valSize: valSize, ll: list.New(), items: map[string]*list.Element{}}
}

func (p *plainLRU) Get(key string) ([]byte, bool) {
	if e, ok := p.items[key]; ok {
		p.ll.MoveToFront(e)
		p.hits++
		return e.Value.(*plainEntry).val, true
	}
	p.misses++
	return nil, false
}

func (p *plainLRU) Put(key string, val []byte) {
	if e, ok := p.items[key]; ok {
		e.Value.(*plainEntry).val = append([]byte(nil), val...)
		p.ll.MoveToFront(e)
		return
	}
	e := p.ll.PushFront(&plainEntry{key: key, val: append([]byte(nil), val...)})
	p.items[key] = e
	for p.ll.Len() > p.cap {
		last := p.ll.Back()
		p.ll.Remove(last)
		delete(p.items, last.Value.(*plainEntry).key)
	}
}
