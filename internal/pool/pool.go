// Package pool 复用缓冲区并限制总占用。
package pool

import "gokv/internal/model"

// Pool 是定长对象池。
type Pool struct {
	size  int
	max   int
	free  [][]byte
	inUse int
}

// New 建池，size 为单块大小，max 为最多块数。
func New(size, max int) (*Pool, error) {
	if size <= 0 || max <= 0 {
		return nil, model.ErrBadOption
	}
	return &Pool{size: size, max: max}, nil
}

// Get 取一块，超过上限返回 ErrFull。
func (p *Pool) Get() ([]byte, error) {
	if n := len(p.free); n > 0 {
		b := p.free[n-1]
		p.free = p.free[:n-1]
		p.inUse++
		return b, nil
	}
	if p.inUse >= p.max {
		return nil, model.ErrFull
	}
	p.inUse++
	return make([]byte, p.size), nil
}

// Put 归还一块，多余的直接丢弃。
func (p *Pool) Put(b []byte) {
	if len(b) != p.size {
		return
	}
	if p.inUse > 0 {
		p.inUse--
	}
	if len(p.free) < p.max {
		p.free = append(p.free, b[:p.size])
	}
}

// InUse 返回在用块数。
func (p *Pool) InUse() int { return p.inUse }
