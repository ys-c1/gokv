// Package export 导出一致性快照。
package export

import "gokv/internal/model"

// Pair 是键值对。
type Pair struct {
	Key string
	Val []byte
}

// Plan 是一次导出计划。
type Plan struct {
	Pairs []Pair
	LSN   int
}

// Build 从多个来源按 key 去重，取最后出现的值。
func Build(srcs [][]Pair, lsn int) (*Plan, error) {
	if lsn < 0 {
		return nil, model.ErrBadOption
	}
	best := map[string][]byte{}
	order := []string{}
	for _, src := range srcs {
		for _, p := range src {
			if _, ok := best[p.Key]; !ok {
				order = append(order, p.Key)
			}
			best[p.Key] = p.Val
		}
	}
	pl := &Plan{LSN: lsn}
	for _, k := range order {
		pl.Pairs = append(pl.Pairs, Pair{Key: k, Val: best[k]})
	}
	pl.sort()
	return pl, nil
}

func (p *Plan) sort() {
	for i := 1; i < len(p.Pairs); i++ {
		for j := i; j > 0 && p.Pairs[j].Key < p.Pairs[j-1].Key; j-- {
			p.Pairs[j], p.Pairs[j-1] = p.Pairs[j-1], p.Pairs[j]
		}
	}
}

// Checksum 累计键长与值长，用于导出完整性核对。
func (p *Plan) Checksum() int {
	n := 0
	for _, x := range p.Pairs {
		n += len(x.Key) + len(x.Val)
	}
	return n
}
