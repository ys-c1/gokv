// Package writebatch 做批量写的原子提交。
package writebatch

import "gokv/internal/model"

// Op 是一次写操作。
type Op struct {
	Key   string
	Value []byte
	Del   bool
}

// Batch 收集写操作，提交时整体生效。
type Batch struct {
	ops []Op
}

// Put 追加写。
func (b *Batch) Put(key string, val []byte) error {
	if key == "" {
		return model.ErrBadOption
	}
	b.ops = append(b.ops, Op{Key: key, Value: append([]byte(nil), val...)})
	return nil
}

// Delete 追加删。
func (b *Batch) Delete(key string) error {
	if key == "" {
		return model.ErrBadOption
	}
	b.ops = append(b.ops, Op{Key: key, Del: true})
	return nil
}

// Commit 把整批应用到目标 map，遇到空键整批不生效。
func (b *Batch) Commit(dst map[string][]byte) (int, error) {
	if len(b.ops) == 0 {
		return 0, model.ErrBadOption
	}
	tmp := map[string][]byte{}
	for k, v := range dst {
		tmp[k] = v
	}
	n := 0
	for _, o := range b.ops {
		if o.Key == "" {
			return 0, model.ErrBadOption
		}
		if o.Del {
			delete(tmp, o.Key)
		} else {
			tmp[o.Key] = o.Value
		}
		n++
	}
	for k := range dst {
		delete(dst, k)
	}
	for k, v := range tmp {
		dst[k] = v
	}
	b.ops = nil
	return n, nil
}

// Len 返回待提交条数。
func (b *Batch) Len() int { return len(b.ops) }
