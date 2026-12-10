// Package writebatch 做批量写的原子提交。
//
// 设计约束（对应线上事故：500 条批次含 1 条空键，499 条被部分提交且重试后全部重复）：
//   - 原子性：先整批校验，任何一条非法则整批不生效，不存在部分提交；
//   - 幂等性：批次携带 ID，已提交的 ID 再去重窗口内重试返回 0 条新写入，
//     重复写入恒为 0；
//   - 一致性：提交在单把写锁内整体生效，读者只见到全有或全无；
//   - 有界：单批上限 500 条，去重窗口固定容量，长期运行不膨胀。
package writebatch

import (
	"sync"
	"sync/atomic"

	"gokv/internal/model"
)

// MaxBatch 是单批最大条数，边界为 500。
const MaxBatch = 500

// dedupCap 是已提交批次 ID 的去重窗口容量，超出后按先进先出淘汰。
const dedupCap = 4096

// Op 是一次写操作。
type Op struct {
	Key   string
	Value []byte
	Del   bool
}

// Batch 收集写操作，提交时整体生效。id 非空时提交幂等：
// 重试必须携带相同的 id，重复提交不会产生重复写入。
type Batch struct {
	id  string
	ops []Op
}

// NewBatch 创建带幂等 ID 的批次。
func NewBatch(id string) *Batch { return &Batch{id: id} }

// ID 返回批次的幂等 ID。
func (b *Batch) ID() string { return b.id }

// Put 追加写。空键立即报错且不入批；Commit 仍会整批复检，
// 作为任何入批路径的最终原子闸门。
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

// validate 整批预检：任何一条非法，整批不生效。
func (b *Batch) validate() error {
	if len(b.ops) == 0 {
		return model.ErrBadOption
	}
	if len(b.ops) > MaxBatch {
		return model.ErrFull
	}
	for _, o := range b.ops {
		if o.Key == "" {
			return model.ErrBadOption
		}
	}
	return nil
}

// Commit 把整批应用到目标 map。先校验后应用，有非法项时 dst 原样不动；
// 单线程使用，应用阶段不再失败，因此不存在部分提交。
func (b *Batch) Commit(dst map[string][]byte) (int, error) {
	if err := b.validate(); err != nil {
		return 0, err
	}
	for _, o := range b.ops {
		if o.Del {
			delete(dst, o.Key)
		} else {
			dst[o.Key] = o.Value
		}
	}
	n := len(b.ops)
	b.ops = nil
	return n, nil
}

// Len 返回待提交条数。
func (b *Batch) Len() int { return len(b.ops) }

// Stats 是提交的累计计数，并发下精确。
type Stats struct {
	Commits    int64 // 成功提交的批次数
	Applied    int64 // 实际生效的操作条数
	Duplicates int64 // 被去重的重复提交次数（写入 0 条）
	Rejected   int64 // 校验失败整批拒绝的次数
}

// Store 是并发安全的键值存储，提交原子、幂等，读一致。
type Store struct {
	mu    sync.RWMutex
	data  map[string][]byte
	seen  map[string]struct{} // 去重窗口：已提交批次 ID
	order []string            // ID 的先进先出顺序，用于窗口淘汰

	commits    atomic.Int64
	applied    atomic.Int64
	duplicates atomic.Int64
	rejected   atomic.Int64
}

// NewStore 创建空存储。
func NewStore() *Store {
	return &Store{data: map[string][]byte{}, seen: map[string]struct{}{}}
}

// Commit 原子提交整批：任一非法项则整批不生效；批次 ID 已提交过时
// 返回 (0, nil)，重复写入为 0。返回实际生效的条数。
func (s *Store) Commit(b *Batch) (int, error) {
	if b == nil {
		s.rejected.Add(1)
		return 0, model.ErrBadOption
	}
	if err := b.validate(); err != nil {
		s.rejected.Add(1)
		return 0, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if b.id != "" {
		if _, ok := s.seen[b.id]; ok {
			s.duplicates.Add(1)
			return 0, nil
		}
	}
	for _, o := range b.ops {
		if o.Del {
			delete(s.data, o.Key)
		} else {
			s.data[o.Key] = o.Value
		}
	}
	if b.id != "" {
		s.seen[b.id] = struct{}{}
		s.order = append(s.order, b.id)
		if len(s.order) > dedupCap {
			delete(s.seen, s.order[0])
			s.order = s.order[1:]
		}
	}
	s.commits.Add(1)
	s.applied.Add(int64(len(b.ops)))
	return len(b.ops), nil
}

// Get 读取键值。读在写锁外进行，见到的是某次提交的整体结果。
func (s *Store) Get(key string) ([]byte, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	v, ok := s.data[key]
	return append([]byte(nil), v...), ok
}

// Len 返回当前键数。
func (s *Store) Len() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.data)
}

// Stats 返回累计计数的快照。
func (s *Store) Stats() Stats {
	return Stats{
		Commits:    s.commits.Load(),
		Applied:    s.applied.Load(),
		Duplicates: s.duplicates.Load(),
		Rejected:   s.rejected.Load(),
	}
}
