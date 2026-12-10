package main

import (
	"hash/fnv"
	"strconv"
	"sync"
)

// verRec 是一个版本记录。值只保留哈希与长度，内存与值大小无关。
type verRec struct {
	prev int32
	lsn  uint64
	hash uint64
	vlen uint32
	del  bool
}

type baseVer struct {
	lsn  uint64 // 0 表示从未写过
	hash uint64
	vlen uint32
	del  bool
}

// oracle 是验收侧的独立真值：按提交顺序记录每个键的版本链。
//
// 键空间是稠密的 k<9 位编号，因此用定长数组 + 追加式 arena 表示版本链。
// fold(lsn) 丢弃 lsn 之前的旧版本（保留每键在 lsn 处的最新一条作为基线），
// 因此内存只与“自上次折叠以来的写入数”有关，与总数据量无关。
type oracle struct {
	n        int
	mu       sync.Mutex
	baseline []baseVer
	head     []int32 // arena 下标，-1 表示为空
	touched  []int32 // 本代内有链的键
	arena    []verRec
	next     int32
}

func newOracle(n int) *oracle {
	o := &oracle{
		n:        n,
		baseline: make([]baseVer, n),
		head:     make([]int32, n),
	}
	for i := range o.head {
		o.head[i] = -1
	}
	return o
}

func hashVal(v []byte) uint64 {
	h := fnv.New64a()
	h.Write(v)
	return h.Sum64()
}

func keyIndex(key string) int {
	if len(key) < 2 || key[0] != 'k' {
		return -1
	}
	v, err := strconv.Atoi(key[1:])
	if err != nil {
		return -1
	}
	return v
}

// record 记录一次提交。
func (o *oracle) record(lsn uint64, key string, del bool, val []byte) {
	idx := keyIndex(key)
	if idx < 0 || idx >= o.n {
		return
	}
	v := verRec{lsn: lsn, del: del}
	if !del {
		v.hash = hashVal(val)
		v.vlen = uint32(len(val))
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.head[idx] < 0 {
		o.touched = append(o.touched, int32(idx))
	}
	v.prev = o.head[idx]
	o.arena = append(o.arena, v)
	o.head[idx] = o.next
	o.next++
}

func (o *oracle) atIdx(idx int, lsn uint64) (baseVer, bool) {
	for p := o.head[idx]; p >= 0; p = o.arena[p].prev {
		r := o.arena[p]
		if r.lsn <= lsn {
			return baseVer{lsn: r.lsn, hash: r.hash, vlen: r.vlen, del: r.del}, true
		}
	}
	b := o.baseline[idx]
	if b.lsn == 0 || b.lsn > lsn {
		return baseVer{}, false
	}
	return b, true
}

func (o *oracle) at(key string, lsn uint64) (baseVer, bool) {
	idx := keyIndex(key)
	if idx < 0 || idx >= o.n {
		return baseVer{}, false
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.atIdx(idx, lsn)
}

func (o *oracle) now(key string) (baseVer, bool) { return o.at(key, ^uint64(0)) }

func (o *oracle) countAt(lsn uint64) int {
	o.mu.Lock()
	defer o.mu.Unlock()
	n := 0
	for i := 0; i < o.n; i++ {
		if v, ok := o.atIdx(i, lsn); ok && !v.del {
			n++
		}
	}
	return n
}

// fold 丢弃早于 cut 的版本，只保留每键在 cut 处的最新版本作为基线，
// 以及 cut 之后的全部版本。必须在针对 <=cut 位点的核对完成后调用。
func (o *oracle) fold(cut uint64) {
	o.mu.Lock()
	defer o.mu.Unlock()
	old := o.arena
	na := make([]verRec, 0, len(old)/2+16)
	o.next = 0
	kept := o.touched[:0]
	for _, idx := range o.touched {
		var surv []verRec // 新->旧
		baseFound := false
		for p := o.head[idx]; p >= 0; p = old[p].prev {
			r := old[p]
			if r.lsn > cut {
				surv = append(surv, r)
				continue
			}
			if !baseFound {
				o.baseline[idx] = baseVer{lsn: r.lsn, hash: r.hash, vlen: r.vlen, del: r.del}
				baseFound = true
			}
		}
		o.head[idx] = -1
		if len(surv) == 0 {
			continue
		}
		for i := len(surv) - 1; i >= 0; i-- {
			r := surv[i]
			r.prev = o.head[idx]
			na = append(na, r)
			o.head[idx] = o.next
			o.next++
		}
		kept = append(kept, idx)
	}
	o.arena = na
	o.touched = kept
}
