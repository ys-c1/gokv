package index

import (
	"fmt"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// oracle 是测试侧的一致参照有序日志。写者持有其写锁同时更新 oracle 与 Index，
// 读者持有读锁期间完成 Find 与期望值计算，从而验证并发读写下结果一致。
type oracle struct {
	mu      sync.RWMutex
	entries []Entry
}

func (o *oracle) append(e Entry) {
	o.mu.Lock()
	o.entries = append(o.entries, e)
	o.mu.Unlock()
}

// predecessorLocked 调用方需持有 o.mu 的读锁。
func (o *oracle) predecessorLocked(key string) (Entry, bool) {
	i := sort.Search(len(o.entries), func(i int) bool { return o.entries[i].Key > key })
	if i == 0 {
		return Entry{}, false
	}
	return o.entries[i-1], true
}

func TestIndexConcurrentReadWriteConsistency(t *testing.T) {
	const baseN = 90000
	ix := NewIndex(IndexOptions{AutoSealEntries: 8192})
	o := &oracle{}

	// 预载 90k 偏斜键（经 Add，触发多次自动密封）。
	base := makeSkewedEntries(baseN, 31337)
	for _, e := range base {
		if err := ix.Add(e.Key, e.Offset); err != nil {
			t.Fatal(err)
		}
		o.append(e)
	}
	if err := ix.Seal(); err != nil {
		t.Fatal(err)
	}

	var readCalls, mismatches, writerOps, growSeq int64
	var stop atomic.Bool
	var wg sync.WaitGroup

	// 4 个写者竞争同一提交点：在 commitMu 内分配全局严格递增的键并
	// 同步更新 oracle 与 Index（对应真实系统里 WAL/flush 的串行提交）。
	// 新键前缀 zz- 大于预载集的最大前缀 z-long-，保证全局追加序成立。
	var commitMu sync.Mutex
	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func(wid int) {
			defer wg.Done()
			for !stop.Load() {
				commitMu.Lock()
				seq := atomic.AddInt64(&growSeq, 1)
				key := fmt.Sprintf("zz-grow-%012d", seq)
				e := Entry{Key: key, Offset: int64(baseN + seq)}
				o.mu.Lock()
				o.entries = append(o.entries, e)
				if err := ix.Add(e.Key, e.Offset); err != nil {
					o.mu.Unlock()
					commitMu.Unlock()
					t.Errorf("并发 Add 失败: %v", err)
					return
				}
				o.mu.Unlock()
				atomic.AddInt64(&writerOps, 1)
				commitMu.Unlock()
			}
		}(w)
	}

	// 16 个读者：查询静态集 + 增长键 + 随机/越界键，逐条与 oracle 比对。
	for r := 0; r < 16; r++ {
		wg.Add(1)
		go func(rid int) {
			defer wg.Done()
			local := 0
			for !stop.Load() {
				var q string
				switch local % 5 {
				case 0:
					q = base[(local*131+rid*17)%baseN].Key
				case 1:
					q = fmt.Sprintf("zz-grow-%012d", int64((local*13)%5000)) // 部分已写入，校验前驱一致
				case 2:
					q = fmt.Sprintf("a-hot-%08d", (local*97)%(baseN*3/4))
				case 3:
					q = fmt.Sprintf("missing-%08d", local*7919)
				default:
					q = base[(local*104729)%baseN].Key
				}
				local++
				atomic.AddInt64(&readCalls, 1)

				o.mu.RLock()
				got, ok := ix.Find(q)
				want, wok := o.predecessorLocked(q)
				o.mu.RUnlock()

				if ok != wok || (ok && (got.Key != want.Key || got.Offset != want.Offset)) {
					atomic.AddInt64(&mismatches, 1)
					if mismatches <= 5 {
						t.Errorf("一致性不一致 q=%q got=%+v/%v want=%+v/%v", q, got, ok, want, wok)
					}
				}
			}
		}(r)
	}

	time.Sleep(1500 * time.Millisecond)
	stop.Store(true)
	wg.Wait()

	if mismatches != 0 {
		t.Fatalf("并发读写出现 %d 次不一致", mismatches)
	}
	if readCalls < 10000 {
		t.Fatalf("读者活动过少: %d 次", readCalls)
	}
	t.Logf("并发阶段: 读 %d 次, 写 %d 次, 不一致 0", readCalls, writerOps)

	// 停写后密封，做全量精确校验，并核对定位计数。
	if err := ix.Seal(); err != nil {
		t.Fatal(err)
	}
	o.mu.RLock()
	all := append([]Entry(nil), o.entries...)
	o.mu.RUnlock()
	for i, e := range all {
		got, ok := ix.Find(e.Key)
		if !ok || got.Key != e.Key || got.Offset != e.Offset {
			t.Fatalf("终态全量校验第 %d 键失败: got=%+v ok=%v want=%+v", i, got, ok, e)
		}
	}
	// 上面的全量校验也走 Find；计数必须与实际调用一致。
	afterSweep := atomic.LoadInt64(&readCalls) + int64(len(all))
	if got := ix.LookupCount(); got != afterSweep {
		t.Fatalf("定位计数 %d 与实际 Find 调用 %d 不一致", got, afterSweep)
	}
	snap := ix.Stats()
	if snap.Lookups != afterSweep {
		t.Fatalf("Stats.Lookups=%d want %d", snap.Lookups, afterSweep)
	}
	t.Logf("终态条目=%d, Meter 定位=%d, 最大块数=%d", ix.Len(), snap.Lookups, snap.MaxBlocks)
	if snap.MaxBlocks > 3 {
		t.Fatalf("并发+密封后 MaxBlocks=%d > 3", snap.MaxBlocks)
	}
}

func TestBlockTreeConcurrentReadsRace(t *testing.T) {
	entries := makeSkewedEntries(90000, 808)
	tree, err := BuildTree(entries, BuildOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer tree.Close()
	flat := &FlatIndex{}
	for _, e := range entries {
		_ = flat.Add(e.Key, e.Offset)
	}

	var wg sync.WaitGroup
	var mismatches int64
	for g := 0; g < 32; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < 2000; i++ {
				q := entries[((g*1000003 + i*97) % len(entries))].Key
				got, ok := tree.Find(q)
				want, wok := flat.Find(q)
				if ok != wok || (ok && got.Key != want.Key) {
					atomic.AddInt64(&mismatches, 1)
				}
			}
		}(g)
	}
	wg.Wait()
	if mismatches != 0 {
		t.Fatalf("并发读树出现 %d 次不一致", mismatches)
	}
}
