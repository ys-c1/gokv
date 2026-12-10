package index

import (
	"fmt"
	"math/rand"
	"runtime"
	"sort"
	"testing"
	"time"
)

// skewQuery 模拟极不均匀访问：80% 请求落在最热的 2% 键上，其余均匀。
func skewQuery(entries []Entry, rng *rand.Rand) string {
	if rng.Float64() < 0.8 {
		hot := len(entries) / 50
		if hot < 1 {
			hot = 1
		}
		return entries[rng.Intn(hot)].Key
	}
	return entries[rng.Intn(len(entries))].Key
}

func percentileDuration(d []time.Duration, p float64) time.Duration {
	if len(d) == 0 {
		return 0
	}
	sort.Slice(d, func(i, j int) bool { return d[i] < d[j] })
	idx := int(float64(len(d)-1) * p)
	return d[idx]
}

// TestSkewAccessLongRunNoDegradation 在键分布与访问分布都极不均匀的
// 边界下连续跑 5 轮、每轮 5 万次定位，要求块数始终 ≤3、p99 始终 ≤6ms，
// 且后一轮 p99 相对第一轮没有量级退化。
func TestSkewAccessLongRunNoDegradation(t *testing.T) {
	entries := makeSkewedEntries(90000, 777)
	tree, err := BuildTree(entries, BuildOptions{BlockSize: DefaultBlockSize})
	if err != nil {
		t.Fatal(err)
	}
	defer tree.Close()
	if h := tree.Height(); h > 3 {
		t.Fatalf("初始树高 %d > 3", h)
	}

	const rounds, perRound = 5, 50000
	var firstP99 time.Duration
	for round := 0; round < rounds; round++ {
		rng := rand.New(rand.NewSource(int64(1000 + round)))
		durs := make([]time.Duration, 0, perRound)
		maxBlocks := 0
		for i := 0; i < perRound; i++ {
			q := skewQuery(entries, rng)
			start := time.Now()
			_, ok, info, err := tree.FindDetailed(q)
			durs = append(durs, time.Since(start))
			if err != nil {
				t.Fatal(err)
			}
			if !ok {
				t.Fatalf("热点键 %q 应命中", q)
			}
			if info.Blocks > maxBlocks {
				maxBlocks = info.Blocks
			}
		}
		p50 := percentileDuration(durs, 0.50)
		p99 := percentileDuration(durs, 0.99)
		p999 := percentileDuration(durs, 0.999)
		sort.Slice(durs, func(i, j int) bool { return durs[i] < durs[j] })
		maxD := durs[len(durs)-1]
		cacheN, cacheB := tree.CacheStats()
		t.Logf("round %d: p50=%v p99=%v p999=%v max=%v maxBlocks=%d cache=%d/%dB",
			round, p50, p99, p999, maxD, maxBlocks, cacheN, cacheB)
		if maxBlocks > 3 {
			t.Fatalf("round %d 最大块数 %d > 3", round, maxBlocks)
		}
		if p99 > 6*time.Millisecond {
			t.Fatalf("round %d p99=%v 超过 6ms", round, p99)
		}
		if round == 0 {
			firstP99 = p99
		} else if firstP99 > 0 && p99 > firstP99*4+2*time.Millisecond {
			t.Fatalf("长期运行 p99 退化: 首轮 %v -> 第 %d 轮 %v", firstP99, round, p99)
		}
	}
	snap := tree.Stats()
	t.Logf("累计定位 %d, StoreReads=%d, CacheHits=%d CacheMisses=%d, MaxBlocks=%d",
		snap.Lookups, snap.StoreReads, snap.CacheHits, snap.CacheMisses, snap.MaxBlocks)
}

// TestSkewGrowingIndexMemoryBounded 模拟长期写入：同一 Index 分簇追加
// 90000 个极不均匀键并多次密封/换代数，要求常驻内存始终远低于 128MB，
// 且换代不累积旧块。
func TestSkewGrowingIndexMemoryBounded(t *testing.T) {
	ix := NewIndex(IndexOptions{AutoSealEntries: 16384, CacheBytes: DefaultCacheBytes})
	const perCluster = 30000
	off := int64(0)
	addSeg := func(key string) {
		t.Helper()
		if err := ix.Add(key, off*64); err != nil {
			t.Fatalf("add %q: %v", key, err)
		}
		off++
	}
	for c := 0; c < 3; c++ {
		cc := fmt.Sprintf("%02d", c)
		rng := rand.New(rand.NewSource(int64(c + 9)))
		// 每个簇内按字典序连续写出三段：80% 稠密热点短键、7% 长尾键、13% 温键
		// （前缀字典序 hot < tail < warm，段顺序必须与之相同才能保证全局递增）。
		for i := 0; i < 24000; i++ {
			addSeg(fmt.Sprintf("run-c%s-hot-%08d", cc, i))
		}
		for i := 0; i < 2000; i++ {
			addSeg(fmt.Sprintf("run-c%s-tail-%010d-%06x", cc, i, rng.Uint64()%1<<24))
		}
		for i := 0; i < 4000; i++ {
			addSeg(fmt.Sprintf("run-c%s-warm-%07d", cc, i))
		}
		if err := ix.Seal(); err != nil {
			t.Fatal(err)
		}
		runtime.GC()
		mem := ix.ResidentBytes()
		t.Logf("cluster %d 后: Len=%d Sealed=%d Resident=%.2fMB",
			c, ix.Len(), ix.Sealed(), float64(mem)/1024/1024)
		if mem > 128<<20 {
			t.Fatalf("索引常驻 %d 字节超过 128MB", mem)
		}
		if mem > 64<<20 {
			t.Fatalf("90k 偏斜键常驻 %.2fMB，超出紧凑设计预期 64MB", float64(mem)/1024/1024)
		}
	}
	if ix.Len() != 90000 {
		t.Fatalf("Len=%d want 90000", ix.Len())
	}
	// 密封后抽样定位并核对块上限与命中。
	rng := rand.New(rand.NewSource(5))
	for i := 0; i < 3000; i++ {
		q := fmt.Sprintf("run-c%02d-hot-%08d", rng.Intn(3), rng.Intn(24000))
		_, ok, info, err := ix.FindDetailed(q)
		if err != nil {
			t.Fatal(err)
		}
		if !ok {
			t.Fatalf("热点键 %q 应存在", q)
		}
		if info.Blocks > 3 {
			t.Fatalf("增长索引块数 %d > 3", info.Blocks)
		}
	}
	snap := ix.Stats()
	if snap.Lookups != 3000 {
		t.Fatalf("定位计数 %d want 3000", snap.Lookups)
	}
}

// TestMemoryAccounting90kBelowBudget 直接校验 90k 条目的常驻计量与 RSS 级预算。
func TestMemoryAccounting90kBelowBudget(t *testing.T) {
	entries := makeSkewedEntries(90000, 123)
	tree, err := BuildTree(entries, BuildOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer tree.Close()
	runtime.GC()
	mem := tree.ResidentBytes()
	t.Logf("BlockTree.ResidentBytes=%d (%.2fMB), Height=%d", mem, float64(mem)/1024/1024, tree.Height())
	if mem >= 128<<20 {
		t.Fatalf("常驻 %d >= 128MB 预算", mem)
	}
	if mem > 32<<20 {
		t.Fatalf("紧凑索引常驻 %.2fMB 超过预期 32MB", float64(mem)/1024/1024)
	}
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	t.Logf("进程 HeapAlloc=%.2fMB Sys=%.2fMB", float64(ms.HeapAlloc)/1024/1024, float64(ms.Sys)/1024/1024)
}
