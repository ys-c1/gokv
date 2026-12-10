package index

import (
	"fmt"
	"math/rand"
	"sort"
	"testing"
)

// makeSkewedEntries 生成 n 个严格递增、键长不一、分布极不均匀的索引项：
// 75% 集中在短前缀稠密区间，20% 在中等前缀，5% 在长键稀疏尾部。
func makeSkewedEntries(n int, seed int64) []Entry {
	rng := rand.New(rand.NewSource(seed))
	na := n * 75 / 100
	nb := n * 20 / 100
	nc := n - na - nb
	e := make([]Entry, 0, n)
	for i := 0; i < na; i++ {
		e = append(e, Entry{Key: fmt.Sprintf("a-hot-%08d", i), Offset: int64(i * 64)})
	}
	for i := 0; i < nb; i++ {
		e = append(e, Entry{Key: fmt.Sprintf("m-warm-%07d", i), Offset: int64((na + i) * 64)})
	}
	for i := 0; i < nc; i++ {
		e = append(e, Entry{
			Key:    fmt.Sprintf("z-long-tail-%012d-%06x-%04d", i, rng.Uint64()%1<<32, rng.Intn(10000)),
			Offset: int64((na + nb + i) * 64),
		})
	}
	return e
}

// makeHeavyEntries 生成键长 24~48 的有序条目，压满页扇出。
func makeHeavyEntries(n int, seed int64) []Entry {
	rng := rand.New(rand.NewSource(seed))
	e := make([]Entry, n)
	for i := 0; i < n; i++ {
		tail := rng.Intn(20)
		key := fmt.Sprintf("user:%010d:tenant-%04d:payload-%0*d", i, rng.Intn(1000), tail, rng.Int63())
		e[i] = Entry{Key: key, Offset: int64(i * 4096)}
	}
	sort.Slice(e, func(i, j int) bool { return e[i].Key < e[j].Key })
	// 排序后 Offset 不再连续，但仍是合法的“数据块偏移”；去重保险。
	return e
}

func assertFindMatchesFlat(t *testing.T, tree *BlockTree, flat *FlatIndex, queries []string) {
	t.Helper()
	for _, q := range queries {
		got, ok := tree.Find(q)
		want, wok := flat.Find(q)
		if ok != wok {
			t.Fatalf("Find(%q) ok=%v want %v", q, ok, wok)
		}
		if ok && (got.Key != want.Key || got.Offset != want.Offset) {
			t.Fatalf("Find(%q)=%+v want %+v", q, got, want)
		}
		_, _, info, err := tree.FindDetailed(q)
		if err != nil {
			t.Fatalf("FindDetailed(%q) err=%v", q, err)
		}
		if info.Blocks != tree.Height() {
			t.Fatalf("FindDetailed(%q) Blocks=%d != Height=%d", q, info.Blocks, tree.Height())
		}
	}
}

func TestBlockTreeCorrectnessRandom(t *testing.T) {
	entries := makeSkewedEntries(3000, 42)
	flat := &FlatIndex{}
	for _, e := range entries {
		if err := flat.Add(e.Key, e.Offset); err != nil {
			t.Fatal(err)
		}
	}
	queries := make([]string, 0, 4000)
	rng := rand.New(rand.NewSource(7))
	for _, e := range entries {
		queries = append(queries, e.Key) // 精确键
	}
	for i := 0; i < 2000; i++ {
		// 随机键：可能命中、落在间隙、超出范围。
		queries = append(queries, fmt.Sprintf("q-%08d", rng.Intn(6000)))
	}
	queries = append(queries, "", "0", "zzzz-not-exist")

	for _, bs := range []int{128, 256, DefaultBlockSize} {
		tree, err := BuildTree(entries, BuildOptions{BlockSize: bs, CacheBytes: -1})
		if err != nil {
			t.Fatalf("BlockSize=%d BuildTree: %v", bs, err)
		}
		if tree.Height() < 1 {
			t.Fatalf("BlockSize=%d 高度异常", bs)
		}
		assertFindMatchesFlat(t, tree, flat, queries)
		if err := tree.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

func TestBlockTree90kBlockBound(t *testing.T) {
	entries := makeSkewedEntries(90000, 20261211)
	tree, err := BuildTree(entries, BuildOptions{BlockSize: DefaultBlockSize})
	if err != nil {
		t.Fatal(err)
	}
	defer tree.Close()

	h := tree.Height()
	t.Logf("90k 偏斜键：height=%d root=%d residentBytes=%d cacheBudget=1MiB", h, tree.RootID(), tree.ResidentBytes())
	if h > 3 {
		t.Fatalf("树高 %d > 3，不满足定位读块上限", h)
	}

	flat := &FlatIndex{}
	for _, e := range entries {
		_ = flat.Add(e.Key, e.Offset)
	}
	// 混合查询：精确键、zipf 热点（由测试调用方另行压测）、间隙与越界。
	queries := make([]string, 0, 3000)
	for i := 0; i < 3000; i++ {
		queries = append(queries, entries[(i*7919)%len(entries)].Key)
	}
	queries = append(queries, "a", "zzzz", entries[0].Key, entries[len(entries)-1].Key)

	maxBlocks := 0
	for _, q := range queries {
		e, ok, info, err := tree.FindDetailed(q)
		if err != nil {
			t.Fatal(err)
		}
		want, wok := flat.Find(q)
		if ok != wok || (ok && (e.Key != want.Key || e.Offset != want.Offset)) {
			t.Fatalf("一致性失败 q=%q got=%+v/%v want=%+v/%v", q, e, ok, want, wok)
		}
		if info.Blocks > maxBlocks {
			maxBlocks = info.Blocks
		}
		if info.Blocks > 3 {
			t.Fatalf("单次定位块数 %d > 3 (q=%q)", info.Blocks, q)
		}
	}
	if maxBlocks != h {
		t.Fatalf("最大块数 %d 与树高 %d 不一致", maxBlocks, h)
	}

	snap := tree.Stats()
	if snap.Lookups != int64(len(queries)) {
		t.Fatalf("定位计数 %d != 查询数 %d", snap.Lookups, len(queries))
	}
	var histSum int64
	for _, b := range snap.BlockHist {
		histSum += b
	}
	if histSum != snap.Lookups {
		t.Fatalf("块分布求和 %d != 定位数 %d", histSum, snap.Lookups)
	}
	if snap.MaxBlocks > 3 {
		t.Fatalf("Meter MaxBlocks=%d > 3", snap.MaxBlocks)
	}
}

func TestBlockTree90kHeavyKeysHeightThree(t *testing.T) {
	entries := makeHeavyEntries(90000, 99)
	tree, err := BuildTree(entries, BuildOptions{BlockSize: DefaultBlockSize, CacheBytes: -1})
	if err != nil {
		t.Fatal(err)
	}
	defer tree.Close()
	t.Logf("90k 长键(24-48B)：height=%d", tree.Height())
	if tree.Height() > 3 {
		t.Fatalf("长键场景树高 %d > 3", tree.Height())
	}
	// 全量逐键校验前驱（含每个精确键）。
	for i, e := range entries {
		got, ok := tree.Find(e.Key)
		if !ok || got.Key != e.Key || got.Offset != e.Offset {
			t.Fatalf("第 %d 键定位错误: got=%+v ok=%v want=%+v", i, got, ok, e)
		}
	}
}

func TestBlockTreeFileStore90k(t *testing.T) {
	dir := t.TempDir()
	store, err := NewFileStore(dir+"/index.blocks", DefaultBlockSize)
	if err != nil {
		t.Fatal(err)
	}
	entries := makeSkewedEntries(90000, 5)
	tree, err := BuildTree(entries, BuildOptions{Store: store, BlockSize: DefaultBlockSize})
	if err != nil {
		_ = store.Close()
		t.Fatal(err)
	}
	defer tree.Close()
	if tree.Height() > 3 {
		t.Fatalf("文件块树高 %d > 3", tree.Height())
	}
	for _, q := range []string{entries[0].Key, entries[12345].Key, entries[89999].Key, "a-hot-00000000"} {
		e, ok, info, err := tree.FindDetailed(q)
		if err != nil {
			t.Fatal(err)
		}
		if !ok || e.Key == "" {
			t.Fatalf("文件树定位 %q 失败", q)
		}
		if info.Blocks > 3 {
			t.Fatalf("文件树块数 %d > 3", info.Blocks)
		}
	}
}

func TestBuildTreeRejectsUnsortedAndEmpty(t *testing.T) {
	if _, err := BuildTree(nil, BuildOptions{}); err == nil {
		t.Fatal("空条目应报错")
	}
	bad := []Entry{{Key: "b"}, {Key: "a"}}
	if _, err := BuildTree(bad, BuildOptions{}); err == nil {
		t.Fatal("乱序应报错")
	}
	bad2 := []Entry{{Key: ""}}
	if _, err := BuildTree(bad2, BuildOptions{}); err == nil {
		t.Fatal("空键应报错")
	}
}

func TestBlockTreeColdStoreReads(t *testing.T) {
	// 禁用叶缓存：每次定位只读 1 个叶块（上层已常驻），块层数仍 ≤3。
	entries := makeSkewedEntries(90000, 11)
	tree, err := BuildTree(entries, BuildOptions{CacheBytes: -1})
	if err != nil {
		t.Fatal(err)
	}
	defer tree.Close()
	for i := 0; i < 500; i++ {
		q := entries[(i*104729)%len(entries)].Key
		_, _, info, err := tree.FindDetailed(q)
		if err != nil {
			t.Fatal(err)
		}
		if info.StoreReads != 1 {
			t.Fatalf("冷叶路径 StoreReads=%d, want 1 (q=%s)", info.StoreReads, q)
		}
		if info.CacheHits != 0 || info.CacheMisses != 1 {
			t.Fatalf("无缓存时 cache 明细不对: %+v", info)
		}
	}
	snap := tree.Stats()
	if snap.StoreReads != 500 {
		t.Fatalf("StoreReads 计数 %d want 500", snap.StoreReads)
	}
}
