package main

import (
	"math/rand"
	"sort"
)

// naiveNode 是题面退化前旧索引的一个小块。
type naiveNode struct {
	leaf    bool
	entries []Entry      // 叶块：旧形态每条胖索引项独占一个很小的块
	keys    []string     // 内部块分隔键（各子块首键）
	kids    []*naiveNode // 内部块子节点
}

// NaiveDeepIndex 模拟“索引项涨到 90000 后单次定位读 12 个块”的旧形态：
// 叶块每块只放 1 条索引项（小块 + 胖条目，对应数百 MB 常驻），
// 内部块扇出 3；上层不常驻、无缓存，每次定位逐层读块。
//
// 90000 条时叶块 90000 个，内部层按 /3 收敛：
// 30000→10000→3334→1112→371→124→42→14→5→2→1，
// 路径 = 1 个叶块 + 11 个内部块 = 恰好 12 个块。
type NaiveDeepIndex struct {
	root   *naiveNode
	height int
	blocks int64 // 分配的块（节点）总数
}

// BuildNaiveDeep 构造朴素深层索引。
func BuildNaiveDeep(entries []Entry) *NaiveDeepIndex {
	level := make([]*naiveNode, 0, len(entries))
	for _, e := range entries {
		e := e
		level = append(level, &naiveNode{leaf: true, entries: []Entry{e}})
	}
	blocks := int64(len(level))
	height := 1
	for len(level) > 1 {
		next := make([]*naiveNode, 0, (len(level)+2)/3)
		for i := 0; i < len(level); i += 3 {
			end := i + 3
			if end > len(level) {
				end = len(level)
			}
			n := &naiveNode{leaf: false}
			for j := i; j < end; j++ {
				child := level[j]
				n.keys = append(n.keys, naiveFirstKey(child))
				n.kids = append(n.kids, child)
			}
			next = append(next, n)
		}
		level = next
		blocks += int64(len(level))
		height++
	}
	return &NaiveDeepIndex{root: level[0], height: height, blocks: blocks}
}

func naiveFirstKey(n *naiveNode) string {
	if n.leaf {
		return n.entries[0].Key
	}
	return n.keys[0]
}

// Find 返回不大于 key 的前驱条目与本次经过的块数。
func (n *NaiveDeepIndex) Find(key string) (Entry, bool, int) {
	blocks := 0
	node := n.root
	for {
		blocks++
		if node.leaf {
			if node.entries[0].Key > key {
				return Entry{}, false, blocks
			}
			return node.entries[0], true, blocks
		}
		idx := sort.Search(len(node.keys), func(i int) bool { return node.keys[i] > key }) - 1
		if idx < 0 {
			idx = 0
		}
		node = node.kids[idx]
	}
}

// LatencyModelReport 是块读延迟蒙特卡洛投影。
type LatencyModelReport struct {
	Model              string  `json:"model"`
	PerBlockBaseMS     float64 `json:"per_block_base_ms"`
	PerBlockSpreadMS   float64 `json:"per_block_spread_ms"`
	McSamples          int     `json:"mc_samples"`
	LegacyBlocks       int     `json:"legacy_blocks_per_lookup"`
	LegacyP50MS        float64 `json:"legacy_modeled_p50_ms"`
	LegacyP99MS        float64 `json:"legacy_modeled_p99_ms"`
	NewColdBlocks      int     `json:"new_cold_store_reads"`
	NewColdP50MS       float64 `json:"new_cold_modeled_p50_ms"`
	NewColdP99MS       float64 `json:"new_cold_modeled_p99_ms"`
	NewWorstBlocks     int     `json:"new_worst_structural_blocks"`
	NewWorstP99MS      float64 `json:"new_worst_modeled_p99_ms"`
	Calibration        string  `json:"calibration"`
	LegacyReproduces38 bool    `json:"legacy_reproduces_prompt_38ms"`
}

// blockSumP99 用确定性种子蒙特卡洛模拟一次定位串行读取 blocks 个块的总延迟
// （每块服从标定的均匀分布），返回 p50/p99。
func blockSumP50P99(blocks, samples int, seed int64) (float64, float64) {
	rng := rand.New(rand.NewSource(seed))
	vals := make([]float64, samples)
	for i := range vals {
		sum := 0.0
		for b := 0; b < blocks; b++ {
			sum += ioLatBaseMS + rng.Float64()*ioLatSpreadMS
		}
		vals[i] = sum
	}
	sort.Float64s(vals)
	p50 := vals[int(float64(samples-1)*0.50)]
	p99 := vals[int(float64(samples-1)*0.99)]
	return p50, p99
}

func runIOModel(legacyBlocks int) LatencyModelReport {
	l50, l99 := blockSumP50P99(legacyBlocks, ioModelSamples, 38001)
	c50, c99 := blockSumP50P99(1, ioModelSamples, 38002) // 新索引上层常驻，冷路径仅 1 个叶块读设备
	_, w99 := blockSumP50P99(thresholdBlocks, ioModelSamples, 38003)
	return LatencyModelReport{
		Model:              "uniform per-block read latency [base, base+spread] ms, serial sum; Monte Carlo",
		PerBlockBaseMS:     ioLatBaseMS,
		PerBlockSpreadMS:   ioLatSpreadMS,
		McSamples:          ioModelSamples,
		LegacyBlocks:       legacyBlocks,
		LegacyP50MS:        l50,
		LegacyP99MS:        l99,
		NewColdBlocks:      1,
		NewColdP50MS:       c50,
		NewColdP99MS:       c99,
		NewWorstBlocks:     thresholdBlocks,
		NewWorstP99MS:      w99,
		Calibration:        "参数按题面观测标定：旧索引 12 块串行读 p99≈38ms；沙箱存储页缓存极快，真实延迟见 *_real 报告",
		LegacyReproduces38: l99 >= 30 && l99 <= 46,
	}
}
