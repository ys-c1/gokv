package bloomcheck

import (
	"fmt"
	"testing"
	"time"

	"gokv/internal/bloom"
)

// TestLegacyModelReproducesIncidentBand 验证诊断模型确实复现工单量级：
// 64MiB 分配、621k 有效位、k=4、120k 键时实测 FPR 落在 5%–12% 带内。
func TestLegacyModelReproducesIncidentBand(t *testing.T) {
	l := NewLegacyFilter(LegacyAllocBytes, LegacyEffectiveBits, LegacyK)
	if l.AllocBytes() != LegacyAllocBytes {
		t.Fatalf("分配字节=%d want %d", l.AllocBytes(), LegacyAllocBytes)
	}
	const n = 120000
	keys := make([]string, n)
	for i := 0; i < n; i++ {
		keys[i] = fmt.Sprintf("user:%08d", i)
		l.Add(keys[i])
	}
	hits, rate := l.MeasureFPR("ghost:", 100000)
	formula := BloomFPRFormula(n, l.EffectiveBits(), l.K())
	t.Logf("legacy: alloc=%.0fMiB effective=%d k=%d formula=%.4f measured=%.4f hits=%d",
		float64(l.AllocBytes())/1048576, l.EffectiveBits(), l.K(), formula, rate, hits)
	if rate < 0.05 || rate > 0.12 {
		t.Fatalf("退化模型实测 FPR=%.4f 不在工单 8.4%% 的复现带 [0.05,0.12]", rate)
	}
	// 已加入键不得漏判（模型本身是布隆过滤器）。
	for i := 0; i < 1000; i++ {
		if !l.MayContain(fmt.Sprintf("user:%08d", i)) {
			t.Fatalf("退化模型漏判已插入键 %d", i)
		}
	}
}

// TestReadComparisonBlockAccounting 验证两条路径的块读记账与放大倍数。
func TestReadComparisonBlockAccounting(t *testing.T) {
	const n = 3000
	keys := make([]string, n)
	vals := make([][]byte, n)
	v := make([]byte, ValueBytes)
	for i := range v {
		v[i] = 'v'
	}
	for i := 0; i < n; i++ {
		keys[i] = fmt.Sprintf("user:%08d", i)
		vals[i] = v
	}
	table := BuildTable(keys, vals, BlockSize, ExtentBlocks)
	if len(table.Blocks) == 0 {
		t.Fatal("表没有块")
	}

	legacy := NewLegacyFilter(1<<20, LegacyEffectiveBits, LegacyK) // 读路径测试不关心 64MB 分配
	for _, k := range keys {
		legacy.Add(k)
	}
	fixed, err := bloom.NewForFPR(n, 0.005)
	if err != nil {
		t.Fatal(err)
	}
	for _, k := range keys {
		fixed.Add(k)
	}

	queries, existing := BuildQueries(n, 20000, 0.4, 42)
	lm, fm, _, _ := RunReadComparison(table, fixed, legacy, queries, existing)
	t.Logf("legacy blocks/hit=%.4f total=%d | fixed blocks/hit=%.4f total=%d ratio=%.2f",
		lm.BlocksPerTrueHit, lm.TotalBlockReads, fm.BlocksPerTrueHit, fm.TotalBlockReads,
		float64(lm.TotalBlockReads)/float64(fm.TotalBlockReads))

	// 精确索引 + 无假阴性：每个真实命中恰好 1 块。
	if fm.BlocksPerTrueHit != 1 {
		t.Fatalf("热修路径 blocks/hit=%.4f，应为 1", fm.BlocksPerTrueHit)
	}
	if fm.HitBlockReads != int64(fm.TrueHitQueries) {
		t.Fatalf("命中块读 %d 与命中查询数 %d 不一致", fm.HitBlockReads, fm.TrueHitQueries)
	}
	// 粗粒度 extent：平均每命中约 3 块。
	if lm.BlocksPerTrueHit < 2.5 {
		t.Fatalf("退化路径 blocks/hit=%.4f，未复现 3 倍放大", lm.BlocksPerTrueHit)
	}
	if fm.TotalBlockReads >= lm.TotalBlockReads {
		t.Fatal("热修路径总块读应显著少于退化路径")
	}
	// 过滤器阴性查询不计块读：固定路径的块读只来自过滤器阳性。
	if fm.TotalBlockReads != fm.HitBlockReads+fm.AbsentBlockReads {
		t.Fatalf("块读记账不平：total=%d hit=%d absent=%d",
			fm.TotalBlockReads, fm.HitBlockReads, fm.AbsentBlockReads)
	}
}

// TestFilteredKVConcurrentConsistency 在 race 下跑短并发，要求零错值/零漏键。
func TestFilteredKVConcurrentConsistency(t *testing.T) {
	res := RunConcurrency(2*time.Second, 4, 8, 64)
	t.Logf("concurrency: puts=%d reads=%d misses=%d bad=%d missing=%d errs=%d p99=%.4fms",
		res.Puts, res.Reads, res.ExpectedMisses, res.BadValues, res.MissingExisting,
		res.UnexpectedErrs, res.ReadP99MS)
	if !res.Consistent {
		t.Fatalf("并发一致性失败：%+v", res)
	}
	if res.Reads < 10000 {
		t.Fatalf("并发读次数过少：%d，场景没有真正跑起来", res.Reads)
	}
}

// TestSoakWindowStability 用缩小配置验证窗口统计与稳定性判定字段。
func TestSoakWindowStability(t *testing.T) {
	cfg := QuickConfig()
	cfg.SoakKeys = 2000
	cfg.SoakFPR = 0.005
	cfg.SoakWindows = 3
	cfg.SoakNegPerWindow = 2000
	cfg.SoakQueryPerWindow = 2000
	cfg.SoakWindowPauseMS = 0
	res := RunSoak(cfg, "test")
	if len(res.Windows) != 3 {
		t.Fatalf("窗口数=%d want 3", len(res.Windows))
	}
	if res.TotalFalseNeg != 0 {
		t.Fatalf("长跑出现 %d 次已存在键漏判", res.TotalFalseNeg)
	}
	if res.CumulativeFPR > 0.01 {
		t.Fatalf("累计 FPR=%.4f 超过 1%%", res.CumulativeFPR)
	}
	if !res.MemoryStable {
		t.Fatal("过滤器大小在窗口间发生变化")
	}
	if res.MaxWindowP99MS > 4 {
		t.Fatalf("窗口最大 p99=%.4fms 超过 4ms", res.MaxWindowP99MS)
	}
}
