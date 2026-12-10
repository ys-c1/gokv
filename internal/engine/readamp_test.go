package engine

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"gokv/internal/sstable"
)

// TestNaiveReadAmplificationReproduction 复现题面第一症状的根因：
// 基线 internal/sstable.Reader 每次 Open 都 os.ReadFile 全量读入并解析；
// 事故形态下一次点查要逐层、逐文件重新 Open 全部 8 层。这里用朴素格式
// 构造 L1..L7 各 2 个文件、键空间按层连续切分的布局，对位于最深 L7 的
// 键走一遍朴素路径，记录每次点查的全量读字节与耗时；再与本引擎 v2
// （元数据常驻 + 布隆/块索引 + 单块 pread + LRU）同键对照。
//
// 计时只做记录与宽松门限（引擎均值必须在题面 12ms 内），不做易受共享
// 机器调度影响的严格倍数断言；根因对照的数值在 -v 日志中可供验收审阅。
func TestNaiveReadAmplificationReproduction(t *testing.T) {
	const keys = 3200
	const vb = 64
	per := keys / 7
	target := 6*per + per/2 // 落在 L7 区间 [6per, keys)

	// ---- 朴素布局：基线整文件格式，8 层（L1..L7）每层 2 文件 ----
	naiveDir := t.TempDir()
	var naiveBytes int64
	for l := 1; l <= 7; l++ {
		start := (l - 1) * per
		end := l * per
		if l == 7 {
			end = keys
		}
		for f := 0; f < 2; f++ {
			fs := start + (end-start)*f/2
			fe := start + (end-start)*(f+1)/2
			path := filepath.Join(naiveDir, fmt.Sprintf("naive-L%d-%d.sst", l, f))
			w := sstable.NewWriter(path)
			for n := fs; n < fe; n++ {
				if err := w.Add(KeyOf(n), CanonicalValue(n, vb)); err != nil {
					t.Fatal(err)
				}
			}
			if err := w.Finish(); err != nil {
				t.Fatal(err)
			}
			st, err := os.Stat(path)
			if err != nil {
				t.Fatal(err)
			}
			naiveBytes += st.Size()
		}
	}

	naiveGet := func() {
		found := false
		for l := 1; l <= 7 && !found; l++ {
			for f := 0; f < 2; f++ {
				path := filepath.Join(naiveDir, fmt.Sprintf("naive-L%d-%d.sst", l, f))
				r, err := sstable.Open(path) // 每次都全量 ReadFile + 解析
				if err != nil {
					t.Fatal(err)
				}
				v, err := r.Get(KeyOf(target))
				if err == nil {
					if !CheckValue(target, v, vb) {
						t.Fatal("朴素路径读回值校验失败")
					}
					found = true
					break
				}
			}
		}
		if !found {
			t.Fatal("朴素路径未找到 L7 目标键")
		}
	}

	const rounds = 20
	naiveGet() // 预热
	t0 := time.Now()
	for i := 0; i < rounds; i++ {
		naiveGet()
	}
	naivePerQuery := time.Since(t0) / rounds
	t.Logf("朴素 8 层路径：单个 L7 键每次点查重新全量读取 %.1f KB（14 个文件），%d 轮均值 %v",
		float64(naiveBytes)/1024, rounds, naivePerQuery)
	if naiveBytes < 100*1024 {
		t.Fatalf("种子总字节 %d 过小，无法体现读放大", naiveBytes)
	}

	// ---- 修复路径：本引擎 v2 八层布局，同键对照 ----
	engDir := t.TempDir()
	o := DefaultOptions(engDir)
	o.Background = false
	o.SyncWrites = false
	o.LevelBaseBytes = 1 << 30 // 不让后台整理改动种子布局
	if err := SeedDepth8(engDir, o, keys, vb, 2); err != nil {
		t.Fatal(err)
	}
	db, err := Open(engDir, o)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Get(KeyOf(target)); err != nil { // 预热/建缓存
		t.Fatal(err)
	}
	t0 = time.Now()
	for i := 0; i < rounds; i++ {
		v, gerr := db.Get(KeyOf(target))
		if gerr != nil {
			t.Fatal(gerr)
		}
		if !CheckValue(target, v, vb) {
			t.Fatal("引擎路径读回值校验失败")
		}
	}
	engPerQuery := time.Since(t0) / rounds
	hits, misses, _, cacheUsed := db.Cache().Stats()
	t.Logf("引擎 v2 路径：同 L7 键 %d 轮均值 %v；块缓存 hits=%d misses=%d used=%dKB",
		rounds, engPerQuery, hits, misses, cacheUsed/1024)
	if engPerQuery > 12*time.Millisecond {
		t.Fatalf("引擎 8 层点查均值 %v 超过题面 12ms", engPerQuery)
	}
}
