package tinylfu

import (
	"testing"
)

// BenchmarkZipf 测偏斜负载下的稳态吞吐与每访问分配。
func BenchmarkZipf(b *testing.B) {
	disk := buildDisk(10000, 1024)
	seq := ZipfKeys(b.N, 800, 10000, 7)
	c, err := New(Config{MaxBytes: 8 * 1024 * 1024, SketchSize: 8192, Seed: 7})
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		Access(c, disk, seq[i%len(seq)])
	}
}

// TestRegression_AgainstPlainLRU 对照题面的失效场景：一次性扫描洪流冲刷后
// 回访热键。朴素 LRU 的热键被冲掉、命中率逐段下滑；W-TinyLFU 的热键
// 被频率准入与受保护级保留，命中率保持稳态。
func TestRegression_AgainstPlainLRU(t *testing.T) {
	const (
		hot     = 400
		univ    = 8000
		valSize = 2048
		seg     = 20000
	)
	diskLRU := buildDisk(univ+40000, valSize)
	diskTLF := buildDisk(univ+40000, valSize)
	// 容量只有热键集的一半：两个缓存都装不下全部热键，扫描冲刷后
	// 「保住了哪些高频热键」直接决定回访命中率。
	capEntries := hot / 2
	capBytes := int64(capEntries * (valSize + 48))

	lru := NewPlainLRU(capEntries, valSize)
	tlf, _ := New(Config{MaxBytes: capBytes, SketchSize: 8192, Seed: 4})

	lruRates, tlfRates := make([]float64, 4), make([]float64, 4)
	const probe = 400 // 扫描结束后只统计前 probe 次回访：衡量恢复延迟
	for s := 0; s < 4; s++ {
		// 每段：先偏斜热键访问预热，再插入一段永不重复的大规模一次性扫描
		// （扫描量约为缓存容量的 10 倍，足以把朴素 LRU 完全冲刷一遍），
		// 最后对热键做前 probe 次回访，统计这段冷启动窗口的命中率。
		warm := ZipfKeys(seg, hot, univ, uint32(31+s))
		scan := ScanKeys(univ+s*8000, univ+s*8000+7999, 0, 1)
		recall := ZipfKeys(probe*4, hot, hot, uint32(71+s))[:probe]

		for _, k := range append(append([]string{}, warm...), scan...) {
			if _, ok := lru.Get(k); !ok {
				if v, err := diskLRU.Read(k); err == nil {
					lru.Put(k, v)
				}
			}
			Access(tlf, diskTLF, k)
		}

		lh, lm, th, tm := 0, 0, 0, 0
		for _, k := range recall {
			if _, ok := lru.Get(k); ok {
				lh++
			} else {
				lm++
				if v, err := diskLRU.Read(k); err == nil {
					lru.Put(k, v)
				}
			}
			if _, hit := Access(tlf, diskTLF, k); hit {
				th++
			} else {
				tm++
			}
		}
		lruRates[s] = float64(lh) / float64(lh+lm)
		tlfRates[s] = float64(th) / float64(th+tm)
	}
	// 对照意义：扫描洪流后的冷启动回访窗口里，W-TinyLFU 的热键命中率
	// 显著高于被冲刷过的朴素 LRU，且各段保持稳态。
	if tlfRates[3] < tlfRates[1]-0.05 {
		t.Fatalf("W-TinyLFU 回访命中率持续下滑：%v", tlfRates)
	}
	t.Logf("扫描后前 %d 次热键回访命中率 — 朴素 LRU：%v", probe, lruRates)
	t.Logf("扫描后前 %d 次热键回访命中率 — W-TinyLFU：%v", probe, tlfRates)
	if tlfRates[3] <= lruRates[3] {
		t.Fatalf("一次性扫描后 W-TinyLFU 热键回访应优于朴素 LRU：%.3f vs %.3f",
			tlfRates[3], lruRates[3])
	}
}
