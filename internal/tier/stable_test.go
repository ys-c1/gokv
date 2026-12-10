package tier

import (
	"testing"
	"time"
)

// flipFlopScores 复现事故现场：相邻两层文件数接近（25 vs 24），
// 每 25ms（40 次/秒）一次整理完成使朴素赢家翻转。
// 分数按 Files/20 折算：25 -> 1.25，24 -> 1.20，均过线且比值仅 1.04。
func flipFlopScores(tick int) []float64 {
	if tick%2 == 0 {
		return []float64{0, 1.25, 1.20, 0, 0, 0, 0, 0} // L1 略多
	}
	return []float64{0, 1.20, 1.25, 0, 0, 0, 0, 0} // L2 略多
}

// TestNaivePickReproducesOscillation 用仓库里原有的朴素 Pick 复现事故：
// 相邻两层计数接近时，argmax 选择随微小翻转每秒来回约 40 次。
func TestNaivePickReproducesOscillation(t *testing.T) {
	const ticks = 200 // 200 * 25ms = 5s
	var candidates []int
	for i := 0; i < ticks; i++ {
		var levels []Level
		if i%2 == 0 {
			levels = []Level{{Files: 0}, {Files: 25}, {Files: 24}}
		} else {
			levels = []Level{{Files: 0}, {Files: 24}, {Files: 25}}
		}
		// maxFiles=20：两层都过线，Pick 取文件数最多者。
		got, ok := Pick(levels, 20)
		if !ok {
			t.Fatalf("tick %d 应有候选", i)
		}
		candidates = append(candidates, got)
	}
	sw := NaiveSwitches(candidates)
	rate := float64(sw) / 5.0
	t.Logf("朴素 Pick：%d 次决策切换 %d 次，%.1f 次/秒", ticks, sw, rate)
	if rate < 30 {
		t.Fatalf("故障复现失败：朴素切换率 %.1f/s，应接近 40/s", rate)
	}
}

// TestStableSelectorKillsOscillation 同一翻转序列下，稳定选择器应把
// 切换压到 0（迟滞直接挡住 4%% 的分数抖动），每层决策都落在同一层。
func TestStableSelectorKillsOscillation(t *testing.T) {
	s := NewStableSelector(DefaultStableConfig())
	const step = 25 * time.Millisecond
	start := time.Unix(0, 0)
	var traces []Decision
	s.SetTrace(func(d Decision) { traces = append(traces, d) })

	chosen := -1
	for i := 0; i < 200; i++ {
		d := s.DecideAt(flipFlopScores(i), start.Add(time.Duration(i)*step))
		if i == 0 {
			chosen = d.Chosen
			if d.Reason != "first" || chosen != 1 {
				t.Fatalf("首次决策应锚定 L1， got %+v", d)
			}
			continue
		}
		if d.Chosen != chosen {
			t.Fatalf("tick %d 稳定选择漂移到 %d（reason=%s switched=%v），始终应停在 L1",
				i, d.Chosen, d.Reason, d.Switched)
		}
		if d.Switched {
			t.Fatalf("接近计数翻转不应计为切换：tick=%d d=%+v", i, d)
		}
	}
	dec, sw := s.Stats()
	if dec != 200 || sw != 0 {
		t.Fatalf("统计不对：decisions=%d switches=%d", dec, sw)
	}
	// 原因分布里应能看到 hysteresis/cooldown/stick 在起作用。
	reasons := map[string]int{}
	for _, d := range traces {
		reasons[d.Reason]++
	}
	t.Logf("稳定选择器原因分布：%v", reasons)
	if reasons["hysteresis"]+reasons["cooldown"]+reasons["stick"] < 190 {
		t.Fatalf("绝大多数决策应保持现任，实际分布 %v", reasons)
	}
}

// TestStableSelectorRateCap 强制换层场景下，两次切换的间隔不得小于
// MinSwitchGap，因此切换率有 1/MinSwitchGap 的硬上界；默认配置（500ms）
// 下即使在最激进的真实换层节奏中也满足题面 3 次/秒。
func TestStableSelectorRateCap(t *testing.T) {
	// 场景：每轮让一个新层成为最热层，现任层在被选后“完成整理”而回落到
	// 门槛附近（模拟真实 compaction 后分数下降），驱动选择器持续换层。
	run := func(gap time.Duration, total time.Duration, step time.Duration) (int, []time.Time) {
		cfg := DefaultStableConfig()
		cfg.MinSwitchGap = gap
		cfg.Margin = 1.01
		s := NewStableSelector(cfg)
		start := time.Unix(1_000_000, 0)
		var switchAt []time.Time
		s.SetTrace(func(d Decision) {
			if d.Switched {
				switchAt = append(switchAt, d.At)
			}
		})
		loads := make([]float64, 9)
		ticks := int(total / step)
		for i := 0; i < ticks; i++ {
			// 每 gap/step 拍推进一个“最热层”，并把上一个热层压回门槛。
			hot := (i / int(gap/step)) % 8
			for l := 1; l <= 8; l++ {
				if l-1 == hot {
					loads[l] = 100
				} else if loads[l] > 1 {
					loads[l] = 1.0
				}
			}
			s.DecideAt(loads, start.Add(time.Duration(i)*step))
		}
		_, sw := s.Stats()
		return int(sw), switchAt
	}

	// 自定义 100ms 间隔：结构性保证切换间隔 >= 100ms（上界 10/s）。
	sw, at := run(100*time.Millisecond, 2*time.Second, 10*time.Millisecond)
	for i := 1; i < len(at); i++ {
		if g := at[i].Sub(at[i-1]); g < 100*time.Millisecond {
			t.Fatalf("切换间隔 %v < 最小间隔 100ms", g)
		}
	}
	if rate := float64(sw) / 2.0; rate > 10+1e-9 {
		t.Fatalf("100ms 配置切换率 %.2f/s 超过配置上界 10/s", rate)
	}
	t.Logf("100ms 配置：switches=%d rate=%.2f/s", sw, float64(sw)/2.0)

	// 默认 500ms 间隔：题面硬指标 <= 3/s。
	sw2, at2 := run(500*time.Millisecond, 4*time.Second, 25*time.Millisecond)
	for i := 1; i < len(at2); i++ {
		if g := at2[i].Sub(at2[i-1]); g < 500*time.Millisecond {
			t.Fatalf("默认配置切换间隔 %v < 500ms", g)
		}
	}
	if rate := float64(sw2) / 4.0; rate > 3 {
		t.Fatalf("默认配置切换率 %.2f/s 超过题面 3/s", rate)
	}
	t.Logf("默认 500ms 配置：switches=%d rate=%.2f/s", sw2, float64(sw2)/4.0)
}

// TestStableSelectorGenuineProgress 真正的负载倾斜仍应允许换层：
// L1 先过载，L2 随后显著更热且超过去抖间隔时切换到 L2。
func TestStableSelectorGenuineProgress(t *testing.T) {
	s := NewStableSelector(DefaultStableConfig())
	at := time.Unix(0, 0)

	d := s.DecideAt([]float64{0, 2.0, 0.1}, at)
	if d.Chosen != 1 || d.Reason != "first" {
		t.Fatalf("应首先选择 L1：%+v", d)
	}
	// 200ms 后 L2 升到 3.0（超过 2.0*1.25=2.5），但仍在 500ms 冷却内 -> 保持 L1。
	at = at.Add(200 * time.Millisecond)
	d = s.DecideAt([]float64{0, 2.0, 3.0}, at)
	if d.Chosen != 1 || d.Switched || d.Reason != "cooldown" {
		t.Fatalf("冷却期内应保持 L1：%+v", d)
	}
	// 600ms 后冷却已过且迟滞满足 -> 换到 L2。
	at = at.Add(400 * time.Millisecond)
	d = s.DecideAt([]float64{0, 2.0, 3.0}, at)
	if d.Chosen != 2 || !d.Switched || d.Reason != "switch" {
		t.Fatalf("应换层到 L2：%+v", d)
	}
	if sw := s.Switches(); sw != 1 {
		t.Fatalf("切换计数应为 1， got %d", sw)
	}
	// 所有层回到目标线以下 -> idle，现任清空且不计数。
	d = s.DecideAt([]float64{0, 0.5, 0.5}, at.Add(time.Second))
	if d.Chosen != -1 || d.Switched || d.Reason != "idle" {
		t.Fatalf("无候选应 idle：%+v", d)
	}
}

func (s *StableSelector) Switches() int64 {
	_, sw := s.Stats()
	return sw
}

// TestStableSelectorRealTime 用真实时钟以 40Hz 喂翻转序列约 1.2s，
// 验证端到端节奏下切换率远低于 3/s。
func TestStableSelectorRealTime(t *testing.T) {
	if testing.Short() {
		t.Skip("跳过真实时钟节奏测试")
	}
	s := NewStableSelector(DefaultStableConfig())
	deadline := time.Now().Add(1200 * time.Millisecond)
	i := 0
	for time.Now().Before(deadline) {
		s.Decide(flipFlopScores(i))
		i++
		time.Sleep(25 * time.Millisecond)
	}
	_, sw := s.Stats()
	rate := float64(sw) / 1.2
	t.Logf("真实 40Hz 翻转 1.2s：decisions=%d switches=%d rate=%.2f/s", i, sw, rate)
	if rate > 3 {
		t.Fatalf("真实节奏切换率 %.2f/s > 3/s", rate)
	}
}
