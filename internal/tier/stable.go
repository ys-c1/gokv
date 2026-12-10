package tier

import (
	"sync"
	"time"
)

// StableConfig 控制带迟滞与去抖的分层选择器。
//
// 事故根因：朴素 Pick 在「相邻两层文件数接近」时，每轮都取分数最高的层；
// 一次整理完成使两层计数发生微小翻转，选择就在两层之间来回切换
// （现场观测约 40 次/秒），每次切换伴随文件集合重扫与读延迟尖刺。
//
// 稳定规则（三条同时生效）：
//   - 门槛：只有分数 >= Threshold（1 表示达到该层目标）的层才是候选；
//   - 迟滞：挑战者分数必须明显高于现任（>= Margin 倍）才允许换层，
//     计数接近的两层（如 25 vs 24）永远不会因微小差异互相抢占；
//   - 去抖：两次真正换层至少间隔 MinSwitchGap，把切换率硬性钳制在
//     1/MinSwitchGap 以内（默认 500ms => 稳态 <= 2 次/秒，低于题面 3 次/秒）。
//
// 注意：去抖只约束「选择目标的身份变化」，不约束对现任层的持续整理——
// 调用方每轮仍可对 Chosen 层执行整理，因此不会因为防抖而饿死后台合并。
type StableConfig struct {
	// MinSwitchGap 两次换层的最小时间间隔。
	MinSwitchGap time.Duration
	// Margin 换层所需的分数优势倍数（挑战者分数 / 现任分数）。
	Margin float64
	// Threshold 候选分数门槛。
	Threshold float64
}

// DefaultStableConfig 返回与题面 SLO 对齐的默认配置。
func DefaultStableConfig() StableConfig {
	return StableConfig{
		MinSwitchGap: 500 * time.Millisecond,
		Margin:       1.25,
		Threshold:    1.0,
	}
}

func (c *StableConfig) normalize() {
	if c.MinSwitchGap <= 0 {
		c.MinSwitchGap = 500 * time.Millisecond
	}
	if c.Margin <= 1 {
		c.Margin = 1.25
	}
	if c.Threshold <= 0 {
		c.Threshold = 1
	}
}

// Decision 是一次选择决策的可观测记录，供验收工具统计切换率。
type Decision struct {
	// Seq 决策序号，从 1 开始。
	Seq int64
	// At 决策时刻。
	At time.Time
	// Naive 朴素规则下分数最高的过线层；无候选时为 -1。
	Naive int
	// Chosen 稳定规则实际选择的层；本轮无工作时为 -1。
	Chosen int
	// Switched 相对上一次稳定选择是否发生换层（只有 true 才计入切换）。
	Switched bool
	// Reason 决策原因：first/stick/cooldown/hysteresis/switch/idle。
	Reason string
	// Score 被选层的分数；无选择时为 0。
	Score float64
}

// StableSelector 是有状态的稳定分层选择器，并发安全。
type StableSelector struct {
	cfg StableConfig

	mu         sync.Mutex
	incumbent  int
	lastSwitch time.Time
	decisions  int64
	switches   int64
	trace      func(Decision)
	now        func() time.Time
}

// NewStableSelector 创建选择器；cfg 零值字段补默认。
func NewStableSelector(cfg StableConfig) *StableSelector {
	cfg.normalize()
	return &StableSelector{
		cfg:       cfg,
		incumbent: -1,
		now:       time.Now,
	}
}

// SetTrace 注册每次决策的回调（验收统计用）；传 nil 清除。
func (s *StableSelector) SetTrace(fn func(Decision)) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.trace = fn
}

// Stats 返回累计决策数与换层次数。
func (s *StableSelector) Stats() (decisions, switches int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.decisions, s.switches
}

// Incumbent 返回当前稳定选择的层；无则 -1。
func (s *StableSelector) Incumbent() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.incumbent
}

// Reset 清空选择状态（测试与验收窗口重置用）。
func (s *StableSelector) Reset() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.incumbent = -1
	s.lastSwitch = time.Time{}
	s.decisions = 0
	s.switches = 0
}

// Decide 以当前时间做一次决策。scores[l] 是第 l 层的超线分数。
func (s *StableSelector) Decide(scores []float64) Decision {
	return s.DecideAt(scores, s.now())
}

// DecideAt 以指定时刻做一次决策（确定性测试与回放用）。
func (s *StableSelector) DecideAt(scores []float64, at time.Time) Decision {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.decisions++
	d := Decision{Seq: s.decisions, At: at, Naive: -1, Chosen: -1, Reason: "idle"}

	// 朴素候选：过线层中分数最高；平局取编号更小者，保证确定性。
	best := -1
	for l, sc := range scores {
		if sc < s.cfg.Threshold {
			continue
		}
		if best < 0 || sc > scores[best] || (sc == scores[best] && l < best) {
			best = l
		}
	}
	d.Naive = best

	if best < 0 {
		// 所有层都在目标线以下：本轮无整理；现任失效，不计切换。
		s.incumbent = -1
		d.Reason = "idle"
		s.emit(d)
		return d
	}

	// 第一次决策：直接锚定朴素候选，不算一次「切换」。
	if s.incumbent < 0 || s.lastSwitch.IsZero() {
		s.incumbent = best
		s.lastSwitch = at
		d.Chosen = best
		d.Score = scores[best]
		d.Reason = "first"
		s.emit(d)
		return d
	}

	if best == s.incumbent {
		d.Chosen = s.incumbent
		d.Score = scores[s.incumbent]
		d.Reason = "stick"
		s.emit(d)
		return d
	}

	incValid := s.incumbent >= 0 && s.incumbent < len(scores) &&
		scores[s.incumbent] >= s.cfg.Threshold
	incScore := 0.0
	if incValid {
		incScore = scores[s.incumbent]
	}

	// 去抖闸门（绝对速率上界）：距上次换层不足 MinSwitchGap 时，
	// 任何目标身份变化都不允许——包括现任层刚被整理空、需要级联到
	// 下一层的情形。现任仍过线就继续选现任；否则返回 Chosen=-1，
	// 由调用方稍后重试。这样 Switched 事件率恒 <= 1/MinSwitchGap，
	// 与负载动力学无关（事故中的 40 次/秒翻转因此被彻底钳住）。
	if at.Sub(s.lastSwitch) < s.cfg.MinSwitchGap {
		if incValid {
			d.Chosen = s.incumbent
			d.Score = incScore
			d.Reason = "cooldown"
			s.emit(d)
			return d
		}
		d.Reason = "cooldown-wait"
		s.emit(d)
		return d
	}

	// 迟滞闸门：挑战者没有显著超过现任（且现任仍过线）时不换。
	if incValid && scores[best] < incScore*s.cfg.Margin {
		d.Chosen = s.incumbent
		d.Score = incScore
		d.Reason = "hysteresis"
		s.emit(d)
		return d
	}

	// 允许换层：这是唯一计入 switches 的路径，且受 MinSwitchGap 约束
	// （上面的冷却分支在现任有效时已拦截；现任失效时换层属真实进度）。
	s.incumbent = best
	s.lastSwitch = at
	s.switches++
	d.Chosen = best
	d.Score = scores[best]
	d.Switched = true
	d.Reason = "switch"
	s.emit(d)
	return d
}

func (s *StableSelector) emit(d Decision) {
	if s.trace != nil {
		s.trace(d)
	}
}

// NaiveSwitches 是故障复现用的纯函数：对一组逐轮候选，统计朴素 argmax
// 规则在相邻两轮之间的换层次数（不做任何迟滞/去抖）。
func NaiveSwitches(candidates []int) int {
	sw := 0
	prev := -1
	for _, c := range candidates {
		if c < 0 {
			prev = -1
			continue
		}
		if prev >= 0 && c != prev {
			sw++
		}
		prev = c
	}
	return sw
}
