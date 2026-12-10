package manifestcheck

import (
	"path/filepath"
	"time"

	"gokv/internal/manifest"
)

// LegacyReport 是事故发生时旧恢复路径的实测结果：
// 只解析日志一致前缀、在半记录边界停止，不截断日志、不与磁盘对账，
// 然后直接用这份清单服务读请求。它是热修前后的对照基线。
type LegacyReport struct {
	Rounds       int       `json:"rounds"`
	ListFiles    int       `json:"list_files"`
	DiskFiles    int       `json:"disk_files"`
	ExtraGhosts  []string  `json:"extra_ghosts"`
	MissingLive  []string  `json:"missing_live"`
	ReadTotal    int       `json:"read_total"`
	ReadFailed   int       `json:"read_failed"`
	ReadMismatch int       `json:"read_mismatch"`
	FailureRate  float64   `json:"failure_rate"`
	RoundHashes  []string  `json:"round_hashes"`
	ParseMS      []float64 `json:"parse_ms"`
}

// LegacyEvaluate 在不修改事故现场的前提下，重复 rounds 次旧路径重启，
// 并执行与工单同分布的读负载，复现 6 个幽灵 / 2 个缺失 / 1.2% 失败率。
func LegacyEvaluate(in *Incident, rounds int) (*LegacyReport, error) {
	if rounds <= 0 {
		rounds = LegacyRounds
	}
	rep := &LegacyReport{Rounds: rounds}
	diskNames := in.CanonicalNames()
	diskSet := map[string]bool{}
	for _, n := range diskNames {
		diskSet[n] = true
	}

	var lastList []manifest.FileMeta
	for r := 0; r < rounds; r++ {
		start := time.Now()
		state, err := manifest.LoadJournal(filepath.Join(in.Root, "manifest.log"))
		if err != nil {
			return nil, err
		}
		rep.ParseMS = append(rep.ParseMS, float64(time.Since(start).Microseconds())/1000.0)

		v := manifest.New()
		for _, rec := range state.Records {
			if err := v.Apply(rec.FileMeta(), rec.Op == manifest.OpAdd); err != nil {
				return nil, err
			}
		}
		lastList = v.Files()
		rep.RoundHashes = append(rep.RoundHashes, manifest.HashFiles(lastList))
	}

	listSet := map[string]bool{}
	for _, m := range lastList {
		listSet[m.Name] = true
	}
	rep.ListFiles = len(lastList)
	rep.DiskFiles = len(diskNames)
	for _, m := range lastList {
		if !diskSet[m.Name] {
			rep.ExtraGhosts = append(rep.ExtraGhosts, m.Name)
		}
	}
	for _, n := range diskNames {
		if !listSet[n] {
			rep.MissingLive = append(rep.MissingLive, n)
		}
	}

	// 读负载：每个幽灵读 GhostReadsEach 次（全部 ENOENT），
	// 每个稳定文件读 KeepReadsEach 次并校验内容。
	plan := make([]ReadOp, 0, ReadTotal)
	for _, g := range in.Ghosts {
		for i := 0; i < GhostReadsEach; i++ {
			plan = append(plan, ReadOp{Name: g})
		}
	}
	for _, k := range in.Keeps {
		for i := 0; i < KeepReadsEach; i++ {
			plan = append(plan, ReadOp{Name: k, Verify: true})
		}
	}
	out := executeReads(filepath.Join(in.Root, "files"), plan, in.DiskTruth)
	rep.ReadTotal = out.Total
	rep.ReadFailed = out.Failed
	rep.ReadMismatch = out.Mismatch
	if out.Total > 0 {
		rep.FailureRate = float64(out.Failed) / float64(out.Total)
	}
	return rep, nil
}
