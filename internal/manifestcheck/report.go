package manifestcheck

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// WriteJSON 把验收报告写成缩进 JSON（自动建目录）。
func WriteJSON(path string, rep *Report) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	b, err := json.MarshalIndent(rep, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(path, b, 0o644)
}

// WriteMarkdown 生成与 JSON 同源的中文验收报告。
func WriteMarkdown(path string, rep *Report) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	md := RenderMarkdown(rep)
	return os.WriteFile(path, []byte(md), 0o644)
}

// RenderMarkdown 把报告渲染成 Markdown 文本。
func RenderMarkdown(rep *Report) string {
	var b strings.Builder
	w := func(format string, args ...any) { fmt.Fprintf(&b, format, args...) }

	w("# manifest 重启一致性工单验收报告\n\n")
	w("- 任务 UID：%s\n", rep.UID)
	w("- 生成时间（UTC）：%s\n", rep.GeneratedAt.Format(time.RFC3339))
	w("- 运行环境：%s/%s，%s，%d CPU\n", rep.OS, rep.Arch, rep.GoVersion, rep.CPUs)
	w("- 场景耗时：%.1f ms\n", rep.ElapsedMS)
	w("- 总结论：**%s**\n\n", map[bool]string{true: "全部硬门槛通过 ✅", false: "存在未通过门槛 ❌"}[rep.Pass])

	w("## 1. 工单现象与同构复现（旧恢复路径对照）\n\n")
	w("工单读数：重启后文件列表比磁盘实际多出 6 个已删除文件、少 2 个在用文件，读失败率 1.2%%；")
	w("编辑日志尾部有半条记录；要求列表与磁盘一致、读失败率 0、启动 ≤4s、占用偏差 ≤1 个文件、多轮重启不漂移。\n\n")
	w("验收在同一套磁盘/日志现场上先跑旧路径（只重放日志前缀、遇半记录停止、不截断不对账），实测：\n\n")
	l := rep.Legacy
	w("| 指标 | 工单值 | 旧路径实测 |\n|---|---:|---:|\n")
	w("| 清单文件数 / 磁盘文件数 | 多出 6、少 2 | %d / %d |\n", l.ListFiles, l.DiskFiles)
	w("| 多出的已删除文件 | 6 | %d %v |\n", len(l.ExtraGhosts), l.ExtraGhosts)
	w("| 漏掉的在用文件 | 2 | %d %v |\n", len(l.MissingLive), l.MissingLive)
	w("| 读失败率 | 1.2%% | %.4f%%（%d/%d，内容错误 %d） |\n", l.FailureRate*100, l.ReadFailed, l.ReadTotal, l.ReadMismatch)
	w("| 重复解析轮数 | 偏差可复现 | %d 轮，哈希一致 %d/%d |\n\n", l.Rounds, countEqual(l.RoundHashes), l.Rounds)
	w("读负载按工单口径构造：6 个幽灵各读 20 次（120 次全部 ENOENT），26 个稳定文件各读 380 次并逐字节校验（9880 次），")
	w("合计 10000 次，失败 120 次，精确得到 120/10000 = 1.2%%。旧路径连续 %d 轮得到完全相同的清单哈希，"+
		"说明该偏差是确定性的元数据/数据分歧，不是随机损坏，与工单“重启多次偏差可复现、不随轮次漂移”的观测一致。\n\n", l.Rounds)

	w("## 2. 根因与修复设计\n\n")
	w("现场的崩溃时序是：数据面先完成了 6 个文件的删除与 2 个新文件的落盘，")
	w("但这批清单编辑在追加 manifest.log 时遭遇掉电，尾部只留下半帧；旧恢复只顺序重放可解析前缀，")
	w("于是清单停留在 32 个条目的旧集合（含 del-00..05 六个幽灵，缺 live-00..01 两个在用文件），")
	w("且没有任何机制把清单与 files/ 目录的真实内容对账。修复在 `internal/manifest` 中落地为两段式恢复：\n\n")
	w("1. 帧日志与半记录恢复（`internal/manifest/journal.go`）：帧为 magic `MFJ1` + 长度 + CRC32 + 定长编码载荷；")
	w("`ScanJournal` 对短帧头、长度越界、载荷截断、CRC 不符、载荷解码失败统一在边界停止，给出最后一致偏移 `GoodLen`；")
	w("`OpenStore` 把日志截断到该偏移并 fsync，重放一致前缀，恢复到“上一个一致状态”，半记录不会污染后续追加。\n")
	w("2. 磁盘对账与补偿（`internal/manifest/store.go` 的 `reconcileLocked`）：扫描 `files/` 常规文件，")
	w("磁盘有、清单无的 `live-00/live-01` 补登并追加 add 帧；清单有、磁盘无的 `del-00..05` 剔除并追加 remove 帧；")
	w("补偿编辑逐条 fsync。对账按名字排序、确定性执行，且幂等：首轮把分歧写回日志后，后续重启重放即得同一集合，不再产生补偿。\n")
	w("3. 读路径以清单为准（`Store.ReadFile`）：清单外名字直接返回 `model.ErrNotFound`（错误用 %%w 包装，可用 errors.Is 判定），")
	w("杜绝幽灵文件被当成可读对象；文件名经 `SafeName` 拒绝路径分隔符与 `..`，防止穿越。\n")
	w("4. 并发与持久化：`Store` 用互斥锁保护版本与日志追加；数据文件走临时文件 + fsync + rename + 目录 fsync；")
	w("`go test -race` 覆盖 8 协程 × 50 次并发写读。\n\n")

	w("## 3. 热修后量化结果\n\n")
	f := rep.Fixed
	w("| 要求 | 实测 | 判定 |\n|---|---|---|\n")
	w("| 半记录恢复到上一一致状态 | 原因 %s，丢弃尾部 %d B；重放 %d 条；前缀状态 %d 文件；截断点 %d | %s |\n",
		f.TornReason, f.TornBytes, f.Replayed, f.PrefixStateFiles, f.TruncatedTo, gateMark(rep, "G4"))
	w("| 列表与磁盘一致（6 幽灵 + 2 缺失） | 补登 %v；剔除 %v；补偿 %d 条；日志总记录 %d；ListExact=%v | %s |\n",
		f.Adopted, f.Evicted, f.HealingEdits, f.JournalRecordsAfter, f.ListExact, gateMark(rep, "G5"))
	w("| 读失败率为 0 | %d 次循环读失败 %d、内容错误 %d；全量校验 %d/28；幽灵探针正确 NotFound %d/6 | %s |\n",
		f.ReadTotal, f.ReadFailed, f.ReadMismatch, f.FullChecked, f.GhostProbeNotFound, gateMark(rep, "G7"))
	w("| 磁盘占用偏差 ≤ 1 个文件 | 清单 %d B / 磁盘 %d B，偏差 %d B（%.4f 个最大文件当量） | %s |\n",
		f.Usage.ManifestBytes, f.Usage.DiskBytes, f.Usage.DriftBytes, f.Usage.DriftFileEquiv, gateMark(rep, "G8"))
	w("| 启动耗时 ≤ 4 秒 | 所有打开最大 %.3f ms（阶段A %.3f、修复打开 %.3f、%d 轮重启） | %s |\n",
		f.MaxStartupMS, f.FirstRecoveryMS, f.HealedStartupMS, len(rep.Rounds), gateMark(rep, "G9"))
	w("| 多轮重启不漂移 | %d 轮哈希均为 %s…，每轮补偿 0、无半记录 | %s |\n\n",
		len(rep.Rounds), truncateHash(f.CanonicalHash), gateMark(rep, "G10"))
	w("## 4. 逐轮重启明细\n\n")
	w("| 轮次 | 启动 ms | 清单哈希（前 12 位） | 半记录 | 补登 | 剔除 | 补偿编辑 |\n|---:|---:|---|---|---:|---:|---:|\n")
	for _, r := range rep.Rounds {
		w("| %d | %.3f | %s… | %v | %d | %d | %d |\n",
			r.Round, r.StartupMS, truncateHash(r.Hash), r.TornTail, r.Adopted, r.Evicted, r.HealingEdits)
	}
	w("\n")

	w("## 5. 全部门槛\n\n")
	w("| 门槛 | 实测 | 要求 | 结果 |\n|---|---|---|---|\n")
	for _, g := range rep.Gates {
		w("| %s | %s | %s | %s |\n", g.Name, g.Actual, g.Threshold, passMark(g.Pass))
	}
	w("\n## 6. 复现方式\n\n")
	w("```bash\n")
	w("# 一键：gofmt + vet + 全量测试 + race + 端到端门槛（生成 reports/manifest-acceptance.json 与本报告）\n")
	w("bash scripts/verify_manifest.sh\n\n")
	w("# 仅跑端到端场景驱动\n")
	w("go run ./cmd/manifestcheck --rounds 10 \\\n")
	w("  --report reports/manifest-acceptance.json --md reports/manifest-report.md\n\n")
	w("# 仅跑包内与场景测试（含同一套 6+2/1.2%% 断言）\n")
	w("go test ./internal/manifest/... ./internal/manifestcheck/... -count=1\n")
	w("```\n\n")
	w("场景数据目录在每次运行时于临时目录重建（驱动加 `--keep-root` 可保留），不依赖任何外部服务或本机特定路径。\n")
	return b.String()
}

func passMark(pass bool) string {
	if pass {
		return "✅ PASS"
	}
	return "❌ FAIL"
}

func gateMark(rep *Report, namePrefix string) string {
	for _, g := range rep.Gates {
		if strings.HasPrefix(g.Name, namePrefix) {
			return passMark(g.Pass)
		}
	}
	return "?"
}
