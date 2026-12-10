#!/usr/bin/env bash
# manifest 重启一致性工单（reczz28jocfoJUsl）的一键验收。
#
# 复现工单：重启后文件列表多出 6 个已删除文件、少 2 个在用文件、
# 读失败率 1.2%、编辑日志尾部半条记录；核验热修后：
#   列表与磁盘逐文件一致、读失败率 0、启动 ≤4s、占用偏差 ≤1 文件、
#   尾部半记录恢复到上一一致状态、10 轮重启哈希恒定不漂移。
#
# 用法：bash scripts/verify_manifest.sh
# 任一步失败立即非零退出；量化门槛由 cmd/manifestcheck 判定，
# 报告写到 reports/manifest-acceptance.json 与 reports/manifest-report.md。
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
cd "$ROOT"
mkdir -p reports

echo "== [1/5] gofmt 检查（cmd/manifestcheck、internal/manifest、internal/manifestcheck） =="
UNFMT="$(gofmt -l cmd/manifestcheck internal/manifest internal/manifestcheck)"
if [ -n "$UNFMT" ]; then
  echo "以下文件未格式化，请先运行 gofmt -w："
  echo "$UNFMT"
  exit 1
fi
echo "gofmt OK"

echo "== [2/5] go vet ./... =="
go vet ./...
echo "vet OK"

echo "== [3/5] 全量单元测试 go test ./... =="
go test ./... -count=1 -timeout 300s 2>&1 | tee reports/go-test-manifest.log

echo "== [4/5] race 检测：manifest 并发读写与场景多轮重启 =="
go test -race ./internal/manifest/... ./internal/manifestcheck/... -count=1 -timeout 300s 2>&1 | tee reports/go-race-manifest.log

echo "== [5/5] 端到端量化门槛（6 幽灵 / 2 缺失 / 半记录 / 1.2% 对照 / 10 轮重启） =="
go run ./cmd/manifestcheck --rounds 10 \
  --report reports/manifest-acceptance.json \
  --md reports/manifest-report.md 2>&1 | tee reports/manifest-acceptance.log

echo
echo "================ verify_manifest.sh 全部通过 ================"
echo "Markdown 报告: reports/manifest-report.md"
echo "JSON 指标:     reports/manifest-acceptance.json"
echo "测试日志:      reports/go-test-manifest.log, reports/go-race-manifest.log, reports/manifest-acceptance.log"
