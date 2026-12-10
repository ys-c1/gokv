#!/usr/bin/env bash
# Bloom 过滤器工单热修的一键验收。
#
# 用法：
#   bash scripts/verify_bloom.sh quick   # 默认：gofmt/vet/全量测试/race/量化门槛（约 1 分钟）
#   bash scripts/verify_bloom.sh full     # 完整证据：5000 万键、贴近 64MiB、20s 并发、30 窗口
#
# 任一步失败立即非零退出；量化门槛由 cmd/gokv bloom-acceptance 判定，
# 报告写到 reports/bloom-summary.json 与 reports/bloom-report.md（full 带 -full 后缀）。
set -euo pipefail

MODE="${1:-quick}"
case "$MODE" in
  quick|full) ;;
  *)
    echo "用法: bash scripts/verify_bloom.sh [quick|full]" >&2
    exit 2
    ;;
esac

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
cd "$ROOT"
mkdir -p reports

echo "== [1/5] gofmt 检查（cmd internal/bloom internal/bloomcheck） =="
UNFMT="$(gofmt -l cmd internal/bloom internal/bloomcheck)"
if [ -n "$UNFMT" ]; then
  echo "以下文件未格式化，请先 gofmt -w："
  echo "$UNFMT"
  exit 1
fi
echo "gofmt OK"

echo "== [2/5] go vet ./... =="
go vet ./...
echo "vet OK"

echo "== [3/5] 全量单元测试 go test ./... =="
go test ./... -count=1 -timeout 300s 2>&1 | tee reports/go-test.log

echo "== [4/5] race 检测：过滤器原子并发与并发读写一致性 =="
go test -race ./internal/bloom/... ./internal/bloomcheck/... -count=1 -timeout 300s 2>&1 | tee reports/go-race.log

echo "== [5/5] 量化门槛验收（mode=$MODE） =="
if [ "$MODE" = "full" ]; then
  SUM="reports/bloom-summary-full.json"
  MD="reports/bloom-report-full.md"
else
  SUM="reports/bloom-summary.json"
  MD="reports/bloom-report.md"
fi
go run ./cmd/gokv bloom-acceptance --mode "$MODE" --report "$SUM" --md "$MD" 2>&1 | tee reports/bloom-acceptance.log

echo
echo "================ verify_bloom.sh ($MODE) 全部通过 ================"
echo "Markdown 报告: $MD"
echo "JSON 指标:     $SUM"
echo "测试日志:      reports/go-test.log, reports/go-race.log, reports/bloom-acceptance.log"
