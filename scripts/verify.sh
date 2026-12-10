#!/usr/bin/env bash
# gokv 索引重设计的一键验收：格式/ vet / 全量测试 / index 竞态测试 / SLO 验收程序。
# 用法: bash scripts/verify.sh
# 可调环境变量:
#   GOKV_VERIFY_REPORT  JSON 报告路径（默认 artifacts/index-verification-report.json）
#   GOKV_VERIFY_ARGS    透传给 indexverify 的额外参数（如 "--rounds 10"）
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
cd "$ROOT"

REPORT="${GOKV_VERIFY_REPORT:-$ROOT/artifacts/index-verification-report.json}"
BIN_DIR="$ROOT/.verify-bin"
LOG_DIR="$ROOT/artifacts"
mkdir -p "$BIN_DIR" "$LOG_DIR" "$(dirname "$REPORT")"

echo "== [1/6] gofmt 检查（本任务交付包 internal/index 与 cmd/indexverify） =="
UNFMT="$(gofmt -l internal/index cmd/indexverify)"
if [ -n "$UNFMT" ]; then
  echo "以下交付文件未格式化，请先运行 gofmt -w:"
  echo "$UNFMT"
  exit 1
fi
echo "gofmt OK"

echo "== [2/6] go vet ./... =="
go vet ./...
echo "vet OK"

echo "== [3/6] 全部单元测试 =="
go test -count=1 -timeout 300s ./... 2>&1 | tee "$LOG_DIR/go-test.log"

echo "== [4/6] internal/index 竞态检测（并发读写一致性） =="
go test -race -count=1 -timeout 300s ./internal/index 2>&1 | tee "$LOG_DIR/index-race.log"

echo "== [5/6] 构建索引 SLO 验收程序 =="
go build -o "$BIN_DIR/indexverify" ./cmd/indexverify
echo "build OK"

echo "== [6/6] 运行 90000 条目 / 偏斜 / 并发 SLO 场景 =="
# shellcheck disable=SC2086
"$BIN_DIR/indexverify" \
  --report "$REPORT" \
  ${GOKV_VERIFY_ARGS:-}

echo
echo "================ verify.sh 全部通过 ================"
echo "JSON 报告: $REPORT"
echo "测试日志:  $LOG_DIR/go-test.log, $LOG_DIR/index-race.log"
