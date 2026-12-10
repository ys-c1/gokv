#!/usr/bin/env bash
# gokv 五项 SLO + 崩溃恢复的一键验收。
# 用法: bash scripts/verify.sh
# 可调环境变量:
#   GOKV_RUN_DIR   运行数据目录（默认仓库内 .verify-run，位于真实磁盘）
#   GOKV_REPORT    JSON 报告路径（默认 artifacts/verification-report.json）
#   GOKV_SLO_ARGS  透传给 sloverify 的额外参数（如 "--write-seconds 20"）
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
cd "$ROOT"

RUN_DIR="${GOKV_RUN_DIR:-$ROOT/.verify-run}"
REPORT="${GOKV_REPORT:-$ROOT/artifacts/verification-report.json}"
BIN_DIR="$ROOT/.verify-bin"
mkdir -p "$RUN_DIR" "$BIN_DIR" "$(dirname "$REPORT")"

echo "== [1/5] gofmt 检查 =="
UNFMT="$(gofmt -l cmd internal)"
if [ -n "$UNFMT" ]; then
  echo "以下文件未格式化，请先运行 gofmt -w:"
  echo "$UNFMT"
  exit 1
fi
echo "gofmt OK"

echo "== [2/5] go vet =="
go vet ./...
echo "vet OK"

echo "== [3/5] 全部单元/恢复测试（含 SIGKILL 整理中途恢复） =="
go test -count=1 -timeout 240s ./... 2>&1 | tee "$ROOT/artifacts/go-test.log"

echo "== [4/5] 构建 SLO 验收程序 =="
go build -o "$BIN_DIR/sloverify" ./cmd/sloverify
echo "build OK"

echo "== [5/5] 运行五项指标 SLO 场景 =="
# shellcheck disable=SC2086
"$BIN_DIR/sloverify" slo \
  --dir "$RUN_DIR/slo" \
  --report "$REPORT" \
  ${GOKV_SLO_ARGS:-}

echo
echo "================ verify.sh 全部通过 ================"
echo "JSON 报告: $REPORT"
echo "测试日志:  $ROOT/artifacts/go-test.log"
