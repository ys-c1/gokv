#!/usr/bin/env bash
# ioaccount / stats 统计口径的一键验收。
# 用法: bash scripts/verify_io.sh
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
cd "$ROOT"

REPORT="${GOKV_IO_REPORT:-$ROOT/artifacts/io-accounting.json}"

echo "== [1/3] gofmt 检查（仅本次涉及的包） =="
UNFMT="$(gofmt -l internal/ioaccount internal/stats cmd/ioverify)"
if [ -n "$UNFMT" ]; then
  echo "以下文件未格式化，请先运行 gofmt -w:"
  echo "$UNFMT"
  exit 1
fi
echo "gofmt OK"

echo "== [2/3] vet + 单元测试（-race） =="
go vet ./internal/ioaccount ./internal/stats ./cmd/ioverify
go test -race -count=1 ./internal/ioaccount ./internal/stats
echo "tests OK"

echo "== [3/3] 端到端指标 =="
go run ./cmd/ioverify --report "$REPORT"
echo "报告: $REPORT"
