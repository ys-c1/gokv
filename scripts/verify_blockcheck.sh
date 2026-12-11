#!/usr/bin/env bash
# 块校验验收脚本：格式、静态检查、竞态测试、全量测试与量化门禁一键复现。
# 用法：bash scripts/verify_blockcheck.sh [quick|full]
#   quick（默认）：200k 条，约 3~6 秒；
#   full：2M 条，约 10~20 秒。
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
MODE="${1:-quick}"
OUT="reports/blockcheck"
mkdir -p "$OUT"

case "$MODE" in
  quick) RECORDS=200000 ;;
  full)  RECORDS=2000000 ;;
  *) echo "未知模式：$MODE（quick|full）"; exit 2 ;;
esac

echo "[1/5] gofmt 检查"
unformatted="$(gofmt -l internal/blockcheck cmd/blockcheckverify)"
if [ -n "$unformatted" ]; then
  echo "以下文件未格式化：$unformatted"
  exit 1
fi
echo "gofmt OK"

echo "[2/5] go vet"
go vet ./internal/blockcheck ./cmd/blockcheckverify
echo "vet OK"

echo "[3/5] blockcheck 竞态测试"
go test -race -count=1 ./internal/blockcheck 2>&1 | tee "$OUT/go-test-race.log"

echo "[4/5] 全仓库测试"
go test -count=1 ./... 2>&1 | tee "$OUT/go-test-all.log"

echo "[5/5] 量化门禁（$MODE：$RECORDS 条）"
go run ./cmd/blockcheckverify -records "$RECORDS" -out "$OUT/accept.json" 2>&1 | tee "$OUT/run.log"

echo "证据："
ls -lh "$OUT"
echo "VERIFY_BLOCKCHECK_OK"
