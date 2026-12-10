#!/usr/bin/env bash
# rebuild 模块验收脚本：格式、静态检查、竞态、全量测试与量化门禁一键复现。
# 用法：bash scripts/verify_rebuild.sh
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
OUT="reports/rebuild"
mkdir -p "$OUT"

echo "[1/6] gofmt 检查"
unformatted="$(gofmt -l internal/rebuild cmd/rebuildverify)"
if [ -n "$unformatted" ]; then
  echo "以下文件未格式化：$unformatted"
  exit 1
fi
echo "gofmt OK"

echo "[2/6] go vet"
go vet ./internal/rebuild ./cmd/rebuildverify
echo "vet OK"

echo "[3/6] rebuild 包竞态测试（含并发计数与子进程内存/耗时门禁）"
go test -race -count=1 ./internal/rebuild 2>&1 | tee "$OUT/go-test-race.log"

echo "[4/6] 全仓库测试"
go test -count=1 ./... 2>&1 | tee "$OUT/go-test-all.log"

echo "[5/6] 量化验收门禁 CLI（10s / 128MB / 并发计数 / 边界）"
go run ./cmd/rebuildverify -out "$OUT/accept.json" 2>&1 | tee "$OUT/run.log"

echo "[6/6] 证据清单"
ls -lh "$OUT"
echo "VERIFY_REBUILD_OK"
