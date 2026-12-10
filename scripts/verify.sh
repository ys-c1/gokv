#!/usr/bin/env bash
# 预取自适应修复的一键验收脚本。
#
# 依次执行：
#   1. gofmt 检查、go vet
#   2. internal/prefetch 全部测试（含 -race 并发/一致性/长跑）
#   3. 全仓库 go test ./...（保证既有模块与既有测试一字未改、全绿）
#   4. cmd/prefetchverify SLO 门禁（利用率>=0.4 / 内存<=200MB /
#      p99<=6ms / 一致性 / 计数恒等式 / 低顺序度长跑 + 改前基线对照）
#
# 任一环节失败即非零退出；SLO 原始证据写到
# artifacts/prefetch-verify/summary.json 与 verify.log。
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

EVID_DIR="$ROOT/artifacts/prefetch-verify"
mkdir -p "$EVID_DIR"
LOG="$EVID_DIR/verify.log"

# 同时落屏与落日志；pipefail 保证管道里 go 命令的失败能传到脚本退出码。
exec > >(tee "$LOG") 2>&1

echo "== [1/4] gofmt / go vet =="
UNFORMATTED="$(gofmt -l internal/prefetch cmd/prefetchverify)"
if [ -n "$UNFORMATTED" ]; then
  echo "以下文件未格式化，请先运行 gofmt -w："
  echo "$UNFORMATTED"
  exit 1
fi
echo "gofmt clean"
go vet ./internal/prefetch/... ./cmd/prefetchverify/...
echo "vet ok"

echo
echo "== [2/4] prefetch 包测试（-race，含并发计数/读写一致/长跑） =="
go test -race -count=1 ./internal/prefetch/...

echo
echo "== [3/4] 全仓库测试（既有模块与测试保持绿色） =="
go test -count=1 ./...

echo
echo "== [4/4] SLO 门禁验证器（题面五项指标 + 改前基线对照） =="
go run ./cmd/prefetchverify

echo
echo "VERIFY SCRIPT DONE"
