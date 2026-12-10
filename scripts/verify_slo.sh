#!/usr/bin/env bash
# 本题（UID reczz28juCBMr7hy）一键验收：
#   层数 3→8 后一次读逐层探测 8 个位置（p99 3ms→52ms）；
#   相邻两层文件数接近时朴素选择器每秒来回切换约 40 次，与读尖刺同步。
# 修复：读路径区间+布隆+块索引+LRU（每层至多一个文件/一个块）；
#       tier.StableSelector 门槛+1.25 倍迟滞+500ms 去抖（切换率硬上界 2/s）；
#       整理限流自适应让步；WAL/MANIFEST/原子 rename 保证一致与可重开。
#
# 流程：gofmt → vet → 全量单测 → 新包 -race → 构建 sloverify
#       → osc 振荡复现 → quick/ten/large 三场景独立进程 SLO 硬门
#       →（可选）soak 长稳 → gate 汇总 reports/slo/SUMMARY.md
# 所有阈值都是题面数字：p99≤12ms、切换≤3/s、峰值内存≤300MB、值一致、不退化。
#
# 可调环境变量：
#   SLO_SKIP_RACE=1        跳过竞态测试
#   SLO_RUN_SOAK=0         跳过 30s 长稳场景（默认跑）
#   SLO_SOAK_SECONDS=30    长稳时长
#   MIN_MEM_AVAILABLE_MB=1200  开跑前整机可用内存预检，0 关闭
set -uo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
cd "$ROOT"

REPORT_DIR="$ROOT/reports/slo"
BIN_DIR="$ROOT/bin"
BIN="$BIN_DIR/sloverify"
ART_DIR="$ROOT/artifacts"
mkdir -p "$REPORT_DIR" "$BIN_DIR" "$ART_DIR"

MIN_MEM_AVAILABLE_MB="${MIN_MEM_AVAILABLE_MB:-1200}"
SLO_SOAK_SECONDS="${SLO_SOAK_SECONDS:-30}"
SLO_RUN_SOAK="${SLO_RUN_SOAK:-1}"

echo "== [0/8] 环境预检 =="
go version
echo "CPUs=$(nproc)"
if [ "$MIN_MEM_AVAILABLE_MB" != "0" ]; then
  AVAIL_KB="$(awk '/MemAvailable:/ {print $2}' /proc/meminfo)"
  AVAIL_MB=$((AVAIL_KB / 1024))
  echo "MemAvailable=${AVAIL_MB}MB（预检下限 ${MIN_MEM_AVAILABLE_MB}MB）"
  if [ "$AVAIL_MB" -lt "$MIN_MEM_AVAILABLE_MB" ]; then
    echo "整机可用内存不足，为避免与同机任务互相 OOM，终止验收；可设 MIN_MEM_AVAILABLE_MB=0 跳过。" >&2
    exit 3
  fi
fi

echo "== [1/8] gofmt 检查（本次新增代码） =="
# 只检查本题新增/修改的文件；仓库基线中若干骨架文件本就未过 gofmt，
# 不在本题改动范围内，避免无关格式化噪声。
UNFMT="$(gofmt -l cmd/sloverify internal/engine internal/tier/stable.go internal/tier/stable_test.go 2>/dev/null || true)"
if [ -n "$UNFMT" ]; then
  echo "以下文件未格式化，请先 gofmt -w："
  echo "$UNFMT"
  exit 1
fi
echo "gofmt OK"

echo "== [2/8] go vet =="
go vet ./... || { echo "go vet 失败" >&2; exit 1; }

echo "== [3/8] 全量单元测试（基线 40+ 包 + tier 稳定选择器 + engine） =="
go test ./... -count=1 -timeout 420s 2>&1 | tee "$REPORT_DIR/go-test.log"
TEST_CODE=${PIPESTATUS[0]}
if [ "$TEST_CODE" -ne 0 ]; then
  echo "全量单元测试失败（exit=$TEST_CODE），见 $REPORT_DIR/go-test.log" >&2
  exit 1
fi

if [ "${SLO_SKIP_RACE:-0}" != "1" ]; then
  echo "== [4/8] 新包竞态测试 =="
  go test -race ./internal/tier/ ./internal/engine/ -count=1 -timeout 500s 2>&1 | tee "$REPORT_DIR/go-test-race.log"
  RACE_CODE=${PIPESTATUS[0]}
  if [ "$RACE_CODE" -ne 0 ]; then
    echo "竞态测试失败（exit=$RACE_CODE），见 $REPORT_DIR/go-test-race.log" >&2
    exit 1
  fi
else
  echo "== [4/8] 跳过竞态测试（SLO_SKIP_RACE=1） =="
fi

echo "== [5/8] 构建验收程序 =="
go build -o "$BIN" ./cmd/sloverify || { echo "sloverify 构建失败" >&2; exit 1; }
echo "build OK: $BIN"

# 各场景独立进程：RSS/切换统计互不污染；单个硬门失败不立即中断，交给 gate 统一判定。
set +e
echo "== [6/8] 选择器振荡复现（朴素 ~40/s vs 稳定 ≤3/s） =="
"$BIN" osc --out "$REPORT_DIR/oscillation.json" 2>&1 | tee "$REPORT_DIR/oscillation.log"
OSC_CODE=${PIPESTATUS[0]}

echo "== [7/8] SLO 场景：quick（4 万键/5s） =="
"$BIN" run --preset quick --out "$REPORT_DIR/slo-quick.json" 2>&1 | tee "$REPORT_DIR/slo-quick.log"
QUICK_CODE=${PIPESTATUS[0]}

echo "== [7/8] SLO 场景：ten（20 万键/10s） =="
"$BIN" run --preset ten --out "$REPORT_DIR/slo-ten.json" 2>&1 | tee "$REPORT_DIR/slo-ten.log"
TEN_CODE=${PIPESTATUS[0]}

echo "== [7/8] SLO 场景：large（100 万键/15s，含全键重开核对） =="
"$BIN" run --preset large --out "$REPORT_DIR/slo-large.json" 2>&1 | tee "$REPORT_DIR/slo-large.log"
LARGE_CODE=${PIPESTATUS[0]}

SOAK_CODE=0
SOAK_REPORT=""
if [ "$SLO_RUN_SOAK" = "1" ]; then
  echo "== [7/8] 长稳场景：soak（20 万键/${SLO_SOAK_SECONDS}s） =="
  "$BIN" run --preset soak --seconds "$SLO_SOAK_SECONDS" --out "$REPORT_DIR/slo-soak.json" \
    2>&1 | tee "$REPORT_DIR/slo-soak.log"
  SOAK_CODE=${PIPESTATUS[0]}
  SOAK_REPORT="$REPORT_DIR/slo-soak.json"
fi
# 全程不启用 errexit：各场景退出码已显式采集，末尾统一由 gate 与码值判定。
set +e

# 同步一份到 artifacts/（平台收集/对照的固定文件名；artifacts 不进反馈提交）。
cp "$REPORT_DIR/slo-quick.json" "$ART_DIR/slo-quick.json"
cp "$REPORT_DIR/slo-ten.json"   "$ART_DIR/slo-10s.json"
cp "$REPORT_DIR/slo-large.json" "$ART_DIR/slo-large.json"
cp "$REPORT_DIR/oscillation.json" "$ART_DIR/oscillation.json"

echo "osc=$OSC_CODE quick=$QUICK_CODE ten=$TEN_CODE large=$LARGE_CODE soak=$SOAK_CODE"

echo "== [8/8] 汇总与总判定 =="
GATE_ARGS=(--summary "$REPORT_DIR/SUMMARY.md"
  "$REPORT_DIR/oscillation.json"
  "$REPORT_DIR/slo-quick.json"
  "$REPORT_DIR/slo-ten.json"
  "$REPORT_DIR/slo-large.json")
if [ -n "$SOAK_REPORT" ]; then
  GATE_ARGS+=("$SOAK_REPORT")
fi
"$BIN" gate "${GATE_ARGS[@]}" 2>&1 | tee "$REPORT_DIR/gate.log"
GATE_CODE=${PIPESTATUS[0]}

echo
if [ "$GATE_CODE" -eq 0 ] && [ "$OSC_CODE" -eq 0 ] && [ "$QUICK_CODE" -eq 0 ] && \
   [ "$TEN_CODE" -eq 0 ] && [ "$LARGE_CODE" -eq 0 ] && [ "$SOAK_CODE" -eq 0 ]; then
  echo "================ 验收全部通过 ================"
  echo "汇总报告: $REPORT_DIR/SUMMARY.md"
  exit 0
fi
echo "================ 验收存在未通过项（gate=$GATE_CODE） ================"
echo "请查看 $REPORT_DIR/SUMMARY.md 与同目录 *.log"
exit 1
