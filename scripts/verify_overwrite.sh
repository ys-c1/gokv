#!/usr/bin/env bash
# 本题（UID reczz28jocd7RQ11：200 万键反复覆盖导致内存 300MB→1.8GB、
# 删除不回收、读延迟 1ms→25ms）的一键验收。
#
# 流程：gofmt → go vet → 全量单元测试 → versionkv 竞态测试 → 构建验收程序
#       → 三个独立进程跑 naive 故障复现 / accept SLA 硬门 / long 长稳
#       → gate 汇总 reports/overwrite/SUMMARY.md
#
# 所有阈值都是题面数字（2,000,000 键 / RSS≤800MB / 读 p99≤3ms / 并发一致），
# 任何硬门失败本脚本都以非零退出。
#
# 可调环境变量（均有与题面一致的默认值）：
#   OV_KEYS=2000000        键空间大小
#   OV_VALUE_BYTES=64      单值字节数
#   OV_ROUNDS=12           accept 全量覆盖轮数
#   OV_NAIVE_ROUNDS=6      naive 故障复现追加轮数（带 RSS 护栏）
#   OV_LONG_SECONDS=90     长稳时长
#   OV_MEM_LIMIT_MB=640    验收进程 Go 软内存上限（给 800MB RSS 门留余量）
#   MIN_MEM_AVAILABLE_MB=1400  开跑前整机可用内存预检，0 关闭
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
cd "$ROOT"

REPORT_DIR="$ROOT/reports/overwrite"
BIN_DIR="$ROOT/bin"
BIN="$BIN_DIR/overwriteverify"
mkdir -p "$REPORT_DIR" "$BIN_DIR"

KEYS="${OV_KEYS:-2000000}"
VALUE_BYTES="${OV_VALUE_BYTES:-64}"
ROUNDS="${OV_ROUNDS:-12}"
NAIVE_ROUNDS="${OV_NAIVE_ROUNDS:-6}"
LONG_SECONDS="${OV_LONG_SECONDS:-90}"
MEM_LIMIT_MB="${OV_MEM_LIMIT_MB:-640}"
MIN_MEM_AVAILABLE_MB="${MIN_MEM_AVAILABLE_MB:-1400}"

echo "== [0/7] 环境预检 =="
go version
NCPU="$(nproc)"
echo "CPUs=$NCPU  KEYS=$KEYS  VALUE_BYTES=$VALUE_BYTES  ROUNDS=$ROUNDS  LONG=${LONG_SECONDS}s"
if [ "$MIN_MEM_AVAILABLE_MB" != "0" ]; then
  AVAIL_KB="$(awk '/MemAvailable:/ {print $2}' /proc/meminfo)"
  AVAIL_MB=$((AVAIL_KB / 1024))
  echo "MemAvailable=${AVAIL_MB}MB（预检下限 ${MIN_MEM_AVAILABLE_MB}MB）"
  if [ "$AVAIL_MB" -lt "$MIN_MEM_AVAILABLE_MB" ]; then
    echo "整机可用内存不足，为避免与同机任务互相 OOM，终止验收。" >&2
    echo "可等其他任务结束后重跑，或显式 MIN_MEM_AVAILABLE_MB=0 跳过预检。" >&2
    exit 3
  fi
fi

echo "== [1/7] gofmt 检查 =="
UNFMT="$(gofmt -l cmd internal)"
if [ -n "$UNFMT" ]; then
  echo "以下文件未格式化，请先运行 gofmt -w:"
  echo "$UNFMT"
  exit 1
fi
echo "gofmt OK"

echo "== [2/7] go vet =="
go vet ./...
echo "vet OK"

echo "== [3/7] 全量单元测试（基线 43 个包 + 新包） =="
go test -count=1 -timeout 300s ./... 2>&1 | tee "$REPORT_DIR/go-test.log"

echo "== [4/7] versionkv 竞态测试 =="
go test -count=1 -race -timeout 300s ./internal/versionkv/... 2>&1 | tee "$REPORT_DIR/go-test-race.log"

echo "== [5/7] 构建验收程序 =="
go build -o "$BIN" ./cmd/overwriteverify
echo "build OK: $BIN"

# 三个场景分进程运行：naive 的内存高水位不能污染修复版的 RSS 测量。
# 场景自身的硬门失败不立即中断脚本，交给最后的 gate 统一判定与汇总。
set +e
echo "== [6/7] naive 故障复现（同规模对照） =="
"$BIN" naive \
  -keys "$KEYS" -value-bytes "$VALUE_BYTES" -rounds "$NAIVE_ROUNDS" \
  -guard-rss-mb 950 \
  -out "$REPORT_DIR/naive.json" 2>&1 | tee "$REPORT_DIR/naive.log"
NAIVE_CODE=${PIPESTATUS[0]}

echo "== [6/7] accept 修复版 SLA 硬门 =="
"$BIN" accept \
  -keys "$KEYS" -value-bytes "$VALUE_BYTES" -rounds "$ROUNDS" \
  -latency-reads 1000000 -warmup-reads 100000 \
  -concur-seconds 10 -writers 16 -readers 16 -hammer-keys 10000 \
  -memory-limit-mb "$MEM_LIMIT_MB" \
  -out "$REPORT_DIR/accept.json" 2>&1 | tee "$REPORT_DIR/accept.log"
ACCEPT_CODE=${PIPESTATUS[0]}

echo "== [6/7] long 长稳（${LONG_SECONDS}s） =="
"$BIN" long \
  -keys "$KEYS" -value-bytes "$VALUE_BYTES" -duration "$LONG_SECONDS" \
  -sample-interval 2 -window-reads 20000 -churn-cycle 15 -churn-fraction 0.10 \
  -memory-limit-mb "$MEM_LIMIT_MB" \
  -out "$REPORT_DIR/long.json" 2>&1 | tee "$REPORT_DIR/long.log"
LONG_CODE=${PIPESTATUS[0]}
set -e

echo "naive exit=$NAIVE_CODE  accept exit=$ACCEPT_CODE  long exit=$LONG_CODE"

echo "== [7/7] 汇总与总判定 =="
"$BIN" gate \
  -summary "$REPORT_DIR/SUMMARY.md" \
  "$REPORT_DIR/naive.json" "$REPORT_DIR/accept.json" "$REPORT_DIR/long.json" \
  2>&1 | tee "$REPORT_DIR/gate.log"
GATE_CODE=${PIPESTATUS[0]}

echo
if [ "$GATE_CODE" -eq 0 ]; then
  echo "================ 验收全部通过 ================"
  echo "汇总报告: $REPORT_DIR/SUMMARY.md"
  exit 0
fi
echo "================ 验收存在未通过项（gate=$GATE_CODE, naive=$NAIVE_CODE, accept=$ACCEPT_CODE, long=$LONG_CODE） ================"
echo "请查看 $REPORT_DIR/SUMMARY.md 与同目录 *.log"
exit 1
