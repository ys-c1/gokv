#!/usr/bin/env bash
# =============================================================================
# gokv 任务 28795 验收脚本：重启前后磁盘读次数对照 / 读 p99 / 常驻内存 /
# 并发读写一致性 / 重启恢复。所有阈值判定在 `kvbench report` 内完成，
# 任一硬门槛不达标脚本以非零码退出。
#
# 用法:
#   bash scripts/verify_p95.sh quick   # 快速档（默认，约 1 分钟，供第三方复跑）
#   bash scripts/verify_p95.sh full    # 完整档（大数据集 + 30s 并发 + 180s 长跑）
#
# 数据目录默认在 ext4 的 /var/tmp（不是 tmpfs /tmp），可用 GOKV_DATA 覆盖。
# 产物（对照表/JSON）写入仓库 reports/ 目录。
# =============================================================================
set -euo pipefail

PROFILE="${1:-quick}"
cd "$(dirname "$0")/.."

KV_BIN="${GOKV_KVBench:-/var/tmp/gokv-kvbench}"
DATA="${GOKV_DATA:-/var/tmp/gokv-p95}"
CONCUR_DATA="${GOKV_CONCUR_DATA:-/var/tmp/gokv-p95-concur}"
REPORT_DIR="reports"
mkdir -p "$REPORT_DIR"

if [[ "$PROFILE" == "quick" ]]; then
  KEYS=600000
  VALLEN=128
  FILE_MB=64
  QUERIES=120000
  WARMUP=12000
  WINDOW=12000
  CACHE_MB=48
  CONCUR_DUR=10s
elif [[ "$PROFILE" == "full" ]]; then
  KEYS=3000000
  VALLEN=128
  FILE_MB=64
  QUERIES=300000
  WARMUP=30000
  WINDOW=30000
  CACHE_MB=128
  CONCUR_DUR=30s
else
  echo "未知档位: $PROFILE（支持 quick|full）" >&2
  exit 2
fi

echo "== [1/7] 静态检查与既有+新增全部测试 =="
go vet ./...
go test ./... -count=1

echo "== [2/7] 构建 kvbench =="
go build -o "$KV_BIN" ./cmd/kvbench

echo "== [3/7] 构造确定性数据集（keys=$KEYS vallen=$VALLEN） =="
rm -rf "$DATA"
mkdir -p "$DATA"
"$KV_BIN" build \
  -dir="$DATA" -keys="$KEYS" -vallen="$VALLEN" -file-mb="$FILE_MB" -cache-mb=32 \
  -out="$REPORT_DIR/build.json"

echo "== [4/7] 重启前读阶段（独立进程，同一查询批次 seed=28795） =="
"$KV_BIN" read \
  -dir="$DATA" -phase=pre \
  -keys="$KEYS" -vallen="$VALLEN" \
  -queries="$QUERIES" -warmup="$WARMUP" -window="$WINDOW" \
  -cache-mb="$CACHE_MB" \
  -out="$REPORT_DIR/pre.json"

echo "== [5/7] 重启后读阶段（新进程重新打开同一数据集） =="
"$KV_BIN" read \
  -dir="$DATA" -phase=post \
  -keys="$KEYS" -vallen="$VALLEN" \
  -queries="$QUERIES" -warmup="$WARMUP" -window="$WINDOW" \
  -cache-mb="$CACHE_MB" \
  -out="$REPORT_DIR/post.json"

echo "== [6/7] 并发读写一致性 + 关闭重开逐键核对（${CONCUR_DUR}） =="
rm -rf "$CONCUR_DATA"
"$KV_BIN" concur \
  -dir="$CONCUR_DATA" -duration="$CONCUR_DUR" \
  -writers=8 -readers=16 -keys=200 -cache-mb=64 \
  -out="$REPORT_DIR/concur.json"

if [[ "$PROFILE" == "full" ]]; then
  echo "== [7/7] 180s 长跑窗口曲线（验证无随时间退化） =="
  "$KV_BIN" long \
    -dir="$DATA" -duration=180s -keys="$KEYS" -vallen="$VALLEN" \
    -cache-mb="$CACHE_MB" -window=10s \
    -out="$REPORT_DIR/long.json"
else
  echo "== [7/7] quick 档跳过长跑（full 档执行 180s long） =="
fi

echo "== 汇总判定与对照表 =="
LONG_ARG=""
if [[ -f "$REPORT_DIR/long.json" ]]; then
  LONG_ARG="-long=$REPORT_DIR/long.json"
fi
"$KV_BIN" report \
  -pre="$REPORT_DIR/pre.json" \
  -post="$REPORT_DIR/post.json" \
  -concur="$REPORT_DIR/concur.json" \
  $LONG_ARG \
  -out="$REPORT_DIR/p95-report.md" \
  -json="$REPORT_DIR/p95-summary.json"

echo
echo "验收完成，报告: $REPORT_DIR/p95-report.md"
