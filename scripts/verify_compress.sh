#!/usr/bin/env bash
# 本题（UID reczz28juXWUa7wZ：压缩打开后单条写入 12μs→58μs、CPU 占用 92%、
# 压缩率仅 1.1 倍、关压缩磁盘涨 3 倍；终值 25μs/512MB/60%/1.8x/2x/一致/
# 并发计数正确/低可压缩边界长期不退化）的一键验收。
#
# 流程：gofmt → go vet → 全量单元测试 → compress 竞态测试 → 基准采样
#       → 构建验收程序 → bad 故障复现 / accept SLA 硬门 / long 边界长稳
#       → calibrate codec 采样并用 Pick 选择 → gate 汇总 SUMMARY.md
#
# 所有阈值都是题面数字，任何硬门失败本脚本都以非零退出。
#
# 可调环境变量（均有与题面一致的默认值）：
#   CV_BAD_RECORDS=20000      bad 故障复现条数
#   CV_RECORDS=300000         accept 主负载条数
#   CV_CONCUR writers/...     并发阶段规模
#   CV_LONG_SECONDS=40        长稳时长
#   CV_LONG_WINDOW=5          长稳窗口秒数
#   CV_LONG_RATE_MBPS=24      长稳限速（MiB/s 总目标）
#   CV_LONG_VALUE_BYTES=512   长稳高熵值大小
#   CV_MEM_LIMIT_MB=448       验收进程 Go 软内存上限（给 512MB RSS 门留余量）
#   MIN_MEM_AVAILABLE_MB=800 开跑前整机可用内存预检，0 关闭
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
cd "$ROOT"

REPORT_DIR="$ROOT/reports/compress"
RUN_DIR="$ROOT/.compress-verify-run"
BIN_DIR="$ROOT/bin"
BIN="$BIN_DIR/compressverify"
mkdir -p "$REPORT_DIR" "$RUN_DIR" "$BIN_DIR"

BAD_RECORDS="${CV_BAD_RECORDS:-20000}"
RECORDS="${CV_RECORDS:-300000}"
CONCUR_WRITERS="${CV_CONCUR_WRITERS:-16}"
CONCUR_PER_WRITER="${CV_CONCUR_PER_WRITER:-5000}"
LONG_SECONDS="${CV_LONG_SECONDS:-40}"
LONG_WINDOW="${CV_LONG_WINDOW:-5}"
LONG_RATE="${CV_LONG_RATE_MBPS:-24}"
LONG_VALUE_BYTES="${CV_LONG_VALUE_BYTES:-512}"
MEM_LIMIT_MB="${CV_MEM_LIMIT_MB:-448}"
MIN_MEM_AVAILABLE_MB="${MIN_MEM_AVAILABLE_MB:-800}"

echo "== [0/8] 环境预检 =="
go version
echo "CPUs=$(nproc)"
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

echo "== [1/8] gofmt 检查 =="
UNFMT="$(gofmt -l cmd internal)"
if [ -n "$UNFMT" ]; then
  echo "以下文件未格式化，请先运行 gofmt -w:"
  echo "$UNFMT"
  exit 1
fi
echo "gofmt OK"

echo "== [2/8] go vet =="
go vet ./...
echo "vet OK"

echo "== [3/8] 全量单元测试 =="
go test -count=1 -timeout 300s ./... 2>&1 | tee "$REPORT_DIR/go-test.log"

echo "== [4/8] compress 竞态测试（含 16 写 4 读并发锤） =="
go test -count=1 -race -timeout 300s ./internal/compress/... 2>&1 | tee "$REPORT_DIR/go-test-race.log"

echo "== [5/8] compress 基准（新管线 vs 旧逐条 gzip 对照） =="
go test -bench=. -benchmem -count=1 -timeout 300s ./internal/compress/ 2>&1 | tee "$REPORT_DIR/bench.log"

echo "== [6/8] 构建验收程序 =="
go build -o "$BIN" ./cmd/compressverify
echo "build OK: $BIN"

# 三个场景分进程运行：bad 的高分配 churn 不能污染 accept/long 的 RSS 测量。
# 场景自身的硬门失败不立即中断脚本，交给最后的 gate 统一判定。
set +e
echo "== [7/8] bad 故障复现（逐条 gzip level9） =="
"$BIN" bad \
  -records "$BAD_RECORDS" \
  -dir "$RUN_DIR" \
  -out "$REPORT_DIR/bad.json" 2>&1 | tee "$REPORT_DIR/bad.log"
BAD_CODE=${PIPESTATUS[0]}

echo "== [7/8] accept 修复版 SLA 硬门 =="
"$BIN" accept \
  -records "$RECORDS" \
  -concur-writers "$CONCUR_WRITERS" \
  -concur-per-writer "$CONCUR_PER_WRITER" \
  -mem-limit-mb "$MEM_LIMIT_MB" \
  -dir "$RUN_DIR" \
  -out "$REPORT_DIR/accept.json" 2>&1 | tee "$REPORT_DIR/accept.log"
ACCEPT_CODE=${PIPESTATUS[0]}

echo "== [7/8] long 高熵边界长稳（${LONG_SECONDS}s） =="
"$BIN" long \
  -seconds "$LONG_SECONDS" \
  -window "$LONG_WINDOW" \
  -writers 2 \
  -rate-mbps "$LONG_RATE" \
  -value-bytes "$LONG_VALUE_BYTES" \
  -mem-limit-mb "$MEM_LIMIT_MB" \
  -dir "$RUN_DIR" \
  -out "$REPORT_DIR/long.json" 2>&1 | tee "$REPORT_DIR/long.log"
LONG_CODE=${PIPESTATUS[0]}

echo "== [7/8] calibrate codec 采样 + Pick 预算选择 =="
"$BIN" calibrate -iters 2000 -out "$REPORT_DIR/calibrate.json" 2>&1 | tee "$REPORT_DIR/calibrate.log"
CAL_CODE=${PIPESTATUS[0]}
set -e

echo "bad exit=$BAD_CODE  accept exit=$ACCEPT_CODE  long exit=$LONG_CODE  calibrate exit=$CAL_CODE"

echo "== [8/8] 汇总与总判定 =="
"$BIN" gate \
  -summary "$REPORT_DIR/SUMMARY.md" \
  "$REPORT_DIR/bad.json" "$REPORT_DIR/accept.json" "$REPORT_DIR/long.json" \
  2>&1 | tee "$REPORT_DIR/gate.log"
GATE_CODE=${PIPESTATUS[0]}

echo
if [ "$GATE_CODE" -eq 0 ] && [ "$CAL_CODE" -eq 0 ]; then
  echo "================ 验收全部通过 ================"
  echo "汇总报告: $REPORT_DIR/SUMMARY.md"
  exit 0
fi
echo "================ 验收存在未通过项（gate=$GATE_CODE cal=$CAL_CODE bad=$BAD_CODE accept=$ACCEPT_CODE long=$LONG_CODE） ================"
echo "请查看 $REPORT_DIR/SUMMARY.md 与同目录 *.log"
exit 1
