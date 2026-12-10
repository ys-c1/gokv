# 单块损坏冗余重建 — 验收报告（UID reczz28juXWUXFte）

## 题目

> 单块损坏后用冗余重建，重建出的 4 块里有 3 块内容与原始不一致，重建耗时 90 秒。
> 最终要求重建结果与原数据校验一致、重建耗时不超过 10 秒、内存不超过 128MB；
> 并发重建时计数正确，块长度到边界时行为不异常。

## 根因分析（旧实现为何 3/4 错误且耗时 90s）

在 `internal/rebuild/naive.go` 中以 `BuggyAliasRebuildAll` 保留了事故形态的对照实现，
并由 `TestAcceptance_FourBlocksIncident` / CLI 门禁复现，确认三类根因：

1. **输出缓冲别名（3/4 不一致的直接原因）**：重建 4 块时在循环外只分配一个 `buf`，
   每个槽位直接保存 `buf` 切片；循环结束后 4 个结果共享同一底层数组，全部指向
   最后一次重建的内容。N=4 时恰有 3 块与原始不同。修复：`Restore` 为每个返回块
   分配独立切片（损坏槽用重建结果，完好块返回副本），测试断言返回块底层数组互不相同。
2. **长度边界静默截断**：异或循环按 `min(len(out), len(d))` 进行，块长度到达
   非对齐/边界值时尾部不参与运算，得到错误字节却不报错；空长度还会被误判为非法。
   修复：条带以固定 `Size` 为准，字路径 + 尾部逐字节严格处理全部 `Size` 字节，
   长度不自洽时返回 `*LengthError` 而非错误内容；长度 0 合法返回空块。
3. **性能 pathology（90s → 亚秒）**：逐字节循环 + 反复扩容/拷贝使复杂度与常数都很差。
   修复：8 字节字并行 XOR（`binary.LittleEndian.Uint64` 读改写），流式路径
   64KiB 分块、每轮两块定长缓冲，无逐字节分配。

此外新增 **CRC32-IEEE 校验清单**：每块原始数据的校验值随条带保存，重建后逐块核对；
冗余本身损坏导致数学结果可疑时，`RebuildVerified`/`Restore` 明确返回
`*ChecksumError`（`errors.Is(err, ErrChecksum)` 成立），绝不把错误内容当成功。

## 交付物

| 文件 | 作用 |
|---|---|
| `internal/rebuild/rebuild.go` | `Group`/`Block`、`Encode`、`Rebuild`、`RebuildVerified`、`Restore`、快速 `xorInto`、错误类型 |
| `internal/rebuild/stream.go` | `Source`/`SliceSource`、`StreamRebuild` 分块流式重建（O(chunk) 内存）、确定性 `PatternStripeSource` |
| `internal/rebuild/manager.go` | `Manager` 原子计数 `Started/Succeeded/Failed/InFlight` + WaitGroup |
| `internal/rebuild/naive.go` | 事故对照：别名式错误实现 + 逐字节正确参照 `SlowRebuild` |
| `internal/rebuild/peakrss_linux.go` / `peakrss_other.go` | `rusage.Maxrss` 进程峰值 RSS 探针 |
| `internal/rebuild/*_test.go` | 14 个测试函数（含大量边界子测试、竞态并发、子进程量化门禁、随机性质测试、Benchmark） |
| `cmd/rebuildverify/main.go` | 5 道量化门禁 CLI，输出 JSON 报告，任一不过退出码 1 |
| `scripts/verify_rebuild.sh` | 一键复现：gofmt + vet + `go test -race` + `go test ./...` + 门禁 CLI |
| `reports/rebuild/accept.json` / `run.log` / `go-test-*.log` | 本机实测证据 |

## 要求 ↔ 验证对应

| 要求 | 验证手段 | 实测结果（本机 WSL2，Go 1.26.8，16 核） |
|---|---|---|
| 重建结果与原数据校验一致 | `TestAcceptance_FourBlocksIncident`：4 块条带注入单块损坏，`Restore(1)` 后 4/4 `bytes.Equal` 原始且 CRC 全对；CLI `incident-four-blocks-recovery` | **PASS**；事故对照旧实现稳定复现 3/4 不一致 |
| 重建耗时 ≤ 10s | `TestGateRebuildUnder10Seconds`（内存路径）；`TestGateMeasuredSubprocess` 独立进程大尺度门禁；CLI `rebuild-time-le-10s`：每块 64MiB×4（约 256MiB 读写） | CLI **435ms**（≈588MiB/s）；子进程 128MiB/块 **862ms**；远低于 10s（对照事故 90s） |
| 内存 ≤ 128MB | `TestGateMeasuredSubprocess` 子进程 `rusage.Maxrss` 硬门禁（普通构建）；CLI `rebuild-memory-le-128mb`：每块 128MiB×4 流式重建后进程峰值 RSS | 子进程 128MiB/块峰值 **≈8.9MiB**（`/usr/bin/time -v` 旁证 16MiB 场景 9.2MiB）；CLI 全流程峰值 **25.8MiB**；均 ≤128MiB |
| 并发重建计数正确 | `TestAcceptance_ConcurrentRebuildCounts`（1024 合法+16 非法混合）、`TestConcurrentSameStripeSameBlock`（64 同带同槽）、`TestManagerConcurrentSubmit`（32 goroutine×25 提交）；CLI `concurrent-rebuild-counts`（1040 提交）；全部 `-race` | 计数精确守恒 `Started=Succeeded+Failed`、`Wait 后 InFlight=0`，成功结果 CRC 全对；`go test -race ./internal/rebuild` **PASS**（12.5s） |
| 块长度到边界行为不异常 | `TestAcceptance_BlockLengthBoundaries`：长度 {0,1,2,3,7,8,9,15,16,17,4095,4096,4097,65535,65536,65537,1MiB,1MiB+1} × 4 块 × 快速/逐字节/流式(7B 分块) 三路径；`TestStreamRebuildByteExact` 交叉分块 {1,7,4096,64KiB}；`TestRandomLengthAndArityRoundTrip` 120 轮随机 n=1..6、长度 0..120KiB 含边界 | 全部逐字节一致；长度 0 返回空块且不报错；非法长度/下标返回明确错误 |
| 全仓库不回归 | `go test ./... -count=1`（42 个包）、`go vet ./...`、`gofmt -l` | 全部 **ok**；`make`/脚本退出码 0 |

> 说明：`go test -race` 下子进程门禁的 RSS 会因竞态插桩超过 128MB（实测约 178MiB），
> 这是插桩开销而非重建实现的内存行为；测试通过 `//go:build race` 常量在 race 构建中
> 只记录不判 RSS 硬门禁，普通构建（平台验收的 `go test`/`go run`）强制执行 128MB 阈值。

## 复现命令

```bash
# 完整验收（格式/静态/竞态/全量/量化门禁，证据写入 reports/rebuild/）
bash scripts/verify_rebuild.sh

# 仅量化门禁（可调大尺度）
go run ./cmd/rebuildverify -out reports/rebuild/accept.json
go run ./cmd/rebuildverify -time-mb 256 -mem-mb 256

# 仅重建包测试 / 竞态
go test ./internal/rebuild -count=1 -v
go test -race ./internal/rebuild -count=1

# 大尺度子进程门禁（每块 MiB 数可调）
REBUILD_GATE_SIZE_MB=128 go test ./internal/rebuild -run TestGateMeasuredSubprocess -v
```

最新一次 `bash scripts/verify_rebuild.sh` 退出码 0，5/5 门禁 PASS，
`reports/rebuild/accept.json` 中 `all_pass=true`。
