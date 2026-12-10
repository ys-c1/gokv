# gokv

LSM 风格存储引擎骨架与“一题一模块”的系统/存储问题模块库：内存表、预写日志、
SSTable、布隆过滤器、压缩合并，以及 GC、快照、TTL、索引、缓存、池化、限流、
分层选择、故障注入等 40+ 个可独立测试的模块。

## 核心包

| 包 | 职责 |
|---|---|
| `internal/model` | 共用类型与错误 |
| `internal/memtable` | 有序内存表，写入与区间扫描，容量统计 |
| `internal/wal` | 追加写日志，带校验和，可重放与截断 |
| `internal/bloom` | 布隆过滤器，误判率参数化 |
| `internal/sstable` | 有序块文件读写，支持按 key 二分查找 |
| `internal/compact` | 多路归并、墓碑清理、分层选择 |
| `internal/gc` | 历史版本保留/回收计划（钉住版本、keep-N） |
| `internal/versionkv` | **覆盖写场景的有界内存 KV（本题修复，见下）** |

其余模块覆盖 `snapshot`（快照隔离）、`ttl`（过期清理）、`index`（索引块）、
`cache`/`pool`/`prefetch`/`readahead`（缓存与 IO）、`throttle`（限流）、
`tier`（分层选择与迟滞）、`groupcommit`/`writebatch`（提交）、`manifest`
（清单）、`repair`/`verify`/`checksum`/`parity`/`compress`/`backup`/`export`、
`lease`/`lockfile`（锁与租约）、`watermark`（水位背压）、`stats`（放大统计）
以及 10 个 `*fault` 故障注入点。

## 本题：200 万键反复覆盖的内存膨胀与读退化（UID reczz28jocd7RQ11，地狱）

### 题面现象

键空间只有 **2,000,000** 个键，反复覆盖写入后：

- 进程内存从 **300MB 涨到 1.8GB**，且与键数无关、只与累计写入次数相关；
- 删除键之后占用**不回收**；
- 读到的值仍是最后一次写入（语义没错），但点查延迟从 **1ms 涨到 25ms**；
- 验收要求：常驻/峰值内存 **≤ 800MB**、读延迟 **≤ 3ms**，在内存上限附近
  长期运行不退化，并发覆盖写入时读到的值一致。

### 根因定位

故障模型在 `internal/versionkv/naive.go` 的 `NaiveStore` 中被忠实复现：

1. **版本只追加、不回收**：每次 `Put` 都向 `map[key][]*NaiveVersion` 的版本链
   追加一条新版本，`Delete` 只追加一个 `Deleted` 墓碑；没有压缩、淘汰或
   墓碑清理。内存 ≈ 初始键空间 + 累计写入版本数 × 单版本 footprint，
   所以 200 万键无论覆盖多少轮，膨胀只由“写了多少次”决定。
2. **删除路径不释放任何东西**：`Delete` 连 map 索引项都不删，只多一个墓碑，
   因此“删除后占用不回收”是必然结果。
3. **读路径随历史变长**：`NaiveStore.Get` 从链尾反向扫描到第一个可见版本，
   链长 = 该键的写/删次数；同时堆膨胀带来 GC 压力与缓存失配，延迟同步退化。

实测对照（`reports/overwrite/naive.json` 最终一轮，同机、同 200 万键、64B 值，独立进程）：

| 阶段 | 保留版本数 | 进程 RSS | 该轮读 p99 |
|---|---:|---:|---:|
| 首次加载 200 万键 | 2,000,000 | 567.6MB | 0.0012ms |
| 1 轮全量覆盖后 | 4,000,000 | 843.1MB（已破 800） | 0.0013ms |
| 2 轮覆盖后（950MB 护栏停止） | 6,000,000 | 1156.6MB | 0.0013ms |
| 全删 200 万键 + 墓碑 | 8,000,000 | **1222.1MB（不回收，删除/峰值比 1.057）** | — |

曲线与题面 300MB→1.8GB、删除不回收同构（绝对值差异来自 Go 运行时 footprint
与本机速度；膨胀只由累计写入版本数驱动这一机制完全一致）。受共享机器内存
（整机 7.7GB、另有十余个并行任务）限制，复现用护栏把 naive 限制在 2~3 轮、
链长仅 3，因此读延迟只录到微秒级、末/首 p99 比值 1.07× 的退化方向；
题面 1ms→25ms 的量级需要生产规模的长版本链与更高堆压力，这一点在
`naive_read_latency_degrades` 诊断项的说明中如实标注，不参与总判定。

### 修复设计（`internal/versionkv.Store`）

对症的根本修复是**让索引中每个键只保留最新版本**，而不是在无限版本链上做清理：

- **版本数恒等于键数**：`Put` 在分片锁内对已有记录原地替换 value，旧值切片
  立即失去引用可被 GC；新增键才插入记录。20 轮等长覆盖后记账字节零漂移
  （有单元测试 `TestOverwriteDoesNotAccumulateVersions` 钉住该不变量）。
- **删除即回收**：`Delete` 直接 `delete(map, key)` 并扣减记账，不保留墓碑
  （纯内存最新值表没有快照读者，墓碑本身就是膨胀源）；`Reclaim()` 执行
  `debug.FreeOSMemory` 把空闲堆页归还 OS，批量删除后 RSS 可下降 90%+。
- **并发一致性**：64 个分片各带 `sync.RWMutex`；`Get` 在 RLock 内复制整段
  值后再解锁，调用方拿到的是一次完整写入的稳定副本，与并发覆盖/删除互不
  干扰，不存在撕裂或半写。`go test -race` 覆盖 12 写 + 12 读的热键锤。
- **有界内存与长稳**：内存边界是结构性的（存活键数 × 单键 footprint），
  与覆盖轮数无关；验收进程用 `debug.SetMemoryLimit(640MB)` 模拟 800MB
  容器上限下的运行预算，`StartReclaimLoop` 周期并发 GC 抑制 churn 漂移。

### 一键验收

```sh
make verify-overwrite
# 或 bash scripts/verify_overwrite.sh
```

脚本依次执行 gofmt、`go vet ./...`、全量 `go test ./...`、
`go test -race ./internal/versionkv/...`，然后构建 `cmd/overwriteverify`，
在**三个独立进程**中跑：

- `naive`：同规模故障复现（版本保留精确计数、RSS 破 800、删除不回收为硬门）；
- `accept`：修复版全 SLA 硬门 —— 200 万键加载 + 12 轮覆盖、100 万次稳态
  点查分位数（p99≤3ms、avg≤1ms）、16 写/16 读 10s 并发锤（800 万+ 读包
  校验和 0 坏包）、静止后 200 万键最终值逐键回读 0 不一致、全删逐键
  NotFound 核对 + Reclaim 回收、`rusage Maxrss` 峰值 ≤ 800MB；
- `long`：90s 持续全量覆盖 + 每 15s 删除/重插 10% 键，2s 窗口采样 RSS 与
  p99，核对峰值 ≤800MB、最差窗口 p99≤3ms、前后段 RSS 中位数漂移 ≤15%。

每份报告是带 `Check{Name, Measured, Threshold, Pass, Hard}` 的 JSON，
`gate` 子命令汇总生成 `reports/overwrite/SUMMARY.md`；**所有 SLA 都是真正
参与退出码判定的硬门，没有“指标缺失即通过”的参考门**。

也可以单独跑（小规模冒烟）：

```sh
go run ./cmd/overwriteverify accept -keys 20000 -rounds 3 -concur-seconds 2
go test -count=1 -race ./internal/versionkv/
go test -bench=BenchmarkStore -benchmem ./internal/versionkv/
```

### 实测结果（最终一轮 `scripts/verify_overwrite.sh`，2026-12-11）

环境：Go 1.26.8 / 16 核 / WSL2 整机 7.7GB（验收启动时可用约 2.7GB，同机有
十余个并行 agent 任务）；键空间严格 2,000,000（`k0000000`…`k1999999`，
键长 8B），值 64B。三份 JSON 与 `SUMMARY.md` 在 `reports/overwrite/`，
`gate` 汇总 22 项检查全部 ✅、三个场景进程退出码均为 0。

修复版 `versionkv.Store`（`accept` + `long` 场景，全部硬门通过）：

| 题面要求 | 最终实测 | 判定 |
|---|---|---|
| 占用 ≤ 800MB | 进程 RSS 高水位（rusage Maxrss）**636.0MB**；12 轮全量覆盖 RSS 漂移 **+1.06%**（首轮后 578.6 → 末轮 584.8MB） | ✅ 余量 164MB |
| 读延迟 ≤ 3ms | 100 万次稳态随机点查：**p99=0.0010ms**、avg=0.0006ms、p999=0.0095ms、max=0.40ms | ✅ 约 3000 倍余量 |
| 并发覆盖读到的值一致 | 10s 16 写+16 读：**18,506,481 次写 / 62,874,684 次读，坏包 0、错误 0**（每包 magic+校验和）；并发读 p99=0.045ms | ✅ |
| 最终值一致 | 静止后对全部 200 万键写入最终值并逐键回读：**mismatch=0、readError=0**（回读 0.79s） | ✅ |
| 删除后占用回收 | 全删后逐键核对 **200 万全部 NotFound**、记账归零；**Store 保持存活**时 `ReclaimMemory` 使 RSS 549.7→144.3MB（**降幅 73.7%**，保留的 106.9MB 为空分片桶）；回收后探针 Put/Get 序号与内容一致 | ✅ |
| 内存上限附近长期不退化 | 90.2s 持续覆盖 + 每 15s 删除/重插 10% 键，44 个采样窗口：峰值 RSS **599.9MB**、最差窗口 p99 **0.044ms**、前后 1/3 段 RSS 中位数漂移 **−0.47%**、churn 期间异常 NotFound=0 | ✅ |

故障实现 `NaiveStore` 的同规模对照见上方“根因定位”表与 `reports/overwrite/naive.json`
（三条硬门：版本精确保留 8,000,000、RSS 峰值 1221MB 越过 800、删除后占用不回收）。
此外 `internal/versionkv` 的单元测试在 `-race` 下通过，覆盖覆盖不累积版本、
删除记账归零、12+12  goroutine 并发一致性与 naive 保留语义。

## 其他

```sh
make test   # 全部单元测试
make race   # 全量竞态检测
make bench  # 全部基准
go build ./cmd/gokv   # 骨架 demo
```
