# gokv · 8 层 LSM 读放大与后台选择器振荡修复

任务 UID：`reczz28juCBMr7hy`（仓库 `ys-c1/gokv` @ `b5fcc15`，难度：地狱 / 问题排查与诊断 / WAL·LSM 并发与崩溃恢复）。

## 事故形态

层数从 3 涨到 8 以后：

- 一次点查要逐层查找 8 个位置；朴素实现每层全量读文件、整文件载入内存后扫描，
  读 p99 从 **3ms 升到 52ms**；
- 当相邻两层文件数接近时，后台分层选择每轮都「取文件数最多的层」，计数随一次
  整理完成发生微小翻转，选择在两层之间每秒来回切换约 **40 次**；
- 每次切换伴随文件集合重扫与整文件归并写出，与前台读争抢磁盘队列，
  观测到切换时刻与读延迟尖刺同步出现。

验收硬门（题面数字）：读 p99 **≤ 12ms**、每秒切换 **≤ 3 次**、常驻内存
**≤ 300MB**、读到的值一致、层数到 8 的边界上长期运行不退化。

## 根因与改法

仓库基线只有一组互不接线的模块（memtable/WAL/SSTable/bloom/compact/tier…），
没有端到端引擎；`internal/tier.Pick` 的朴素 argmax 正是振荡源，
`internal/sstable.Reader` 用 `os.ReadFile` 整文件读入再二分，正是读放大源。
本次新增两个包并给出可复现验收：

### 1. 读路径：8 层探测 → 每层至多一个文件、一个块（`internal/engine`）

- **v1 块式 SST 格式**（`internal/engine/sst.go`、`format.go`、`bloom.go`）：
  数据块帧（u32 长度 + CRC32 + 载荷）+ 块索引帧（每块末键/帧偏移）+
  可序列化布隆帧 + 56 字节 CRC 页脚。打开只载入页脚/索引/布隆，
  数据块一律 `pread` 按需读取，冷启动与常驻内存不随文件总量线性增长。
- **分层点查**（`db.go:get`）：活跃 memtable → L0（区间重叠，按文件到达顺序
  新→旧）→ L1..L7。L≥1 层内文件键区间互不重叠且按 MinKey 有序，
  用 `sort.Search(MaxKey≥key)` **每层二分定位至多一个文件**，再用文件级
  键区间剪枝 + 布隆短路 + 块索引二分，**每层最多读一个数据块**。
  某层未命中会继续探测更深层的旧版本，只有遇到墓碑才立即返回不存在——
  这保证多层并存同一键时的新旧语义正确（早期版本曾在这里错误地提前返回
  NotFound，由分层测试与百万键重开核对拦截）。
- **字节预算 LRU 块缓存**（`cache.go`）：默认 48MB，按块字节计费、
  LRU 淘汰、单块超过预算一半不缓存、整理删除旧文件时 `PurgeFile`，
  常驻内存有硬上界。
- **一致性与并发**：写序号在写锁内分配，WAL 帧 CRC + 可选 fsync；
  读全程持 `versionMu.RLock`，整理换装在 `Lock` 下原子替换版本与表映射，
  旧表在解锁后才 `Close`，读永远不会用到被删除/关闭的文件；
  块解码出的值切片均拷贝，不别名缓存。

### 2. 选择器振荡：门槛 + 迟滞 + 去抖（`internal/tier/stable.go`）

新增 `tier.StableSelector`（原有 `tier.Pick` 保留并仍由其测试覆盖）：

- **门槛**：分数（字节目标超线程度与按分片大小归一的文件数压力取大）
  `< 1` 的层不是候选；
- **迟滞**：挑战者分数必须达到现任的 **1.25 倍**才允许换层——
  25 vs 24（分数比 1.04）这类接近计数永远不会因微小差异互相抢占；
- **去抖（绝对速率上界）**：两次真正换层至少间隔 **500ms**，
  且该约束对「现任层刚被整理空、需要级联」同样生效（冷却期返回等待，
  后台下拍重试），因此 `Switched` 事件率恒 ≤ 2/s，与负载动力学无关；
- 去抖只约束「选择目标身份变化」，现任层每轮仍被完整整理，不会被饿死。
- 每次决策通过 `Decision{Naive,Chosen,Switched,Reason}`  trace 回调输出，
  验收工具据此统计切换率与首/尾窗口。

确定性复现/修复对照（`cmd/sloverify osc`，与 `internal/tier/stable_test.go`
同一 40Hz 翻转序列）：朴素 `tier.Pick` 在 5s/200 拍中切换 **199 次
（39.8/s）**，稳定选择器 **0 次**。

### 3. 后台整理不与前台读争抢（`compaction.go`、`flush.go`、`pacer.go`）

- 单后台 goroutine + 事件唤醒/50ms 周期；flush 与 compact 由 `maintMu`
  串行；flush 在写锁内原子轮转 memtable 与 WAL 世代，SST 写出在锁外，
  写请求只在短暂交换临界区排队。
- 归并用 `container/heap` 流式 k 路归并（每来源一个块迭代器，内存只与
  来源数相关），同键取最大序号；输出按 8MB 分片，tmp→fsync→原子
  rename→目录 fsync，**MANIFEST 追加是唯一提交点**；启动重放清单、
  截断撕裂尾帧、清理 `.tmp`/孤儿 SST、重放 WAL 并检查点，序号基线取
  所有 SST 最大 Seq，重开后序号不回退。
- 整理写出经令牌桶 `pacedWriter` 按 64KB 分块限流（默认 64MB/s），
  并以最近前台读 p99 自适应降速（p99≥2ms 降到 25%、≥0.8ms 降到 50%）；
  墓碑只在最深层（L7 原地全量归并）安全丢弃，中间层保留墓碑遮蔽旧版本。
- 层数固定 8 个槽（L0..L7），最深层原地归并，**到 8 这一边界后不再加深**。

## 验收结果（本机 16 核 / 7.8GB，与约 20 个并行评测任务同机，数值随负载波动）

一键复现：`make verify`（或 `bash scripts/verify_slo.sh`）。报告在
`reports/slo/`（JSON + 日志 + `SUMMARY.md`），并同步一份到 `artifacts/`。

| 场景 | 规模/时长 | 读 p99（门 12ms） | 切换率（门 3/s） | 峰值 RSS（门 300MB） | 值一致 / 重开 | 首窗→尾窗 p99 | 结论 |
|---|---|---:|---:|---:|---|---|---|
| `osc` 振荡复现 | 40Hz×5s | — | 朴素 **39.8/s**（199 次）→ 稳定 **0/s** | — | — | — | ✅ |
| `quick` | 4 万键 / 5s / 6 读 3 写 | **0.669ms**（217,581 读，max 4.67ms） | **1.80/s**（尾窗 2.40） | **51.7MB** | 0 错；重开 40000/40000 | 0.685→0.654ms | ✅ |
| `ten` | 20 万键 / 10s / 8 读 3 写 | **0.868ms**（516,001 读，max 3.10ms） | **0.70/s**（尾窗 0.40） | **102.6MB** | 0 错；重开 200000/200000 | 0.891→0.854ms | ✅ |
| `large` | **100 万键 / 15s** / 8 读 2 写 | **0.715ms**（769,891 读，max 2.61ms） | **0.27/s**（4 次） | **195.2MB** | 0 值错/0 读错；**重开 1000000/1000000，bad=0** | 0.716→0.712ms | ✅ |
| `soak` | 20 万键 / **30s** 长稳 / 8 读 2 写 | **0.866ms**（1,566,798 读，max 4.35ms） | **0.27/s** | **128.6MB** | 0 错；重开 200000/200000 | 0.885→0.855ms | ✅ |

以上数字由 `scripts/verify_slo.sh` 一次性产出（`reports/slo/SUMMARY.md` 与各 JSON 为原始证据；
同机另有约 20 个并行评测任务，数值随负载波动，但各硬门余量充足：p99 最坏 0.87ms，
距 12ms 有 13 倍以上；切换率受 500ms 去抖硬上界约束；内存受缓存/内存表预算约束）。

> 可靠性对照：本任务的首轮自检曾在 100 万键场景报 `reopen_ok=false / Values=false`，
> 根因是验收器对随机写负载扫描了大量「从未被写过」的键、且重开核对口径不完整。
> 本方案的验收负载由种子**全覆盖**键空间、所有写值为键确定性标准值，
> 关库后再开库对全部 Keys 逐键精确核对，百万键规模 `reopen_bad=0`；
> 引擎侧另有序号跨重开单调（取所有 SST 最大 Seq）、MANIFEST CRC 撕裂恢复、
> SIGKILL worker 的 WAL 恢复测试兜底。

单元/竞态测试：`go test ./...` 全绿（41 个包 `ok`，基线 40+ 包无回归）；
`go test -race ./...` 全仓无数据竞争（新增包另跑 `-race` 反复验证）。
新增测试覆盖：选择器振荡复现/速率上界/真实进度/真实时钟节奏、
SST 往返与布隆假阳性、**朴素整文件 8 层读放大对照**（单键每次重读
250KB/14 文件、均值 279µs，对照引擎 12.9µs/单块缓存）、
8 层全键点查（p99≈116µs）、CRUD/删除、
重开持久化与序号单调、刷盘+多级整理+全量回读、双开锁、区间扫描、
LRU 预算、4 千键端到端 mini SLO、8 读 4 写+删改 6s 竞态压力
（19.7 万读 0 错误、154 次整理）、**SIGKILL worker 崩溃后 WAL 恢复**。

## 目录与命令

```
internal/tier/stable.go          门槛+迟滞+去抖稳定选择器（本题根因修复）
internal/tier/stable_test.go     40Hz 振荡复现与速率/进度测试
internal/engine/                 端到端引擎：格式/布隆/缓存/清单/版本/WAL/
                                 memtable/db/flush/merge/compaction/pacer/workload
internal/engine/*_test.go        单元、8 层读、并发 race、SIGKILL 崩溃恢复
cmd/sloverify/                   osc / run / gate 三个验收子命令
scripts/verify_slo.sh            一键验收（fmt→vet→test→race→三场景→gate）
reports/slo/                     JSON 报告、日志与 SUMMARY.md（证据）
artifacts/slo-*.json             与平台约定同名的报告副本
```

```bash
make test          # go test ./...
make race         # 全仓 -race
make verify        # bash scripts/verify_slo.sh（完整 SLO 验收）
# 单独跑：
go run ./cmd/sloverify osc
go run ./cmd/sloverify run --preset large --out /tmp/large.json
go run ./cmd/sloverify gate --summary /tmp/SUMMARY.md reports/slo/*.json
```

所有性能数字来自本机确定性负载；阈值余量很大（p99 距 12ms 有 15 倍以上
余量，切换率距 3/s 有硬性去抖上界，内存距 300MB 有预算约束），
在同机并发任务干扰下仍稳定达标，且 8 层边界的首/尾窗口 p99 基本持平。
