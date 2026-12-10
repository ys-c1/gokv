# gokv

LSM 风格存储引擎骨架：内存表、预写日志、SSTable、布隆过滤器、压缩合并。

| 包 | 职责 |
|---|---|
| `internal/model` | 共用类型与错误 |
| `internal/memtable` | 有序内存表，写入与区间扫描，容量统计 |
| `internal/wal` | 追加写日志，带校验和，可重放与截断 |
| `internal/bloom` | 布隆过滤器，误判率参数化 |
| `internal/sstable` | 有序块文件读写，支持按 key 二分查找 |
| `internal/compact` | 多路归并、墓碑清理、分层选择 |
| `internal/compress` | 压缩采样选择（`Sample`/`Pick`）与本题新增的块级自适应压缩写路径：LZ4/flate/直通三种 codec、块帧 CRC、分片缓冲、后台 worker 池、原子计数、容器文件 |

## 本题：压缩打开后单条写入 12μs→58μs、占用 92%、压缩率仅 1.1 倍（UID reczz28juXWUa7wZ，地狱）

### 题面现象

压缩开关打开后，单条写入的处理时间从 12μs 升到 58μs，压缩处理占用 92%，
而压缩率只有 1.1 倍；作为退路关掉压缩，磁盘占用涨到约 3 倍。验收终值：

- 单条处理耗时 ≤ 25μs；
- 常驻内存 ≤ 512MB；
- 处理占用 ≤ 60%；
- 压缩率 ≥ 1.8 倍；
- 磁盘占用 ≤ 2 倍；
- 读到的一致；
- 并发写入时占用/字节计数正确；
- 可压缩性极低这一边界上长期运行不退化。

### 根因定位

题面里的坏路径在 `internal/compress/legacy.go` 的 `LegacyCompressor` 中被
忠实复现，四个机制叠加解释了全部现象：

1. **压缩粒度是单条记录**：每条记录各自开一个 gzip 流，跨记录的重复键前缀、
   固定 schema 骨架完全用不上。短记录里每条带 40B 唯一高熵 token，单条 gzip
   只能压掉骨架的少量重复，再加上每流 ~18B 的 gzip 头/CRC/尾开销，压缩率
   落在 1.01 倍附近（本轮 20,000 条同构负载实测 `legacyRatio=1.0093x`，
   与题面 1.1 倍同构）。
2. **最重的级别 + 每次新建编码器**：固定 `gzip.BestCompression`（level 9），
   且每条记录都新建 `bytes.Buffer` 与 `gzip.Writer`、不复用。基准里
   `BenchmarkLegacyPerRecord_220B` 达到 **159μs/op、814KB 分配/op、20 次
   allocs/op**——大头是 level 9 编码器内部哈希表随每次调用重新分配与初始化，
   而不是那 200 字节的压缩本身。
3. **压缩在前台写路径上同步执行**：一条写的延迟就是一次完整压缩的延迟，
   单 goroutine 压测下压缩计时占循环墙钟 **99.3%**（题面 92%）；p50
   39.3μs、avg 87.5μs，在本机共享负载下尾部被调度/GC 放大到毫秒级，
   方向与题面 12→58μs 的退化一致（绝对值受同机十余个并行任务影响）。
4. **“关压缩涨 3 倍”是块压缩与裸数据的差距**：坏的逐条路径只拿到 1.01 倍，
   关不关差不多；真正的块级压缩在同一负载上能到 2.36 倍，因此“关掉好的
   块压缩”相对压缩后文件的磁盘倍数实测为 **2.48x**（`accept.disk_off_over_compressed`，
   冒烟规模 2.61x），与题面“涨 3 倍”的观测同构。

### 修复设计（`internal/compress` 管线）

对症的修法不是换一个更快的 gzip 级别，而是把压缩从“逐条同步重编码”改成
“**块级、自适应、后台化**”：

- **块级压缩利用跨记录上下文**：记录先按 `[u32 keyLen][key][u32 valLen][value]`
  分帧，8 个按 key FNV-1a 哈希的分片各自累积到 ~4KB 成块；一个块容纳约
  23 条 160B 记录，相邻键前缀与重复 JSON 骨架进入同一压缩上下文。主负载
  实测 LZ4 压缩率 **2.36x**。
- **自研 LZ4 块编解码器（`lz4.go`，零依赖）**：贪心 + 4 字节乘法哈希，
  哈希表用 `sync.Pool` 复用并在取用后清空；严格按 LZ4 块格式的尾部约束
  （匹配起点距尾 ≥12、最后 5 字节留给纯字面量序列）编码。开发期用系统
  liblz4 1.10（ctypes/C 双路）对 400 个随机/游程/文本/混合语料做交叉
  解压，全部逐字节还原；正式测试保留了与 liblz4 产物一致的已知答案向量
  （8 个 `a`、800 个 `a` 的精确线字节）和损坏拒绝用例。基准
  `BenchmarkLZ4Encode_4K_Compressible` ≈ 3.9μs/块、1.05GB/s。
- **自适应 codec 与高熵直通**：`PolicyAuto` 先试 LZ4，若产物仍 > 原始
  95% 就改存 `CodecNone` 原始块（只付一次快速探测，不硬压、不膨胀）；
  另有 stdlib `compress/flate` BestSpeed 与 `PolicyBest` 供校准。
  512B 高熵记录的块实测 LZ4 产物/原始 = 0.958，正好越过阈值走直通；
  40s 长稳里 12,272 个块全部 `none/fallback`、`lz4=0`。
- **块帧带 CRC32 与长度**（`block.go`）：`GCB1` 头含 codec id、rawLen、
  覆盖帧头+载荷的 CRC32；任何截断/翻位都在 `DecodeBlock` 明确返回
  `ErrCorrupt`，不会把错误内容当正常值读。容器文件（`container.go`）
  为 `GOKVCMP1` 头 + `[u32 帧长][块帧]` 顺序拼接，支持流式 `ForEachRecord`
  全量回读。
- **前台不做压缩**：`Write` 只做分帧拷贝、分片锁和有界队列投递；4 个后台
  worker 执行密封，队列满时写入阻塞形成背压。于是前台单条 p99 实测
  **1.75μs**（30 万样本，门 25μs，约 14 倍余量）；摊到每条记录的密封
  成本 **509ns**（门 25,000ns）。对照旧路径 159μs/条，这是约 300 倍的
  单条压缩成本下降。
- **并发计数精确**：`Writes/LogicalBytes/FrameBytes/Blocks/
  RawBlockBytes/CompressedBytes/SealNs/各 codec 块数/FallbackRaw/Errors`
  全部原子更新，`Snapshot()` 一次读取一致快照。验收里 16 写者 ×5000
  = 80,000 次并发写后，写入数、逻辑字节（与写者独立累加一致）、压缩字节
  （原子记账 == 遍历留存帧长度之和）三条路径全部对齐；`go test -race`
  覆盖 16 写 + 4 读的并发锤。
- **读一致性**：每条验收记录自带 magic、(writer,seq,kind) 与异或校验和，
  且内容是身份的纯函数；accept 全量回读 300,000 条逐字节重算比对
  0 不一致，并发读者在写入期间校验了 258,984 个记录包 0 坏包；long
  结束后 98,157 条高熵记录全扫 0 不一致。
- **有界内存与长稳**：落盘场景不开块留存，内存只与分片缓冲（8×4KB）、
  有界队列（256 块）和 worker 有关；验收进程设 `debug.SetMemoryLimit(448MB)`，
  accept 峰值 RSS（rusage Maxrss）**25.9MB**、long **9.5MB**，远低于
  512MB 门。40s 高熵长稳分 8 个 5s 窗口：每窗口 p99 12.8–15.0μs、
  压缩车道占用 ~0.0013、RSS 8.4–9.4MB；前后段 RSS 中位数漂移 **+3.4%**
  （门 +15%），后段平均延迟相对前段 **−11.3%**（无退化）。

包内原有的 `Sample`/`Pick` 选择器与 `TestPick` 原样保留；新增的
`cmd/compressverify calibrate` 在真实 4KB 块上测三种 codec 的耗时与
压缩率，组装成 `[]Sample` 后调用 `Pick` 在 25μs/条预算内选方案
（本轮 LZ4 2.59x/199ns 每条等价、flate 2.67x/1584ns，Pick 选压缩率
最低且在预算内的 flate；生产管线默认 Auto+LZ4 是因为它在高熵边界会
直通、且延迟余量最大）。

### 一键验收

```sh
make verify-compress
# 或 bash scripts/verify_compress.sh
```

脚本依次执行 gofmt、`go vet ./...`、全量 `go test ./...`、
`go test -race ./internal/compress/...`、compress 基准、构建
`cmd/compressverify`，然后在三个独立进程跑：

- `bad`：旧逐条 gzip level9 故障复现（5 条复现硬门证明症状存在）；
- `accept`：30 万主负载 + 16 写者/8 读者并发锤，13 条 SLA/一致性/
  计数/内存硬门；
- `long`：40s、8 窗口、100% 512B 高熵负载，窗口级延迟/占用/RSS 与
  漂移硬门；
- `calibrate`：codec 采样 + `Pick`；
- `gate`：汇总三份 JSON 为 `reports/compress/SUMMARY.md`，任一硬门失败
  退出非零。所有 Check 都带 `Measured/Threshold/Pass/Hard` 落盘 JSON，
  没有“指标缺失即通过”的门。

小规模冒烟：

```sh
go run ./cmd/compressverify bad -records 3000
go run ./cmd/compressverify accept -records 20000 -concur-writers 8 -concur-per-writer 1000
go run ./cmd/compressverify long -seconds 8 -window 2 -value-bytes 512
go test -count=1 -race ./internal/compress/
go test -bench=. -benchmem ./internal/compress/
```

### 最终实测（`scripts/verify_compress.sh` 全量一轮，2026-12-11，Go 1.26.8 / 16 核 / WSL2 整机 7.8GB、启动可用 2.7GB，同机有并行任务）

| 题面要求 | 最终实测 | 判定 |
|---|---|---|
| 单条处理 ≤ 25μs | 新管线前台 Write p99=**1.745μs**、avg=0.249μs（30 万样本）；摊条压缩成本 509ns；旧坏路径 p50=39.3μs、avg=87.5μs、基准 159μs/op | ✅ 余量 14 倍 |
| 常驻内存 ≤ 512MB | accept 进程 rusage Maxrss=**25.9MB**；long=9.5MB；软上限 448MB | ✅ |
| 处理占用 ≤ 60% | accept 压缩 worker 车道平均占用 **0.150**；long 各窗口 ~0.0013；旧路径 0.9935（题面 92%） | ✅ |
| 压缩率 ≥ 1.8 倍 | 主负载 **2.363x**（文件口径 2.357x，13,048 个 LZ4 块）；calibrate 块上 LZ4 2.59x | ✅ |
| 磁盘占用 ≤ 2 倍 | 容器文件/逻辑字节=**0.424x**；同一负载关压缩/开压缩=**2.48x**（题面“关压缩涨 3 倍”的对照） | ✅ |
| 读到的一致 | accept 全扫 300,000 条 0 不一致；并发期 258,984 个读包 0 坏；long 全扫 98,157 条 0 不一致；块 CRC 损坏显式报错 | ✅ |
| 并发写入计数正确 | 80,000 次并发写：Writes/LogicalBytes/CompressedBytes 三条独立核对全部相等，Errors=0；`-race` 通过 | ✅ |
| 低可压缩边界长期不退化 | 40s/8 窗口 98,157 条 512B 随机记录：12,272 块全部直通；窗口 p99 12.8–15.0μs；RSS 漂移 +3.4%；延迟漂移 −11.3%；计数与回读全对 | ✅ |

三份 JSON 报告、各步骤日志与 `SUMMARY.md` 在 `reports/compress/`；
`make verify-compress` 可在同一仓库一键复现（规模可用 `CV_RECORDS`、
`CV_LONG_SECONDS` 等环境变量调整，`MIN_MEM_AVAILABLE_MB=0` 可跳过内存预检）。

## 其他

```sh
make test   # 全部单元测试
make race   # 全量竞态检测
make bench  # 全部基准
go build ./cmd/gokv   # 骨架 demo
```
