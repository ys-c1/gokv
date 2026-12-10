# gokv

LSM 风格存储引擎：内存表、预写日志、SSTable、布隆过滤器、压缩合并，
并在骨架包之上补了一套支持**位点一致快照导出**的引擎。

| 包 | 职责 |
|---|---|
| `internal/model` | 共用类型与错误 |
| `internal/memtable` | 有序内存表，写入与区间扫描，容量统计 |
| `internal/wal` | 追加写日志，带校验和，可重放与截断 |
| `internal/bloom` | 布隆过滤器，误判率参数化 |
| `internal/sstable` | 有序块文件读写，支持按 key 二分查找 |
| `internal/compact` | 多路归并、墓碑清理、分层选择 |
| `internal/engine` | 引擎：WAL + 内存表 + 多版本段文件，位点快照读、流式一致导出、后台刷盘/压缩、崩溃恢复 |
| `cmd/exportcheck` | 导出一致性验收工具（`fixed` / `buggy` 两种实现对照） |
| `cmd/exportbench` | 只测引擎导出的耗时与内存（不含外部核验数据） |

## 导出一致性

事故现象：导出到 60% 处有 240 条记录与同时刻读到的值不一致；导出耗时
25 分钟、内存峰值 4GB。根因在于旧导出路径：

- 没有位点概念：枚举键和逐键读“当前值”发生在不同时刻，导出期间并发
  写入会改变结果（`cmd/exportcheck -mode buggy` 可复现数十万条不一致）；
- 把所有键值物化到 map 再排序，内存随数据量线性增长；
- 排序用 O(n²) 插入排序，数据量一大耗时呈平方级增长。

修复后的导出口径：

- **导出先钉住位点**：`Export` 在锁内取内存表不可变视图、不可变内存表
  与段文件租约，并登记快照钉住；所有来源只保留 `LSN <= 位点` 的版本，
  每个键取位点处最新版本，墓碑不导出。导出期间的并发写入只影响更晚的
  位点，因此结果与位点严格一致。
- **流式归并**：每个来源一个顺序读缓冲，k 路归并只持有各来源当前一条
  记录；记录流式写出，内存与数据规模无关（400k/1M/3M 键导出堆峰值
  分别为约 125MB/295MB/约 150MB，进程 RSS 远低于 800MB）。
- **压缩保留位点历史**：压缩按“存活快照的最小位点”回收版本：保留该位点
  之前的最近基线 + 该位点之后的全部版本，所以钉住的快照在压缩后仍可读；
  没有钉住时只保留最新版本，是长期运行不退化（段数、文件句柄、内存都有界）
  的前提。
- **边界写不丢**：WAL 先于内存表落盘，`Close` 先等工作协程退出再刷剩余
  内存表并登记清单；重开时按清单加载段、按代次重放 WAL，已确认的写与
  墓碑都能恢复。

## 运行

```sh
make test
make bench

# 400k 键一致性验收（fixed 应 PASS，buggy 应 FAIL 复现事故）
go build -o /tmp/ec ./cmd/exportcheck
/tmp/ec -keys 400000 -val-bytes 128 -rounds 3 -writers 4 -mem-mb 16 -no-history \
        -report artifacts/ec-fixed.json -dir /tmp/gokv-ec
/tmp/ec -keys 400000 -val-bytes 128 -rounds 2 -writers 4 -mem-mb 16 -mode buggy \
        -report artifacts/ec-buggy.json -dir /tmp/gokv-ecb

# 1M 键规模
/tmp/ec -keys 1000000 -val-bytes 128 -rounds 3 -writers 8 -mem-mb 32 -no-history \
        -report artifacts/ec-1m.json -dir /tmp/gokv-ec1m
```

验收工具核对的口径（全部为硬门槛，任一不过即退出码非零）：

| 项 | 要求 |
|---|---|
| 导出结果与位点一致 | 不一致、缺失、多出、墓碑导出均为 0 |
| 耗时 | 单轮导出 ≤ 5 分钟（实测 400k 键 0.2~0.3s，1M 键 0.7s） |
| 内存 | 进程 RSS ≤ 800MB，导出阶段引擎堆峰值 ≤ 800MB |
| 边界位点 | 位点之后的写入全部可读、无丢失、位点不回退 |
| 长期不退化 | 段数有界，无并发追加轮耗时比值 ≤ 1.5 |
