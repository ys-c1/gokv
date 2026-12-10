# gokv

LSM 风格存储引擎：内存表 + 预写日志 + SSTable + 布隆过滤器 + 压缩合并，
带磁盘配额与崩溃恢复。

| 包 | 职责 |
|---|---|
| `internal/model` | 共用类型与错误（含统一的 `ErrNoSpace`/`ErrClosed` 哨兵） |
| `internal/memtable` | 有序内存表，写入与区间扫描；失败零副作用，区分墓碑/不存在 |
| `internal/wal` | 单帧原子追加写，带 CRC；失败截断、尾部破损可修复、可重置 |
| `internal/bloom` | 布隆过滤器，误判率参数化，支持序列化嵌入 SST |
| `internal/sstable` | v2 块文件：块级 CRC + 索引块 + 布隆块 + 定长页脚；临时文件 + 原子 rename；冷启动只读元数据，数据块按需缓存 |
| `internal/compact` | 多路 K 路归并（保留墓碑）、底层墓碑清理、分层选择 |
| `internal/db` | 引擎：配额预留、WAL 确认写、flush/compact、统一错误码、监控计数 |

## 可靠性约定

- **写入原子性**：`Put/Delete` 先写 WAL 并 `fsync`，确认后才改内存表。
  WAL 单帧单次 `Write`、失败即截断回原偏移，失败写入不留半截记录；
  内存表 `Put` 超限时状态与字节计数不变。空间不足一律返回
  `errors.Is(err, model.ErrNoSpace)`（系统 ENOSPC/EDQUOT 也归一映射），
  错误码在任何边界上稳定。
- **配额与回收**：按 WAL 帧字节预留，达 90% 高水位主动 flush + compact；
  底层压缩丢弃墓碑与旧版本回收空间，硬限之外的写入明确拒绝。
- **崩溃恢复**：启动时修复 WAL 尾部残缺帧（未 fsync 的记录本就未确认）、
  清理 `.tmp` 孤儿文件、重放完整帧；SST 走临时文件 + fsync + 原子 rename
  + 目录 fsync，不会出现半成品覆盖旧文件。
- **读路径**：内存表 → 从新到旧 SST；布隆短路未命中，数据块二分定位、
  带容量受限的块缓存。

## 监控计数

`db.Stats()` 返回成功/失败/空间拒绝次数、flush/compact 次数、SST 文件数、
磁盘占用与配额；`Stats.FailureRate()` 直接给出失败率。

## 指标（本机测试，见 `internal/db/db_test.go`）

- 冷启动 2 万条：约 35µs（要求 < 5s），启动只需读页脚/索引/布隆
- 点查 p99：约 10µs（要求 < 30ms）
- 1% 空间边界持续 2000 次混合写：失败率 0，成功写入重启不丢
- 配额压测：所有失败均为 `ErrNoSpace`，成功写入值完整、占用不破硬限

## 命令

```
make test   # go test ./...
make bench  # go test -bench=. -benchmem ./...
```
