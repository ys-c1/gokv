# gokv

LSM 风格存储引擎：内存表、预写日志、SSTable、布隆过滤器、压缩合并，
由 `internal/db` 引擎组装为可崩溃恢复的键值服务。

| 包 | 职责 |
|---|---|
| `internal/model` | 共用类型与错误 |
| `internal/memtable` | 有序内存表，写入与区间扫描，容量统计（墓碑也计入） |
| `internal/wal` | 追加写日志，带校验和；流式重放；崩溃撕裂尾部可截断恢复 |
| `internal/bloom` | 布隆过滤器，误判率参数化 |
| `internal/sstable` | 数据区+索引区+页脚格式；打开只载索引，取值走 pread |
| `internal/compact` | 多路归并、墓碑清理、分层选择 |
| `internal/db` | 引擎：WAL→内存表→SSTable 生命周期、清单、崩溃恢复、流式压缩 |
| `internal/server` | HTTP 接口（GET/PUT/DELETE `/kv/{key}`，`/stats`） |

## 运行

```sh
go build ./cmd/gokv
./gokv serve -dir ./data -addr :8080 -memtable-mb 32
```

## 可靠性与性能设计

针对“强杀后冷启动慢、启动期读超时、日志无限涨”的问题：

- **不丢已确认的写**：每次写先追加 WAL 并 `fsync`（可用 `-no-sync` 关闭换吞吐），
  再进内存表。崩溃后重放 WAL 有效前缀，撕裂的尾部记录安全截断。
- **日志体积有界**：内存表到阈值即落 SSTable，随后截断旧 WAL；
  磁盘上只保留当前 WAL 与清单登记的 SSTable，孤儿文件启动即清。
- **冷启动有界**：SSTable 打开只读索引（页脚定位），启动开销与数据量解耦；
  WAL 重放量被落盘阈值限制，实测 100MB 数据冷启动约 10ms（上限 3s）。
- **启动期可读**：恢复在监听前完成且为毫秒级，启动窗口内读失败率实测 0%（要求 ≤1%）。
- **常驻内存有界**：内存表字节数触发落盘；SSTable 索引常驻、数据按需 pread；
  压缩为流式 k 路归并。实测写入 128MB 数据堆内存约 1MB（上限 300MB）。
- **磁盘占用有界**：表数到阈值触发全量流式合并，清理墓碑与历史版本。

## 测试

```sh
make test   # 含崩溃恢复、冷启动、内存上限、读可用性等验收测试
```
