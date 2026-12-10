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

其余 `internal/*` 是一题一模块的独立练习包（缓存、统计、限流、各故障注入点等），各自带测试。

## 自适应预取（`internal/prefetch`）

低顺序度随机读下固定深度 64 盲预取会造成 89% 预取块浪费、约 700MB 常驻并挤出有用缓存。`prefetch.Engine` 用顺序流识别 + 利用率反馈动态调整深度（默认起点 1、天花板 64、目标利用率 0.4），配合 200MiB 字节预算 LRU、并发安全计数恒等式、CRC 与写失效一致性，把 ρ≈0.05 负载下的预取利用率稳定在 0.53 以上、常驻钉死在 200MB 内、p99 读延迟约 1.3ms。

```bash
make verify-prefetch          # race 测试 + 全仓库测试 + SLO 门禁验证器
go run ./cmd/prefetchverify   # 输出 artifacts/prefetch-verify/summary.json
```

设计、实测数字与根因见 [PREFETCH_REPORT.md](PREFETCH_REPORT.md)。
