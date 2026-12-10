# gokv

LSM 风格存储引擎骨架：内存表、预写日志、SSTable、布隆过滤器、压缩合并。

| 包 | 职责 |
|---|---|
| `internal/model` | 共用类型与错误 |
| `internal/memtable` | 有序内存表，写入与区间扫描，容量统计 |
| `internal/wal` | 追加写日志，带校验和，可重放与截断 |
| `internal/bloom` | 布隆过滤器：按目标误判率求参数、64MiB 预算强制、原子并发安全 |
| `internal/bloomcheck` | Bloom 工单诊断复现（退化配置/块读放大模型）与硬门槛验收 |
| `internal/sstable` | 有序块文件读写，支持按 key 二分查找 |
| `internal/compact` | 多路归并、墓碑清理、分层选择 |

## Bloom 过滤器热修与验收

工单现象：误判率 0.6%→8.4%、64MB 位图只覆盖 120000 键、命中平均多读 3 倍磁盘块。
`internal/bloom` 已按目标 FPR 重写（`NewForFPR(n, p)` 计算 m/k、默认 64MiB 预算、
双哈希探针、`atomic.Uint64` CAS 置位），`internal/bloomcheck` 用同一套实测数字做
before/after 对照并判定十条硬门槛（FPR≤1%、内存≤64MiB、p99≤4ms、并发一致、
容量附近长跑不退化、块读放大消除等）。

```bash
bash scripts/verify_bloom.sh quick   # 全量测试 + race + 量化验收（约 1 分钟）
bash scripts/verify_bloom.sh full     # 5000 万键 / 贴近 64MiB 的完整取证（数分钟）
go run ./cmd/gokv bloom-acceptance   # 直接跑验收，默认 quick，报告在 reports/
```

quick 实测（本机 16 核）：热修过滤器 FPR≈0.51%（20 万负键），过滤器 p99≈0.0002ms；
退化基线模型实测 FPR≈8.51%（工单 8.4%）、2.999 块/命中，热修路径 1 块/命中、
总块读下降 3.17 倍；4 秒并发 455 万次读零错值。数字以 `reports/bloom-report.md`
与 `reports/bloom-summary.json` 当次运行结果为准。
