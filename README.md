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
| `internal/rebuild` | 单块损坏的 XOR 冗余重建：CRC 校验、分块流式重建（O(chunk) 内存）、并发计数 |
| `cmd/rebuildverify` | 重建验收门禁 CLI：正确性/边界/≤10s/≤128MB/并发计数 |

## 冗余重建验收（internal/rebuild）

针对“单块损坏后用冗余重建，旧实现产出的 4 块中 3 块与原始不一致、耗时 90 秒”的事故，
`internal/rebuild` 给出修复实现与可复现门禁：

- `Encode`：4（或任意 N）个等长数据块生成 XOR 冗余块与每块 CRC32-IEEE；空块（长度 0）合法。
- `Group.Rebuild / RebuildVerified / Restore`：`Dm = P XOR ⊕_{i≠m} Di`，8 字节字并行 XOR
  （尾部逐字节），重建后逐块 CRC 校验；`Restore` 返回独立的完整 N 块，杜绝共享缓冲别名。
- `StreamRebuild`：64KiB 分块流式重建，工作内存与块大小无关；位置相关确定性模式源支持
  超大尺度内存/耗时门禁。
- `Manager`：原子计数 `Started/Succeeded/Failed/InFlight` + WaitGroup，`-race` 下验证。
- `naive.go` 保留事故对照：`BuggyAliasRebuildAll` 复现“4 块中 3 块不一致”的别名根因，
  `SlowRebuild` 作为逐字节正确参照。

一键验收：

```bash
bash scripts/verify_rebuild.sh          # gofmt + vet + race + 全量测试 + 门禁 CLI
# 或单独运行量化门禁：
go run ./cmd/rebuildverify -out reports/rebuild/accept.json
```

最近一次本机实测（WSL2，16 核）：每块 128MiB×4 流式重建约 0.9s（门禁 10s），
进程峰值 RSS 约 26MiB（门禁 128MiB）；1040 个混合并发重建计数精确、结果全部校验一致；
17 个边界长度（0/1/7/8/9/4095/4096/4097/65535/65536/65537/1MiB 等）三路径逐字节一致。
证据见 `reports/rebuild/`。
