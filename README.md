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

## manifest 重启一致性（工单 reczz28jocfoJUsl）

针对“重启后文件列表比磁盘多出 6 个已删除文件、少 2 个在用文件、读失败率 1.2%，
编辑日志尾部有半条记录”的工单，`internal/manifest` 在原有内存版本表之外新增了
磁盘支撑的恢复路径：

- `internal/manifest/journal.go`：`MFJ1` 魔数 + 长度 + CRC32 的帧式编辑日志。
  `ScanJournal` 对短帧头、长度越界、载荷截断、CRC 不符、载荷解码失败统一在
  边界停止并给出最后一致偏移 `GoodLen`；`TruncateJournal` 截断半记录并 fsync，
  重启即恢复到上一个一致状态。
- `internal/manifest/store.go`：`Store.OpenStore` 两段式恢复——先截断/重放日志
  一致前缀，再扫描 `files/` 真实目录对账：磁盘有清单无的文件补登（Adopted），
  清单有磁盘无的条目剔除（Evicted），补偿编辑按名字排序追加并逐条 fsync。
  对账确定性、幂等，多轮重启哈希恒定不漂移；`ReadFile` 以清单为准，清单外名字
  返回 `model.ErrNotFound`；文件名经 `SafeName` 防路径穿越；并发安全。
- `internal/manifestcheck`：与工单同构的端到端验收场景（26 稳定文件 + 6 幽灵 +
  2 缺失 + 尾部半帧 + 10000 次读中 120 次幽灵读 = 1.2% 的旧路径对照），
  含 10 轮重启、占用对照、启动计时与 10 条硬门槛，输出 JSON/Markdown 报告。
- `cmd/manifestcheck`：验收驱动，门槛不过时非零退出。

一键验收（gofmt、`go vet ./...`、全量测试、`-race`、端到端门槛与报告）：

```bash
bash scripts/verify_manifest.sh
# 或
make manifest-verify
```

报告生成在 `reports/manifest-acceptance.json` 与 `reports/manifest-report.md`，
测试日志在 `reports/go-test-manifest.log`、`reports/go-race-manifest.log`、
`reports/manifest-acceptance.log`。包内单元测试：

```bash
go test ./internal/manifest/... ./internal/manifestcheck/... -count=1
```
