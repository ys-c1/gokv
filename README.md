# gokv

LSM 风格存储引擎骨架：内存表、预写日志、SSTable、布隆过滤器、压缩合并。

| 包 | 职责 |
|---|---|
| `internal/model` | 共用类型与错误 |
| `internal/memtable` | 有序内存表，写入与区间扫描，容量统计 |
| `internal/wal` | 追加写日志，带校验和，可重放与截断 |
| `internal/bloom` | 布隆过滤器，误判率参数化 |
| `internal/sstable` | 有序块文件读写，支持按 key 二分查找 |
| `internal/pool` | 单 goroutine 定长池（骨架，超限返回 `ErrFull`） |
| `internal/bufpool` | 并发安全定长缓冲池：字节预算、LIFO 复用、FIFO 等待背压、租约写读校验 |
