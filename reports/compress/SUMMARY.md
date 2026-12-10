# 压缩写路径性能修复 —— 验收汇总

任务 UID：`reczz28juXWUa7wZ`　生成时间：2026-12-11 04:21:39 CST

判定规则：每份报告的全部硬门（Hard=true）通过才算该场景通过。阈值全部取自题面：单条处理 ≤25μs、常驻/峰值内存 ≤512MB、处理占用 ≤60%、压缩率 ≥1.8 倍、磁盘占用 ≤2 倍、读到一致、并发计数正确、低可压缩边界长期不退化。

## bad-fault-repro —— PASS

| 门 | 要求 | 实测 | 阈值 | 结果 | 说明 |
|---|---|---:|---|---|---|
| bad_legacy_p50_over_budget | 修复前单条处理应越过新预算 25μs（题面 58μs） | 39.2620 us | p50 > 25us 即复现 | ✅ | avg=87.46us p99=520.80us max=1431.93us（题面现象 12→58μs） |
| bad_legacy_occupancy_high | 修复前压缩处理占用应接近饱和（题面 92%） | 0.9935 ratio | occupancy >= 0.70 即复现 | ✅ | 压缩计时/循环墙钟=99.3%；进程 CPU=1.59 核 |
| bad_legacy_ratio_poor | 修复前逐条压缩率应只有约 1.1 倍 | 1.0093 x | ratio <= 1.35x 即复现 | ✅ | 帧字节=3600000 / gzip 流字节=3566983（题面 1.1x） |
| bad_latency_regression_vs_raw | 开启（旧）压缩相对不压缩应有数量级延迟回归 | 244.9916 x | legacy avg / raw avg >= 3 | ✅ | legacy avg=87.46us vs raw avg=0.357us |
| bad_legacy_streams_decodable | 故障路径产物自身必须是合法 gzip（对照实现正确） | 207.0000 count | 抽样解码全部成功 | ✅ | 抽样 207 条 gzip 流全部可解 |
| bad_disk_off_vs_legacy_on（诊断项） | 同一负载关压缩与旧逐条压缩的磁盘比（诊断，题面“关压缩涨 3 倍”的同构对照之一） | 1.0091 x | 诊断项 | ✅ | raw-off=3680000B legacy-on=3646983B；新块压缩的关/开倍数见 accept.disk_off_over_compressed |

## accept-sla —— PASS

| 门 | 要求 | 实测 | 阈值 | 结果 | 说明 |
|---|---|---:|---|---|---|
| write_p99_latency_us | 压缩开启后单条写入的前台处理耗时 ≤ 25μs（题面终值；压缩已移到后台块级 worker） | 1.7450 us | p99 <= 25 us | ✅ | 前台 Write 样本 300000：avg=0.249 p50=0.091 p95=0.506 p999=15.470 max=308.79（不含后台块压缩等待） |
| write_avg_latency_us | 单条前台平均处理耗时留余量（工程自加严门） | 0.2490 us | avg <= 10 us | ✅ | 前台只做分帧拷贝、分片锁与队列入队 |
| compress_per_record_ns | 摊到每条记录的压缩处理成本 ≤ 25μs（旧逐条 gzip 为 58μs 量级） | 509.4287 ns | SealNs/records <= 25000 ns | ✅ | 块密封总墙钟 152828603ns / 300000 条；4 个 worker 并行 |
| compress_stage_occupancy | 压缩处理占用 ≤ 60%（题面终值；修复前单条同步路径 92%） | 0.1498 ratio | SealNs/(elapsed*workers) <= 0.60 | ✅ | 按 4 条压缩 worker 车道归一；密封累计 152.8ms / 前台运行 255.0ms；整进程 CPU=1.86 核（16 核机器） |
| compression_ratio | 压缩率不低于 1.8 倍（原始逻辑字节/压缩线帧字节，题面口径） | 2.3625 x | ratio >= 1.8 x | ✅ | logical=51600000 compressedFrames=21841400（按文件口径 2.357x）；LZ4 块=13048 直通=0 |
| disk_usage_vs_logical | 磁盘占用不超过原始逻辑数据的 2 倍（题面终值） | 0.4243 x | fileBytes/logical <= 2.0 | ✅ | 容器文件=21893600B / 逻辑=51600000B（0.424x） |
| disk_off_over_compressed（诊断项） | 关闭压缩相对块压缩的磁盘倍数（复现题面“关掉压缩涨约 3 倍”的对照） | 2.4784 x | 诊断项，期望 >= 1.8 | ✅ | accept-off.dat=54260968B vs accept-on.dat=21893600B |
| read_consistency_mismatches | 压缩落盘后全量回读，键值与写入逐字节一致 | 0.0000 count | mismatch = 0 | ✅ | 扫描 300000 条记录 / 13048 块；内容不一致=0 校验和坏包=0 |
| concur_writes_counter_exact | 并发写入时写入计数精确（16 写者 × %d） | 80000.0000 count | Writes == %d | ✅ | 期望 80000，原子计数=80000 |
| concur_logical_bytes_counter_exact | 并发写入时逻辑字节记账精确 | 13840000.0000 bytes | LogicalBytes == sum(key+value) | ✅ | 记账=13840000 独立累加=13840000 |
| concur_compressed_bytes_counter_exact | 并发写入时压缩字节记账等于实际帧长之和 | 7065671.0000 bytes | CompressedBytes == sum(frame len) | ✅ | 原子记账=7065671 遍历帧求和=7065671 |
| concur_errors_zero | 并发写入/密封无错误 | 0.0000 count | Errors = 0 | ✅ | pipeline 原子错误计数=0 |
| concur_read_packets_consistent | 并发读写期间读者解码的每个块/记录都完整一致 | 0.0000 count | badPackets = 0 且最终扫描 mismatch = 0 | ✅ | 并发读者校验记录包=258984 坏包=0；收尾全扫=80000 条 不一致=0 |
| peak_rss_mb | 验收进程常驻/峰值内存不超过 512MB | 25.9297 MB | Maxrss <= 512 MB | ✅ | rusage Maxrss=25.9MB；HeapAlloc=0.4MB；软上限=448MB |

## long-incompressible-boundary —— PASS

| 门 | 要求 | 实测 | 阈值 | 结果 | 说明 |
|---|---|---:|---|---|---|
| window_00_p99_latency | 高熵边界每窗口单条 p99 ≤ 25μs | 14.5460 us | p99 <= 25 us | ✅ | writes=12127 avg=1.51us max=266.7us |
| window_00_occupancy | 高熵边界每窗口压缩占用 ≤ 60% | 0.0013 ratio | occ <= 0.60 | ✅ | seal=26585524ns / wall=5000ms |
| window_00_rss | 每窗口当前 RSS ≤ 512MB | 8.3594 MB | rss <= 512 MB | ✅ | 窗口采样 VmRSS=8.4MB |
| window_01_p99_latency | 高熵边界每窗口单条 p99 ≤ 25μs | 14.6190 us | p99 <= 25 us | ✅ | writes=11750 avg=1.72us max=797.7us |
| window_01_occupancy | 高熵边界每窗口压缩占用 ≤ 60% | 0.0014 ratio | occ <= 0.60 | ✅ | seal=28693587ns / wall=5001ms |
| window_01_rss | 每窗口当前 RSS ≤ 512MB | 8.8828 MB | rss <= 512 MB | ✅ | 窗口采样 VmRSS=8.9MB |
| window_02_p99_latency | 高熵边界每窗口单条 p99 ≤ 25μs | 13.8350 us | p99 <= 25 us | ✅ | writes=12262 avg=1.39us max=224.5us |
| window_02_occupancy | 高熵边界每窗口压缩占用 ≤ 60% | 0.0013 ratio | occ <= 0.60 | ✅ | seal=26199712ns / wall=5001ms |
| window_02_rss | 每窗口当前 RSS ≤ 512MB | 9.3984 MB | rss <= 512 MB | ✅ | 窗口采样 VmRSS=9.4MB |
| window_03_p99_latency | 高熵边界每窗口单条 p99 ≤ 25μs | 14.3280 us | p99 <= 25 us | ✅ | writes=12392 avg=1.57us max=513.5us |
| window_03_occupancy | 高熵边界每窗口压缩占用 ≤ 60% | 0.0015 ratio | occ <= 0.60 | ✅ | seal=30319424ns / wall=5000ms |
| window_03_rss | 每窗口当前 RSS ≤ 512MB | 8.7812 MB | rss <= 512 MB | ✅ | 窗口采样 VmRSS=8.8MB |
| window_04_p99_latency | 高熵边界每窗口单条 p99 ≤ 25μs | 14.6770 us | p99 <= 25 us | ✅ | writes=12402 avg=1.54us max=270.8us |
| window_04_occupancy | 高熵边界每窗口压缩占用 ≤ 60% | 0.0015 ratio | occ <= 0.60 | ✅ | seal=29786487ns / wall=5001ms |
| window_04_rss | 每窗口当前 RSS ≤ 512MB | 8.6328 MB | rss <= 512 MB | ✅ | 窗口采样 VmRSS=8.6MB |
| window_05_p99_latency | 高熵边界每窗口单条 p99 ≤ 25μs | 15.0210 us | p99 <= 25 us | ✅ | writes=12252 avg=1.46us max=168.8us |
| window_05_occupancy | 高熵边界每窗口压缩占用 ≤ 60% | 0.0014 ratio | occ <= 0.60 | ✅ | seal=27666442ns / wall=5000ms |
| window_05_rss | 每窗口当前 RSS ≤ 512MB | 9.4492 MB | rss <= 512 MB | ✅ | 窗口采样 VmRSS=9.4MB |
| window_06_p99_latency | 高熵边界每窗口单条 p99 ≤ 25μs | 13.4440 us | p99 <= 25 us | ✅ | writes=12456 avg=1.54us max=1987.2us |
| window_06_occupancy | 高熵边界每窗口压缩占用 ≤ 60% | 0.0013 ratio | occ <= 0.60 | ✅ | seal=26998428ns / wall=5001ms |
| window_06_rss | 每窗口当前 RSS ≤ 512MB | 9.1875 MB | rss <= 512 MB | ✅ | 窗口采样 VmRSS=9.2MB |
| window_07_p99_latency | 高熵边界每窗口单条 p99 ≤ 25μs | 12.8100 us | p99 <= 25 us | ✅ | writes=12516 avg=1.33us max=152.9us |
| window_07_occupancy | 高熵边界每窗口压缩占用 ≤ 60% | 0.0013 ratio | occ <= 0.60 | ✅ | seal=26006483ns / wall=5001ms |
| window_07_rss | 每窗口当前 RSS ≤ 512MB | 8.7070 MB | rss <= 512 MB | ✅ | 窗口采样 VmRSS=8.7MB |
| long_rss_drift | 长期运行 RSS 前后段中位数漂移 ≤ +15%（无泄漏/不退化） | 0.0343 ratio | last/first - 1 <= 0.15 | ✅ | 按窗口 RSS 中位数比较 |
| long_latency_drift | 长期运行后段平均延迟相对前段恶化 ≤ 50% | -0.1133 ratio | lastAvg/firstAvg - 1 <= 0.5 | ✅ | 按窗口 avg us 比较 |
| long_peak_rss_mb | 长稳进程峰值 RSS ≤ 512MB | 9.5078 MB | Maxrss <= 512 MB | ✅ | rusage Maxrss=9.5MB；文件=50.0MB（落盘不驻留） |
| long_incompressible_passthrough | 极低可压缩性边界全部走直通，不硬压、不膨胀 | 12272.0000 blocks | CodecNone == Blocks 且 FallbackRaw == Blocks | ✅ | blocks=12272 none=12272 fallback=12272 lz4=0 |
| long_counter_exact | 长稳并发写入计数精确、无错误 | 98157.0000 count | Writes == 总序号 且 Errors == 0 | ✅ | 原子 Writes=98157 序号=98157 pipelineErrors=0 workerErrors=0 |
| long_read_consistency | 长稳结束后全量回读高熵记录，内容与生成时逐字节一致 | 0.0000 count | mismatch = 0 | ✅ | 扫描块/记录=98157/98157（序号=98157）不一致=0 校验坏=0 容器解码错误=<nil> |

## 运行环境

- Go：go1.26.8；CPU：16 核
- 整机内存：7837MB；启动时可用：2701MB
- 配置：`{"block_target":4096,"concur_per_writer":5000,"concur_writers":16,"disk_gate_x":2,"latency_gate_us":25,"mem_limit_mb":448,"occupancy_gate":0.6,"policy":"auto-lz4-probe-raw-fallback","ratio_gate_x":1.8,"records":300000,"rss_gate_mb":512,"shards":8,"value_size":160}`

## 结论：全部硬门通过 ✅

- bad 场景在独立进程复现了修复前逐条 gzip level9 路径的高延迟、高占用与约 1.1 倍压缩率；
- accept 场景中新的分片块级自适应管线满足题面全部 SLA，并发计数与回读一致性为 0 错误；
- long 场景在 100% 高熵负载下直通不硬压，分窗延迟/占用/RSS 与前后漂移全部达标。
