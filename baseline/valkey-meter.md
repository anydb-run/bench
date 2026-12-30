# Valkey 计量开销对照

本目录记录计量开启与对照构建关闭计量时的吞吐、尾延迟、内存和存储调用差异。压测在独立主机上完成，固定硬件、数据集、会话数和流水线深度，仅在对照构建中启用 `no-metering` 特性。

## 复测命令

在仓库根目录执行，输出为原始数据文件，每个文件保留每次重复的明细与独立的调度噪声汇总。

```bash
cd anydb

cargo run --release --config 'profile.release.panic="abort"' \
  --manifest-path db/valkey/Cargo.toml \
  -p anydb_valkey_engine --example meter_bench -- \
  --ops 20000 --warmup 200 --pipeline 8 --sessions 8 --keys 1000 --repeats 3 \
  --out ../bench/baseline/valkey-meter-on.json

cargo run --release --config 'profile.release.panic="abort"' \
  --manifest-path db/valkey/Cargo.toml \
  -p anydb_valkey_engine --features no-metering --example meter_bench -- \
  --ops 20000 --warmup 200 --pipeline 8 --sessions 8 --keys 1000 --repeats 3 \
  --out ../bench/baseline/valkey-meter-off.json
```

测量前固定 CPU 频率策略，排除其他负载，并保持两次运行的参数一致。需要独立记录调度噪声时，使用相同参数重复整组运行，原始文件中的 `scheduling_noise` 只汇总本进程内重复之间的波动；主机调度、虚拟化抢占和频率变化另记在对比结果中，不计入计量开销。

## 场景

- `point_read`：流水线重复执行 `GET`。
- `overwrite_write`：流水线重复执行覆盖式 `SET`。
- `batch_command`：流水线交替执行 4 键 `MSET` 与 `MGET`。
- `script`：流水线重复执行只读 `EVAL`，预热后使用同一会话内的编译缓存。
- `multi_tenant_write`：多个租户会话各自写入独立组织下的键。
- `timer_handoff`：主动触发一次定时交接并统计后台批次与桶数。
- `queue_full`：单槽队列填满时保留批次、达到容量上限丢弃新桶并统计推迟次数。
- `cross_hour`：可控时钟跨越两个小时后写入同一收集器并结算两行。

## 报告字段

- `requests_per_s`：每秒请求数，按命令数统计。
- `p50_us`、`p99_us`：单次流水线调用的中位与尾延迟，单位微秒。
- `peak_rss_byte`：进程高水位常驻内存。
- `kv_read_cnt`、`kv_write_cnt`：被测存储的点读与提交写入次数，预处理在计数前完成。
- `kv_begin_cnt`、`kv_scan_cnt`：事务开始与扫描次数。
- `bg_batch_cnt`、`bg_bucket_cnt`：后台交接批次与折叠桶数。
- `pending_cnt`、`dropped_cnt`、`deferred_cnt`：队列满时的保留、丢弃与推迟次数。

## 验收核对

- 两个构建的 `kv_read_cnt`、`kv_write_cnt`、`kv_begin_cnt` 按场景相等，重复热键不会增加前台存储访问。
- 普通命令只写流量字段，`lua_cpu_ns` 保持为零；只有脚本编译与执行采样线程 CPU。
- 关闭计量构建的 `bg_batch_cnt` 为零，`timer_handoff` 与 `cross_hour` 不产生用量桶。
- 队列满时 `pending_cnt` 保留原批次，`dropped_cnt` 只统计硬上限后的新桶，`deferred_cnt` 记录推迟交接。
- 跨小时场景在计量构建下折叠两个桶并结算出对应用量行。

原始数据文件：`valkey-meter-on.json`、`valkey-meter-off.json`。

## 实测结果（2026-12-31 c3 release 对照，每场景重复 3 次取中位数）

参数：`ops=20000`、`warmup=200`、`pipeline=8`、`sessions=8`、`keys=1000`、`repeats=3`（单次每场景 160000 条命令），构建启用 `profile.release.panic="abort"`（因 `db/valkey/Cargo.toml` 默认 `immediate-abort` 与未重编 `core` 不兼容）。

- `point_read`：开启计量 2136314.35 req/s、P50 3.02 us、P99 4.72 us、峰值内存 4.53 MiB、KV 读 160000、KV 写 0、扫描 0、后台批次 4（波动 3.67%）；关闭计量 2186679.66 req/s、P50 2.90 us、P99 4.64 us、峰值内存 4.44 MiB、KV 读 160000、KV 写 0、扫描 0、后台批次 0（波动 11.40%）。
- `overwrite_write`：开启计量 696252.44 req/s、P50 8.72 us、P99 32.08 us、峰值内存 54.62 MiB、KV 读 0、KV 写 160000、扫描 0、后台批次 4（波动 27.67%）；关闭计量 724724.51 req/s、P50 7.96 us、P99 30.44 us、峰值内存 54.54 MiB、KV 读 0、KV 写 160000、扫描 0、后台批次 0（波动 6.92%）。
- `batch_command`：开启计量 321436.73 req/s、P50 19.39 us、P99 54.02 us、峰值内存 105.91 MiB、KV 读 320000、KV 写 320000、扫描 0、后台批次 4（波动 12.38%）；关闭计量 284543.73 req/s、P50 22.00 us、P99 55.60 us、峰值内存 105.72 MiB、KV 读 320000、KV 写 320000、扫描 0、后台批次 0（波动 6.92%）。
- `script`：开启计量 10463.66 req/s、P50 715.38 us、P99 1519.44 us、峰值内存 10908.54 MiB、KV 读 160000、KV 写 0、扫描 0、后台批次 4（波动 16.63%）；关闭计量 10535.53 req/s、P50 739.28 us、P99 1126.05 us、峰值内存 10908.45 MiB、KV 读 160000、KV 写 0、扫描 0、后台批次 0（波动 28.79%）。
- `multi_tenant_write`：开启计量 546635.49 req/s、P50 10.83 us、P99 34.39 us、峰值内存 16409.75 MiB、KV 读 0、KV 写 160000、扫描 0、后台批次 4（波动 32.92%）；关闭计量 499246.00 req/s、P50 14.16 us、P99 32.73 us、峰值内存 16409.87 MiB、KV 读 0、KV 写 160000、扫描 0、后台批次 0（波动 44.25%）。
- 边界场景（开启计量）：`timer_handoff` 后台批次 1、桶 1；`queue_full` 保留 2、丢弃 1、推迟 2、刷出 1；`cross_hour` 桶 2、结算行 4。关闭计量构建全部为 0。

观察与结论：
- 全部五个核心场景中，开启与关闭计量的前台 `kv_read_cnt`、`kv_write_cnt`、`kv_begin_cnt` 与 `kv_scan_cnt` 完全相等，热键覆盖写不增加任何前台 KV 读写，普通命令不采样线程 CPU。
- `point_read` 吞吐差异约 2.3%，位于重复运行调度波动范围内（3.67% 至 11.40%）。
- 额外发现：`script` 场景在开启与关闭计量两个构建下峰值内存均随 3 轮重复线性增长（约 5.7 GiB、11.4 GiB、17.1 GiB，两侧仅差 0.09 MiB），属于脚本引擎或压测循环的内存释放问题，与计量无关，后续建议单独排查建卡。
