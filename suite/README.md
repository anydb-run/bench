# anydb 基准套件

`anydb_bench` 在同进程内驱动真实的 `hio` 运行时、SQL 会话、KV 存储客户端与确定性模拟集群（以及可选的真实 PostgreSQL 线协议端点），覆盖 OLTP、批量写入、HTAP 下推、超大规模多组织、CDC、超时与双 Keyspace、空闲连接、SaaS 计费与压缩九个维度。

所有延迟使用 HDR Histogram 以纳秒记录，输出 Markdown 与 JSON；每个维度同时给出基线与消融对照，断言失败时进程以非零状态退出。

## 快速开始

```bash
# 完整基线（默认）
cargo bench -p anydb_bench

# 快速冒烟，适合 CI
cargo bench -p anydb_bench -- --smoke
ANYDB_BENCH_SMOKE=1 cargo bench -p anydb_bench

# JSON 输出到标准输出，并写入文件
cargo bench -p anydb_bench -- --json
ANYDB_BENCH_OUT=target/bench/baseline cargo bench -p anydb_bench
```

`ANYDB_BENCH_OUT` 是文件基名：`x.json` 与 `x.md` 会同时写入；传入已带扩展名的路径时保留该扩展名。

## 百万空闲连接脱水

`--idle-1m` 只运行空闲连接脱水维度，规模为 100 万连接：

```bash
cargo bench -p anydb_bench -- --idle-1m
cargo bench -p anydb_bench -- --idle-1m --json

# 单机显式真实套接字压测（支持多本地 IP 扩展四元组）
ANYDB_BENCH_IDLE_IPS=127.0.0.2,127.0.0.3 \
  cargo bench -p anydb_bench -- --idle-real --idle-conn 25000 --json

# 多机远端 PG v3 建连、长稳保持与多轮唤醒压测
cargo bench -p anydb_bench -- \
  --idle-conn 500000 \
  --idle-target 10.0.0.10:5432,10.0.0.10:5433 \
  --idle-sustain-secs 1800 \
  --idle-rounds 3 \
  --json
```

两万连接以内走真实的 `anydb_net::IdleConnPool` 与操作系统 `hio` 运行时，百万连接走同一 `hio_idle::IdleTcpSet` 分页槽表与确定性模拟驱动，因为百万真实套接字超出描述符与内存预算；多机实测时可通过 `--idle-target` 向多端口或 VIP 发起真实 PG v3 长稳连接。

- `--idle-real` / `ANYDB_BENCH_IDLE_REAL=1`：强制运行本地真实套接字空闲连接压测，拒绝回退模拟驱动。
- `--idle-conn <n>` / `ANYDB_BENCH_IDLE_CONN`：覆盖默认空闲连接数。
- `--idle-target <host:port,...>` / `ANYDB_BENCH_IDLE_TARGET`：指定远端 PG 监听端点列表（逗号分隔或重复传参），与 `--idle-mock` 互斥；可通过 `ANYDB_BENCH_USER`、`ANYDB_BENCH_PASSWORD`、`ANYDB_BENCH_DB` 覆盖登录凭据。
- `--idle-sustain-secs <u64>` / `ANYDB_BENCH_IDLE_SUSTAIN_SECS`：远端建连后保持空闲的秒数（默认 `0`）。
- `--idle-rounds <u32>` / `ANYDB_BENCH_IDLE_ROUNDS`：远端「建连—保持—`SELECT 1` 唤醒—断开」循环轮次（默认 `1`）。
- `ANYDB_BENCH_IDLE_IPS`：本地真实空闲池（`--idle-real`）绑定的多源 IP 列表（逗号分隔），用于突破单回环地址端口上限。

报告给出 Tier 0/1/2A 固定槽位元数据、每连接页均摊字节、1 Hz 回收耗时与每秒释放页数、冷到热唤醒 p50/p99，并在停放、深睡、唤醒与回收前后采样进程常驻内存增量。断言固定槽位不超过 112 字节、唤醒 p99 不超过 1 毫秒、回收在单个 1 Hz 周期内完成；远端模式额外输出 `remote_*` 建连/唤醒延迟、保持秒数与零断连/零错断言。

## 对标 tidb-server 的 go-ycsb 运行器

以下示例从基准仓根目录执行。请先为测试实例准备独立的配置目录，在其中放置 `node.nt` 和所需角色配置。示例用 `--conf-dir ./docker/conf/pg` 指定 PostgreSQL 实例的配置目录。

`cargo run -p anydb_bench --bin ycsb` 在同一台基准宿主机上，用同一套负载参数分别驱动已启动的 `anydbd`（PostgreSQL 线协议，5432）与 `tidb-server`（MySQL 线协议，14000）。每个负载先 `load` 建表灌数，再按 8、16、32 线程逐档执行 A/B/C/F，最后输出吞吐、p50/p95/p99 与配对比值的 JSON 和 Markdown。

运行前需在两端创建同名数据库并授予登录用户建表与读写权限；两端应保持相同的宿主资源与并发配置，否则比值没有意义。

```bash
# 两端已启动，快速验证
cargo run -p anydb_bench --bin ycsb -- --smoke --out target/ycsb

# 由运行器拉起服务，结束后回收子进程
cargo run -p anydb_bench --bin ycsb -- \
  --anydbd-cmd '../anydb/target/release/anydbd --conf-dir ./docker/conf/pg' \
  --tidb-cmd '../tidb/bin/tidb-server -P 14000' \
  --flamegraph anydbd
```

- `--smoke`：1 万行、2 万次操作、8 线程。
- `--recordcount` / `--operationcount` / `--threads` / `--warmup`：覆盖默认规模、线程列表与预热秒数；线程列表必须严格递增并落在 8 到 32。
- `--workloads`：逗号分隔的 `A,B,C,F` 子集。
- `--go-ycsb` / `--workload-dir`：指向 `../ref/bench/go_ycsb` 构建出的二进制与负载目录。
- `--out`：报告基名，写入 `<基名>.json` 与 `<基名>.md`。
- `--work-dir`：指定临时目录；目录必须不存在，默认在系统临时目录下随机生成。
- `--anydbd-cmd` / `--tidb-cmd`：由运行器启动并在结束时停止的服务命令；未给出时要求端口已有服务。
- `--anydbd-pid` / `--tidb-pid`：已有服务的进程号，供采样使用。
- `--primary`：对比中的 AnyDB 端点，`anydbd`（PostgreSQL，5432）或 `anydbd-mariadb`（MariaDB，3306）；后者让两端都走 MySQL 线协议。
- `--mariadb-port` / `--mariadb-db` / `--mariadb-user` / `--mariadb-password`：MariaDB 端点的连接参数；`--db`、`--user`、`--password` 会同时覆盖两端。
- `--anydb-mariadb-cmd` / `--anydb-mariadb-pid`：MariaDB 监听器的拉起命令与已有进程号。
- `--flamegraph`：`off`、`anydbd`、`tidb` 或 `both`；每次测量执行都用 `perf record -F 99 -g -p` 采样服务端，数据写入 `<基名>.perf/`。
- `--keep`：保留随机临时目录，默认在结束时删除。

两端只在数据库驱动与连接属性上不同，`recordcount`、`operationcount`、字段宽度、表名、预热时间与每个线程档位完全一致；计划生成与结果解析由 `tests/ycsb.rs` 覆盖。

### MariaDB 线协议对照

`--primary anydbd-mariadb` 选择 MariaDB 端点，要求 `anydbd` 已编入 MariaDB 监听器。请在 `./docker/conf/mariadb` 下准备 `node.nt` 和 MariaDB 监听配置。两端都使用 MySQL 线协议时，建议将 `worker_core_cnt = 8` 与 TiDB 的 `cpus: "8.0"` 对齐。

```bash
../anydb/target/release/anydbd --conf-dir ./docker/conf/mariadb &

cargo run -p anydb_bench --bin ycsb -- \
  --primary anydbd-mariadb \
  --anydb-mariadb-pid <anydbd pid> \
  --flamegraph anydbd \
  --out target/ycsb-mariadb
```

`--anydb-mariadb-cmd '../anydb/target/release/anydbd --conf-dir ./docker/conf/mariadb'` 可由运行器代管进程生命周期；未给出时要求 3306 已有服务。报告文件名使用 `anydbd-mariadb` 前缀，与 PostgreSQL 结果不会相互覆盖。

## 对标 tidb-server 的 TPC-C 与 sysbench 运行器

`cargo run -p anydb_bench --bin tpcc_sysbench` 在同一台基准宿主机上，用相同参数分别驱动 `anydbd`（5432）与 `tidb-server`（14000）。默认执行 `go-tpc` TPC-C 的 1 仓与 10 仓两档，再执行 `sysbench` 的 `oltp_read_write` 与 `oltp_point_select`。

与 go-ycsb 运行器相同，运行前需在两端创建数据库并授予登录用户建表与读写权限。`sysbench` 构建需要 `libpq` 与 MySQL 客户端开发库；只比较其中一端时可调整 `SYSBENCH_CONFIGURE_ARGS`。

```bash
# 构建上游工具
./docker/build_go_tpc.sh
./docker/build_sysbench.sh

# 两端已启动，快速验证
cargo run -p anydb_bench --bin tpcc_sysbench -- --smoke

# 由运行器拉起服务，结束后回收子进程
cargo run -p anydb_bench --bin tpcc_sysbench -- \
  --anydbd-cmd '../anydb/target/release/anydbd --conf-dir ./docker/conf/pg' \
  --tidb-cmd '../tidb/bin/tidb-server -P 14000'
```

TPC-C 每档先清表并灌仓，再按线程档位执行一次丢弃的预热与一次正式测量，最后对两端分别执行 `go-tpc tpcc check --check-all`。上游在校验失败时仍以零状态退出，因此运行器逐行检查输出：每个仓库必须覆盖全部十二条一致性条件且不得出现 `failed` 或 `panic`。测量输出解析 `NEW_ORDER` 与 `PAYMENT` 的 p50/p99，并与 tpmC 一起输出配对报告。

sysbench 先清表并灌入 `sbtest`，再对两个负载逐线程档位执行预热与正式测量。运行器解析事务与查询吞吐、忽略错误、重连次数、平均值与 p99，并从累计延迟直方图估算 p50。

报告写入 `<基名>-tpcc.{json,md}` 与 `<基名>-sysbench.{json,md}`，同时打印到标准输出。

- `--warehouses` / `--threads` / `--warmup` / `--time`：仓库列表、线程列表、预热秒数与测量秒数；列表必须严格递增。
- `--tables` / `--table-size`：sysbench 表数与每表行数。
- `--sysbench-workloads`：逗号分隔的 `oltp_read_write,oltp_point_select` 子集。
- `--sysbench-lua-dir`：指向 `../ref/bench/sysbench/src/lua`；运行器通过 `LUA_PATH` 传给子进程。
- `--skip-tpcc` / `--skip-sysbench`：只执行其中一段。
- `--build-go-tpc` / `--build-sysbench`：先构建对应工具。
- `--out` / `--work-dir` / `--keep`：报告基名、原始输出的临时目录与保留开关。
- `--anydbd-cmd` / `--tidb-cmd`：由运行器启动并在结束时停止的服务命令；未给出时要求端口已有服务。
- `--primary`：`anydbd` 或 `anydbd-mariadb`，同时作用于 TPC-C 与 sysbench 两段。
- `--mariadb-port` / `--mariadb-db` / `--mariadb-user` / `--mariadb-password` / `--anydb-mariadb-cmd`：MariaDB 监听器的连接参数与拉起命令。

两端只在数据库驱动与连接参数上不同，仓库、线程、表规模、预热与测量窗口完全一致。计划一致性与输出解析由 `tests/tpcc_sysbench.rs` 覆盖。

MariaDB 对照沿用前面以 `--conf-dir ./docker/conf/mariadb` 启动的测试实例。`go-tpc` 与 `sysbench` 都切换到 MySQL 驱动和 3306 端口，TPC-C 一致性检查与 sysbench 断言保持不变：

```bash
cargo run -p anydb_bench --bin tpcc_sysbench -- \
  --primary anydbd-mariadb \
  --anydb-mariadb-pid <anydbd pid> \
  --out target/tpcc-sysbench-mariadb
```

## 对标 tidb-server 的 TPC-H 与 ClickBench 分析型运行器

`cargo run -p anydb_bench --bin analytic` 在同一台基准宿主机上，对 `anydbd`（5432）与 `tidb-server`（14000）执行相同的 22 条 TPC-H 查询与全部 43 条 ClickBench 查询。

TPC-H 由 `go-tpc tpch` 负责建表、灌数与答案校验。计划先清表并 `prepare --analyze`，再用 `--count 22` 让每条查询恰好执行一次形成冷启动样本，随后按 `--count 22 × 重复次数` 采集热样本，最后清表。规模因子为 1 时每次测量都带 `--check=true`，答案不一致会使报告失败。查询名、多路连接标记与 SQL 方言都由 `go-tpc` 维护。

上游在 PostgreSQL 驱动下仍用 MySQL 的 `date_add` 创建 `revenue0` 视图。运行器在 anydbd 灌数后安装等价的 `date_add(timestamp, interval)` 函数，并在结束时清理该视图与函数；TiDB 自带 `date_add`，无需安装。

ClickBench 使用内置的 PostgreSQL 与 MySQL 简易查询客户端，按官方 43 条查询顺序执行。两端灌入同一份确定性合成 `hits` 表：三角形分桶让每个分组有唯一计数，使带 `LIMIT` 的分组查询在两端返回同一批行；Q20、Q41、Q42 的固定取值也会命中。合成数据用于两端可重复的对照与校验，不代表官方 ClickBench 榜单。每条查询第一次执行记为冷启动，其余重复形成热直方图。结果集先做数值规范化，再用交换律摘要比较，因此浮点格式与并列行顺序不影响结论；Q18 没有 `ORDER BY`、Q19 的分组计数并列、Q26 的排序值被多行共享、Q41 与 Q42 的稀疏哈希匹配带 `OFFSET`，这五条只比较行数。Q24 与 Q29 在报告中标记为高开销扫描。

```bash
# 两端已启动，快速验证
cargo run -p anydb_bench --bin analytic -- --smoke

# 先构建 go-tpc，再输出 Markdown 报告
./docker/build_go_tpc.sh
cargo run -p anydb_bench --bin analytic -- --out target/analytic
```

- `--smoke`：TPC-H 每条查询热执行一次；ClickBench 灌 2000 行、每条查询热执行一次。完整运行默认灌 60 万行、每条查询热执行三次。
- `--tpch-sf` / `--tpch-warm-reps` / `--tpch-no-check`：规模因子、每条查询热执行次数与答案校验开关。
- `--clickbench-rows` / `--clickbench-chunk` / `--clickbench-warm`：合成行数、单条 `INSERT` 行数与每条查询热执行次数。
- `--skip-tpch` / `--skip-clickbench`：只执行其中一段。
- `--build-go-tpc`：构建 `../ref/bench/go_tpc` 到 `--go-tpc` 指定的路径后退出。
- `--host` / `--anydb-*` / `--tidb-*`：两端连接参数；默认数据库为 `anydb` 与 `test`。
- `--out` / `--work-dir` / `--keep`：报告基名、TPC-H 原始输出的临时目录与保留开关。
- `--tpch-keep-data` / `--clickbench-keep-data`：跳过结束时的清表。
- `--json`：标准输出改为 JSON。

报告写入 `<基名>-tpch.{json,md}` 与 `<基名>-clickbench.{json,md}`。两端只在驱动与连接参数上不同，执行顺序、查询文本、数据与重复次数完全一致；计划一致性、查询目录、校验和与协议解析由 `tests/analytic.rs` 覆盖。

## 输出开关

- `--smoke`：快速规模，用于回归与 CI。
- `--json`：标准输出改为 JSON；`--md` 为默认的 Markdown。
- `--live` / `ANYDB_BENCH_LIVE=1`：改用真实 `anydbd` PostgreSQL 线协议端点（通过 `ANYDB_BENCH_ENDPOINT` 指定，默认 `127.0.0.1:5432`，可用 `ANYDB_BENCH_DB`、`ANYDB_BENCH_USER`、`ANYDB_BENCH_PASSWORD` 覆盖连接参数）。
- `ANYDB_BENCH_TRACE=1`：向标准错误打印维度进度。
- `ANYDB_BENCH_SMOKE=1`：等价于 `--smoke`。

## 九个维度

| 维度 | 度量 |
|---|---|
| OLTP | 开环限速点查、1PC、pipelined 2PC、单键 `WakeUpModeForceLock`，以及逐键 `GetReq` 与一次携带 32 键的请求（`BatchCommands` 合流单元）的 key/s 消融 |
| 批量写入 | `kv_flush` 流水线导入与单事务缓冲导入的吞吐和堆峰值；两种形状每 chunk 都做一次 `buffer_batch_get` / `batch_get` RYOW 回读 |
| HTAP | 聚合与分区 TopN 下推对比客户端回退、1536 维向量 TopN、CopCache、分页、Region 桶、副本读 |
| 多组织 | 10 万组织与 40 万库名目录的查询延迟、堆斜率与固定容量目录缓存 |
| CDC | 持续写入下的轮询、行编码延迟与事件吞吐 |
| 超时与隔离 | 五种超时 SQLSTATE、四级 `min_nonzero` 解析、`42501` 子层限额拒绝、`UnsafeDestroyRange` 跨 Keyspace 守卫、双 Keyspace GC safe point 隔离、取消检查与双 Keyspace 扫描 |
| 空闲连接 | 真实停放/深睡/唤醒/回收管线、槽位内存、进程常驻内存增量、页回收，以及 `UsageAccumulator` 在真实 Row V2 tuple 编码热路径上的开关开销 |
| 计费 | `pg_roles` / `pg_billing_current` 虚拟视图投影与 `RoleScope` 钳制（计时循环内零名称分配） |
| 压缩 | 1 KiB 阈值跳过、gzip level 2 的带宽比与编码开销 |

## 参考结果

Linux x86_64、release LTO、模拟后端的一次全量运行：

| 场景 | 数值 |
|---|---:|
| 点查 p50 | 0.16 us |
| 嵌入 SQL 点查 p50 | 38.5 us |
| 1PC / 2PC / 加锁 p50 | 4.1 / 4.5 / 5.0 ms（含开环排队） |
| 1PC / 2PC / 加锁实际 TPS | 170 万 / 106 万 / 84 万 |
| 流水线批量导入 | 115 万行/s |
| 客户端事务缓冲峰值 | 26.7 MB |
| 线程堆峰值（含 mock 存储） | 160 MiB |
| 10 万组织 + 40 万库名查询 p99 | 0.36 us |
| 每组织目录内存 | 516 B |
| 目录缓存 p99 | 0.03 us |
| CDC 事件吞吐 / 轮询 p99 | 20.7 万事件/s / 8.1 us |
| 双 Keyspace 扫描 p50 | 124 us |
| 空闲元数据 | 不超过 112 B/连接 |
| 计量开销 | 0.73% |
| 64 KiB Coprocessor 帧 gzip 比 | 6.5% |

开环目标速率是 200 万次/秒。点查能跟上目标，1PC/2PC/加锁超过模拟后端容量，p50 因此包含排队时间；报告同时给出各形状的实际 TPS， backlog 超过 10 ms 时时刻表按当前时间重置。

## 设计要点

- 开环时刻表以 `min(意图开始, 实际开始)` 为计时起点，慢请求造成的排队时间计入后续请求，避免 Coordinated Omission。
- 批量写与组织维度的内存数字来自进程内计数分配器，只统计当前线程的真实堆增长；批量写断言峰值低于 256 MiB。
- 流水线批量导入每写满一个 chunk 只采样一次事务缓冲峰值，复杂度是 $O(N)$ 而不是 $O(N \cdot chunk)$；两种导入形状每个 chunk 都回读一行以验证 RYOW，因此吞吐对比包含同样的读己之写工作。
- 空闲连接不复制服务端结构：两万连接以内直接停放真实 `TcpStream` 到 `anydb_net::IdleConnPool`，由 `IdleSlot` 保存会话、TLS 与热/冷 overlay；百万连接直接驱动 `hio_idle::IdleTcpSet`。两条路径都执行协议编码器的 `shrink_to_fit`、Tier 2A 页表深睡、唤醒重水化、overlay 释放与空页回收。
- 槽位元数据取自真实的 `anydb_net::IDLE_SLOT_META_BYTE` 与 `size_of::<anydb_net::IdleSlot<会话类型>>()`，每连接字节数按真实分页槽表的 64 槽页向上取整；进程常驻内存增量在 Linux 上读取 `/proc/self/statm` 采样，不使用合成结构体估算。内核 socket 与页表地板不混入槽位元数据。
- 计量开销与真实的 Row V2 tuple 编码热路径对比（每个计量请求编码一个 4096 行的批量投影，每次事务提交一次 usage 桶），而不是 LCG 空转；release 全量运行目标低于 1%。
- gzip 使用 RFC 1952 封装与固定 Huffman DEFLATE，编码结果由测试中的解码器逐字节回读校验。
- 模拟路径是默认值；`--live` 才会连接真实 PostgreSQL 线协议端点，并只运行 SQL 热路径，避免把存储噪声混入客户端基准。
- `BatchCommands` 合流消融在 mock 客户端上比较「一次多键 `GetReq`」与「逐键 `GetReq`」的 key/s，衡量的是客户端请求合流单元；真实 gRPC `BatchCmdMux` 与按 Region 拆分的 `BatchGet` 只在 `--live` 端点路径运行，mock 不模拟线缆复用。

## 范围与限制

- 默认后端是确定性模拟集群：`*_peak_heap` 含 mock 存储本身，`*_buffer_byte` 才是客户端事务缓冲；全量批量导入上限 20 万行，未达到 issue 的千万行规模。
- 模拟 HTAP 的缓存命中率统计的是确定性模拟存储上的本地执行计划缓存复用情况，不等同于真实分布式存储或跨节点缓存效果。
- 模拟后端不分页，`paging_size` 只反映请求值与自适应窗口 clamp；`RegionBuckets` 只覆盖 Region 计数与 `StoreBatchTask` 合流，不含 IME、`IndexLookUp` 与 `BatchCmdMux` 的独立消融。
- gzip 是 RFC 1952 代理实现（固定 Huffman），只保证阈值、封装开销与 CPU 量级可信；压缩比不能与生产 zlib 直接比较。
- CDC 是逐次写入后轮询的串行管线，不是 10k TPS 持续写入，也没有 PG 19 从库 Apply 时延。
- 计费维度使用与 sysview 同构的本地 `RoleScope` 钳制模型与只读 OID 守卫；`anydb_pg_sysview` 不是本 crate 的直接依赖，因此未跑真实 `42501` E2E。隔离维度则通过真实 `anydb_catalog` 覆盖了 Database/Role 子层超过 Org ceiling 的 `42501` 拒绝。
- 超时维度断言的是 `TimeoutKind` 到 `57014`/`55P03`/`25P04`/`25P03`/`57P05` 的 SQLSTATE、致命性与消息映射，以及在 `TimeoutBudget` 上实际触发的 statement/transaction deadline；它不在 mock 上休眠等待五条真实连接超时。
- 双 Keyspace GC 使用真实 `GcCoordinator::advance` 与 mock `GcPd`：两个 keyspace 的 service/GC safe point 分别推进且互不覆盖。
- 开环提供速率高于模拟后端容量时，排队会超过 10 ms 上限并按当前时刻重置；此时以各形状的实际 TPS 为准。

## 模块

| 文件 | 职责 |
|---|---|
| `src/hist.rs` | HDR Histogram、百分位摘要、开环时刻表 |
| `src/report.rs` | `BenchReport`、Markdown/JSON 投影、消融与断言 |
| `src/oltp.rs` | 四种 OLTP 形状 |
| `src/batch.rs` | 流水线与缓冲批量导入 |
| `src/htap.rs` | 下推消融、向量 TopN、缓存/分页/Region 桶/副本读 |
| `src/org.rs` | 名称目录与有界目录缓存 |
| `src/cdc.rs` | CDC 轮询与行编码 |
| `src/isolation.rs` | 四级超时与双 Keyspace |
| `src/idle.rs` | 空闲维度报告、RSS 采样投影与计量开销 |
| `src/idle_pool.rs` | 真实空闲池、模拟百万槽表、深睡/唤醒/回收管线 |
| `src/idle_remote.rs` | 多机远端 PG v3 空闲连接建连、长稳保持与唤醒压测 |
| `src/billing.rs` | 虚拟视图投影与角色钳制 |
| `src/gzip.rs` | gRPC 压缩策略与 gzip 编码 |
| `src/live.rs` | 真实 PostgreSQL 线协议端点的 SQL 路径 |
| `src/target.rs` | 对标端点：名称、端口与线协议 |
| `src/work_dir.rs` | 每次运行的临时目录生命周期 |
| `src/ycsb/` | go-ycsb 对标计划、HDR 结果解析与配对报告 |
| `src/tpcc/` | go-tpc TPC-C 计划、直方图解析、严格校验与配对报告 |
| `src/sysbench/` | sysbench 计划、统计解析与配对报告 |
| `src/tpch/` | go-tpc TPC-H 计划、测量解析与冷热配对报告 |
| `src/clickbench/` | 43 条查询、确定性 `hits` 数据、PostgreSQL/MySQL 文本协议客户端、校验和与配对报告 |
| `src/alloc.rs` | 线程内堆计数分配器 |
| `src/bin/ycsb.rs` | go-ycsb 实时入口：进程编排、服务启停与 perf 采样 |
| `src/bin/tpcc_sysbench.rs` | TPC-C 与 sysbench 实时入口：进程编排、服务启停与报告输出 |
| `src/bin/analytic.rs` | TPC-H 与 ClickBench 实时入口：go-tpc 编排、兼容 shim 与报告输出 |
| `benches/suite.rs` | 命令行入口与输出 |
| `tests/` | 九个维度、直方图不变量、序列化、gzip 回环与五种对标工具 |

## 测试

```bash
cargo nextest run --offline -p anydb_bench
cargo clippy -p anydb_bench --all-targets -- -D warnings
```
