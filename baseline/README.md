# 8 核 YCSB 对标基线与 CPU 热点

本目录记录 AnyDB（PostgreSQL 线协议）与 TiDB 在同一套 TiKV 9 集群上的对称压测结果，作为后续内核优化的对照基线。

集群与两端服务均部署在本机，AnyDB 与 TiDB 共用同一个 TiKV / PD，差异只在计算层。

## 环境

- 历史结果的主机为 32 逻辑核，TiKV / PD / TiDB 均使用 `v9.0.0-beta.1` 镜像。
- 容器使用主机网络，端口：PD `12379/12380`，TiKV `12060/12080`，TiDB `14000/10080`。
- AnyDB `worker_core_cnt = 8`；TiDB `max-procs = 8` 且容器 CPU 配额 `8.0`。
- TiKV 关闭内存引擎，`storage.api-version = 2` 且 `enable-ttl = true`。
- AnyDB 未启用 MariaDB、Oracle、Valkey 监听。

## 复现步骤

```bash
cd bench
docker compose --env-file docker/.env -f docker/docker-compose.yml up -d
./docker/wait_ready.sh
./docker/build_go_ycsb.sh

cd ../anydb
CARGO_PROFILE_RELEASE_DEBUG=line-tables-only CARGO_PROFILE_RELEASE_STRIP=none \
  cargo build --release -p anydb_srv --bin anydbd
../anydb/target/release/anydbd -c ../bench/docker/anydb.nt &

cd ../bench
cargo run --release -p anydb_bench --bin ycsb -- \
  --threads 8,32 --workloads A,B,C,F \
  --recordcount 100000 --operationcount 100000 --warmup 10 \
  --out baseline/ycsb-8core --anydbd-pid <anydbd pid> --flamegraph anydbd

docker compose --env-file docker/.env -f docker/docker-compose.yml down -v
```

## 结果摘要

载荷 10 万行，每次测量 10 万次操作，预热 10 秒，分别对比 8 线程与 32 线程，26/26 项断言全部通过（零操作错误）。比值为 AnyDB 除以 TiDB。

| 载荷 | 线程 | AnyDB 吞吐 | TiDB 吞吐 | 吞吐比 | p99 延迟比 |
|---|---:|---:|---:|---:|---:|
| A | 8 | 10505.6 | 9121.2 | 1.152 | 0.804 |
| A | 32 | 26185.3 | 25506.1 | 1.027 | 0.810 |
| B | 8 | 34631.3 | 32703.8 | 1.059 | 0.897 |
| B | 32 | 62766.7 | 68639.2 | 0.914 | 0.682 |
| C | 8 | 52300.3 | 41519.7 | 1.260 | 0.823 |
| C | 32 | 75194.5 | 84131.8 | 0.894 | 0.747 |
| F | 8 | 12854.8 | 11623.1 | 1.106 | 0.855 |
| F | 32 | 26629.1 | 26689.5 | 0.998 | 0.630 |

8 线程全部四组载荷吞吐均反超 TiDB，全部 8 组测试的 p99 尾延迟均低于 TiDB（比值 0.630 至 0.897）。详细的分位延迟与逐项断言见 `ycsb-8core.md`，机器可读结果见 `ycsb-8core.json`。

## CPU 热点采集

每次测量期间对 anydbd 采样：

```bash
perf record -F 99 -e cpu-clock:u --call-graph dwarf,16384 -p <anydbd pid>
perf report --stdio --no-children -g folded
```

`ycsb-8core.perf/` 中每个载荷保留 `perf report` 的折叠输出与自行函数热度前 20 名，原始 `perf.data` 体积过大，采集后即删除。

本机 `/proc/sys/kernel/perf_event_paranoid` 默认为 2，会拒绝 `cpu-clock` 软件事件；采样前需临时调为 1，采集完成后恢复为 2。

自采样结果显示，按元数据前缀收敛订阅并修复初始化空键过滤后，CDC 轮询与目录重载已不再出现在前 20 热点中；当前自耗时集中在时钟读取（`__vdso_clock_gettime`）、内存分配与释放（`malloc` / `cfree`）、SQL 执行器门户与网络帧解析、gRPC 传输及 TSO 批处理。

## Valkey 8 核基线门禁

`valkey-8core.{json,md}` 与 `valkey-8core.perf/` 只在一次全部门禁通过的 release 运行后生成，当前仓库不再保留旧的 `37/39` 数据。

生成条件：

- `anydbd` 必须位于 `target/release/`，报告记录二进制 SHA-256、文件大小、`git rev-parse HEAD` 与 `git status --porcelain`。
- PD 和 TiKV 的构建定义在 `../docker/image/compose.yaml`，报告记录 `docker/.env` 中的标签。当前镜像摘要仅覆盖 Valkey 和 Kvrocks。核验自建镜像时比对运行容器的镜像 ID 与镜像的 `org.opencontainers.image.revision`。
- 尺寸与 `ValkeyConfig::full()` 逐字段一致；memtier 连接数必须保留 `1` 与 `16`，go-ycsb 线程数必须保留 `8` 与 `16`，实测集合与计划集合完全相等。
- 记录布局必须越过内联上限，`valkey.inline_value_max_byte` 由 `docker/anydb-valkey.nt` 单一来源提供。
- 分块字符串在 1025、65536、65537 字节上执行写读、批量读、范围读与追加并逐字节校验。
- 112 B 空闲连接预算、零残留容器、perf 样本下限与热点非空均为硬断言。

任一断言失败时进程返回非零，`baseline/` 不产生也不覆盖文件；诊断报告写入本次运行的工作目录，文件名以 `valkey-diagnostic-` 开头。

复现流程：

```bash
cd bench
PD_TAG=v9.0.0-beta.2.pre-c546b9c TIKV_TAG=v9.0.0-beta.2.pre-423f4d2 \
  cargo run --release -p anydb_bench --bin valkey_bench -- \
  --out baseline/valkey-8core --flamegraph anydbd
```

`--note` 只写入非基线诊断，不会进入 `baseline/`。
