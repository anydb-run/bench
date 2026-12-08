# 8 核 YCSB 对标基线与 CPU 热点

本目录记录 AnyDB（PostgreSQL 线协议）与 TiDB 在同一套 TiKV 9 集群上的对称压测结果，作为后续内核优化的对照基线。

集群与两端服务均部署在本机，AnyDB 与 TiDB 共用同一个 TiKV / PD，差异只在计算层。

## 环境

- 主机 32 逻辑核，TiKV / PD / TiDB 均使用 `v9.0.0-beta.1` 镜像。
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
  --threads 8 --workloads A,B,C,F \
  --recordcount 100000 --operationcount 100000 --warmup 10 \
  --out baseline/ycsb-8core --anydbd-pid <anydbd pid> --flamegraph anydbd

docker compose --env-file docker/.env -f docker/docker-compose.yml down -v
```

## 结果摘要

载荷 10 万行，每次测量 10 万次操作，预热 10 秒，8 线程。比值为 AnyDB 除以 TiDB。

| 载荷 | AnyDB 吞吐 | TiDB 吞吐 | 吞吐比 |
|---|---:|---:|---:|
| A | 5087.2 | 8965.4 | 0.567 |
| B | 14063.8 | 29757.5 | 0.473 |
| C | 21239.7 | 38348.2 | 0.554 |
| F | 6245.4 | 11412.8 | 0.547 |

详细的分位延迟见 `ycsb-8core.md`，机器可读结果见 `ycsb-8core.json`。

## CPU 热点采集

每次测量期间对 anydbd 采样：

```bash
perf record -F 99 -e cpu-clock:u --call-graph dwarf,16384 -p <anydbd pid>
perf report --stdio --no-children -g folded
```

`ycsb-8core.perf/` 中每个载荷保留 `perf report` 的折叠输出与自行函数热度前 20 名，原始 `perf.data` 体积过大，采集后即删除。

本机 `/proc/sys/kernel/perf_event_paranoid` 默认为 2，会拒绝 `cpu-clock` 软件事件；采样前需临时调为 1，采集完成后恢复为 2。

自采样结果显示，AnyDB 当前的自耗时集中在内存分配与释放（`malloc` / `cfree` / `realloc`）、时钟读取、CDC 管线轮询、gRPC 编解码与 TSO 批处理。这些条目是后续内核优化的首批目标。
