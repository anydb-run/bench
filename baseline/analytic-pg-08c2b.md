# 08c2b PostgreSQL OLAP 真机复测

## 环境

- 日期：2026-12-14
- anydb：`main@9ebcb64d`，release `target/release/anydbd`，8 个 worker core
- anydb 启动参数：`--pd-endpoint-li 127.0.0.1:13379 --keyspace-prefix bench08c2c --worker-core-cnt 8 --grpc-max-decode-byte 536870912`
- TiDB：`/tidb-server --store=tikv --path=127.0.0.1:13379 -P 15000`，容器 CPU 配额 8 核
- PD：`pingcap/pd:v9.0.0-beta.1`，镜像 ID `sha256:5cec1256125ff27d6efc9810878eecee38d844e06939b9b838519790779c9cba`
- TiKV：`pingcap/tikv:v9.0.0-beta.1`，镜像 ID `sha256:1a8d649d2ae180c3a9e66ba83f8102d0431b0b3005cbc2c28933f26866055e1e`
- TiDB：`pingcap/tidb:v9.0.0-beta.1`，镜像 ID `sha256:8c34a4ba364ce3a7e0afc062f5e24f081d0c1e066a05d63a27f9269e7e2e70c8`
- 三个容器均使用 host network，未设内存上限。

## ClickBench

命令：

```bash
cd bench
cargo run --release -p anydb_bench --bin analytic -- \
  --skip-tpch --tidb-port 15000 \
  --out /home/winix/.jcode/scratch/bench/clickbench-600k \
  --timeout 900
```

参数：`hits` 每端 600000 行，每 1000 行一条 `INSERT`，每查询 1 次冷执行与 3 次热执行。

结果：

- 43/43 查询执行完成，81/89 断言通过。
- 严格 checksum 31/38；不稳定查询 Q18、Q19、Q26、Q41、Q42 按行数比较并通过。
- 严格 checksum 不一致：Q3、Q9、Q11、Q12、Q14、Q28、Q29。Q9、Q11、Q12、Q14 的 `ORDER BY ... LIMIT 10` 在边界存在计数并列，两端选择的组不同；Q3、Q28、Q29 需要单独复核 AVG/SUM 数值与加载数据。
- 冷执行时延比（anydbd / tidb-server）中位数 5.09，范围 2.29 到 214.39。
- 热执行 p50 比中位数 255.77，范围 9.62 到 45042.68。
- 热执行 p99 比中位数 216.55，范围 9.30 到 40869.86。

原始数据见 `analytic-pg-clickbench.json` 与 `analytic-pg-clickbench.md`。

## TPC-H

已准备 SF1：`lineitem` 6001215 行。Q1 按官方答案对应的 108 天过滤执行，四组 `sum_qty`、`sum_base_price`、`sum_disc_price`、`sum_charge`、`avg_qty`、`avg_price`、`avg_disc`、`count_order` 与 `ref/bench/go_tpc/tpch/output/q1.out` 完全一致。

`ANALYZE` 已不再报 `analyze response is missing a column collector`，但 `pg_class.reltuples` 仍显示 `-1.0`，PG 规划器也没有把收集到的统计用于连接顺序。Q2 的 `EXPLAIN` 为 5 表交叉连接，估算输出 33000000000 行，成本约 2e9；实际查询运行 15 分钟仍未结束，只能中止。22 条查询未完整执行，TPC-H 部分不满足本卡验收。

`go-tpc v1.0.12` 的 PostgreSQL Q1 使用 `date '1998-12-01' - interval '1' day`，而答案文件与 MySQL Q1 使用 108 天过滤，`--check` 稳定报 `expect 73533166.00 ... got 76632994.00`，属于上游查询与答案文件不一致，不是 anydb 数值缺陷。

## 结论

本卡未通过验收。ClickBench 已产出可复现报告但有 7 条严格 checksum 差异；TPC-H 被连接顺序规划阻塞。后续分别见 `1_pg_08c2b4_analyze_handle_collector.md`、`1_pg_08c2b5_join_order_not_wired.md` 与 `1_pg_08c2b6_clickbench_checksum.md`。
