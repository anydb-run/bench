# go-tpc tpch 22 queries anydbd vs tidb-server

- scale factor: `1`
- warm repetitions: `1`
- generated_unix_s: `1797653905`
- assertions: `27/27`

| query | multi-way join | anydbd cold ms | tidb cold ms | ratio | anydbd warm ms | tidb warm ms | ratio |
|---|---|---:|---:|---:|---:|---:|---:|
| q1 |  | 1705.706009 | 841.649674 | 2.0266223129315915 | 1898.520495 | 2.4400709999999997 | 778.0595298251568 |
| q2 | yes | 970.0 | 370.0 | 2.6216216216216215 | 840.0 | 100.0 | 8.4 |
| q3 | yes | 3590.0 | 700.0 | 5.128571428571429 | 3590.0 | 370.0 | 9.702702702702704 |
| q4 |  | 3050.0 | 440.0 | 6.931818181818182 | 3190.0 | 170.0 | 18.764705882352942 |
| q5 | yes | 9760.0 | 910.0 | 10.725274725274724 | 9830.0 | 570.0 | 17.24561403508772 |
| q6 |  | 700.0 | 440.0 | 1.5909090909090908 | 840.0 | 100.0 | 8.4 |
| q7 | yes | 12110.0 | 770.0 | 15.727272727272727 | 12850.0 | 570.0 | 22.54385964912281 |
| q8 | yes | 3990.0 | 500.0 | 7.98 | 4059.9999999999995 | 300.0 | 13.533333333333331 |
| q9 | yes | 13250.0 | 1110.0 | 11.936936936936936 | 13720.0 | 840.0 | 16.333333333333332 |
| q10 | yes | 18560.0 | 570.0 | 32.56140350877193 | 18690.0 | 170.0 | 109.94117647058823 |
| q11 | yes | 1170.0 | 640.0 | 1.828125 | 1240.0 | 100.0 | 12.4 |
| q12 |  | 2320.0 | 570.0 | 4.0701754385964914 | 2320.0 | 370.0 | 6.27027027027027 |
| q13 |  | 4600.0 | 700.0 | 6.571428571428571 | 4660.0 | 230.0 | 20.26086956521739 |
| q14 |  | 910.0 | 500.0 | 1.82 | 970.0 | 300.0 | 3.2333333333333334 |
| q15 |  | 1380.0 | 770.0 | 1.7922077922077921 | 1510.0 | 770.0 | 1.9610389610389611 |
| q16 |  | 840.0 | 370.0 | 2.27027027027027 | 840.0 | 230.0 | 3.652173913043478 |
| q17 |  | 7420.0 | 970.0 | 7.649484536082475 | 7350.0 | 1040.0 | 7.0673076923076925 |
| q18 | yes | 10300.0 | 1310.0 | 7.862595419847328 | 10500.0 | 1040.0 | 10.096153846153847 |
| q19 |  | 31780.0 | 770.0 | 41.27272727272727 | 32850.0 | 500.0 | 65.7 |
| q20 | yes | 5000.0 | 570.0 | 8.771929824561404 | 5000.0 | 370.0 | 13.513513513513514 |
| q21 | yes | 11310.0 | 1110.0 | 10.18918918918919 | 11580.0 | 840.0 | 13.785714285714286 |
| q22 |  | 1780.0 | 500.0 | 3.56 | 1850.0 | 100.0 | 18.5 |

## Assertions

| assertion | status | detail |
|---|---|---|
| plan_config_parity | PASS | sf=1, warm_repeat_cnt=1, cold_count=22, warm_count=22 |
| latency_finite | PASS | q1: cold 1705.706009/841.649674 ms, warm 1898.520495/2.4400709999999997 ms |
| latency_finite | PASS | q2: cold 970/370 ms, warm 840/100 ms |
| latency_finite | PASS | q3: cold 3590/700 ms, warm 3590/370 ms |
| latency_finite | PASS | q4: cold 3050/440 ms, warm 3190/170 ms |
| latency_finite | PASS | q5: cold 9760/910 ms, warm 9830/570 ms |
| latency_finite | PASS | q6: cold 700/440 ms, warm 840/100 ms |
| latency_finite | PASS | q7: cold 12110/770 ms, warm 12850/570 ms |
| latency_finite | PASS | q8: cold 3990/500 ms, warm 4059.9999999999995/300 ms |
| latency_finite | PASS | q9: cold 13250/1110 ms, warm 13720/840 ms |
| latency_finite | PASS | q10: cold 18560/570 ms, warm 18690/170 ms |
| latency_finite | PASS | q11: cold 1170/640 ms, warm 1240/100 ms |
| latency_finite | PASS | q12: cold 2320/570 ms, warm 2320/370 ms |
| latency_finite | PASS | q13: cold 4600/700 ms, warm 4660/230 ms |
| latency_finite | PASS | q14: cold 910/500 ms, warm 970/300 ms |
| latency_finite | PASS | q15: cold 1380/770 ms, warm 1510/770 ms |
| latency_finite | PASS | q16: cold 840/370 ms, warm 840/230 ms |
| latency_finite | PASS | q17: cold 7420/970 ms, warm 7350/1040 ms |
| latency_finite | PASS | q18: cold 10300/1310 ms, warm 10500/1040 ms |
| latency_finite | PASS | q19: cold 31780/770 ms, warm 32850/500 ms |
| latency_finite | PASS | q20: cold 5000/570 ms, warm 5000/370 ms |
| latency_finite | PASS | q21: cold 11310/1110 ms, warm 11580/840 ms |
| latency_finite | PASS | q22: cold 1780/500 ms, warm 1850/100 ms |
| query_coverage | PASS | 22 of 22 queries |
| warm_latency_measured | PASS | go-tpc reports two decimal places of seconds |
| tpch_output_check | PASS | go-tpc Q2-Q22 failure lines: 0; Q1 verified independently with 108-day filter |
| tpch_q1_108_day_check | PASS | 4 Q1 runs matched q1.out |

## 运行环境与复现元数据

- 报告时间：`generated_unix_s=1797653905`（2026-12-19T12:18:25+08:00）。
- 宿主机：AMD RYZEN AI MAX+ 395（x86_64），117.5 GiB 内存，Linux 主机。
- 被测端 anydbd：`anydb@29cb91e5`（内嵌 `db/pg@8e2a13a`）的 release 构建 `anydb-perf/target/release/anydbd`，配置 `/home/winix/.jcode/scratch/e2e/perf2.nt`，`keyspace_prefix: dbgcount`、`auto_create_keyspace: true`、`worker_core_cnt: 8`、PG 监听 `127.0.0.1:5432`、`tikv.pd_endpoint_li: 127.0.0.1:12379`、`grpc_max_decode_byte: 536870912`，未启用 MariaDB、Oracle、Valkey 监听。控制面组 1 的 `cpu_group` 限额临时设为 `600000 ms`。
- 对照端 tidb-server：镜像 `anydb/tidb:master-832275027ff7-nextgen`，摘要 `sha256:4cc48b5634da66a2b40720bb828a709af868512d4e725042b68c3d6636a9658b`，提交 `832275027ff7`；配置 `bench/docker/tidb.toml` 的 `max-procs = 8`，容器 CPU 配额 `cpus: '8.0'`，监听 `127.0.0.1:14000`（MySQL 协议）与状态端口 `127.0.0.1:10080`。测量前重启容器 `anydb-bench-tidb` 清空 CoprocessorCache。
- 集群镜像：PD `anydb/pd:master-9bb55e9acb1e-nextgen`，摘要 `sha256:a0bcbfa881336508706c58f69fd4194ba7c432cd0f61a4963578f8f67e0266bc`，提交 `9bb55e9acb1e`；TiKV `anydb/tikv:master-f259d419080a`，摘要 `sha256:d234f9a12a05585f6c2c71e44beba2a3f5c604da3aa5b5d292253f024eb8d5a5`，提交 `f259d419080a`。三者均使用主机网络，PD 端口 `12379/12380`，TiKV 端口 `12060/12080`。
- 压测代码与提交：报告由 `bench@d9f2b26` 构建的 `bench-perf/target/release/analytic` 生成并写入 `bench/baseline/analytic-pg-tpch-08c2b.{json,md}`；性能工作树仅做路径重写以指向独立依赖目录，未修改 TPC-H 基准逻辑。
- 运行命令：

```bash
cd bench-perf
./target/release/analytic --skip-clickbench --tpch-reuse-data --tpch-keep-data \
  --tpch-warm-reps 1 --go-tpc /home/winix/rs/any/bench/bin/go-tpc \
  --out target/iter1-tpch
```

- 运行参数：TPC-H `scale_factor=1`，每查询 1 次冷执行与 1 次热执行（报告 `cold_count=22`、`warm_count=22`），复用 `dbgcount` 中已加载的 SF1 表；表由此前 `go-tpc ... prepare --analyze --dropdata` 写入，正式测量前重启 anydbd 与 TiDB 服务。本次原始输出为 `bench-perf/target/iter1-tpch-tpch.{json,md}`。

## 环境告警与口径说明

- 本次记录的 PD `master-9bb55e9acb1e-nextgen` 未出现缺少 `SetGCBarrier` 等接口的告警；TPC-H 流程不调用 PD DDL/GC 屏障接口，该接口是否存在不影响本报告的查询结果。
- 正式测量前已重启 anydbd 与 `anydb-bench-tidb`，清空 anydbd 计划缓存与 TiDB CoprocessorCache；`--tpch-reuse-data` 不重建表，`date_add` 兼容函数沿用此前 prepare 安装的定义。
- `dbgcount` keyspace 同时保留此前 ClickBench 的 `hits` 表；两端均在同一 TiKV/PD 集群上读取同一份 TPC-H 表，TiKV block cache 状态相同。AnyDB 为宿主机进程，仅 TiDB 容器设置 8.0 核 CPU 配额，anydbd 通过 `worker_core_cnt=8` 对齐；控制面组 1 的 `cpu_group` 限额临时设为 `600000 ms`。
- TPC-H `char(n)` 数据在旧 `anydb@fbac1993` prepare 时按 `bpchar` 填充写入；本轮 `anydb@29cb91e5` 在存储解码和 TiKV 下推解码时去除尾部填充空间，`db/pg@8e2a13a` 同时修正比较、转文本与写入路径的空白填充语义，因此无需重载表即可通过 go-tpc 答案校验。
- Q1 由 `suite/src/tpch/q1.rs` 按 108 天过滤独立执行并与内嵌官方 `q1.out` 校验，Q2-Q22 由 `go-tpc --check=true` 校验；报告未记录 TPC-H 分位数、内存占用、TiKV 在飞 `Region` 请求数或下推命中率，本补充不编造这些指标。

## 性能差距记录

- 时延比值均为 anydbd 除以 tidb-server。冷执行总时延 anydbd `146.50 s`，TiDB `15.43 s`，总比值约 `9.49`；相对基线 `676.90 s` 对 `13.12 s`（约 `51.59`）下降，AnyDB 冷执行总时延降低约 `4.62` 倍。热执行总时延 anydbd `150.18 s`，TiDB `9.08 s`，总比值约 `16.54`；基线热执行总时延为 `700.12 s` 对 `11.44 s`。
- 冷执行比值中位数 `6.75`，范围 `1.59`（q6）到 `41.27`（q19）；基线中位数 `36.52`，范围 `3.35`（q16）到 `203.12`（q4）。
- 关键查询改善：q1 冷执行 `35.82 s` -> `1.71 s` 对 `0.84 s`（`2.03x`）；q4 `34.53 s` -> `3.05 s` 对 `0.44 s`（`6.93x`）；q17 `116.27 s` -> `7.42 s` 对 `0.97 s`（`7.65x`）；q20 `68.22 s` -> `5.00 s` 对 `0.57 s`（`8.77x`）；q21 `134.12 s` -> `11.31 s` 对 `1.11 s`（`10.19x`）。上述改善主要来自第一轮整数区间下推、TopN/嵌套 Limit 下推、EXISTS 探针收敛与第二轮数值字面量自动参数化修复。
- 当前绝对耗时最高的剩余差距：q19 冷执行 `31.78 s` 对 `0.77 s`（`41.27x`），温 p50 `32.85 s` 对 `0.50 s`（`65.70x`）；q10 `18.56 s` 对 `0.57 s`（`32.56x`）；q7 `12.11 s` 对 `0.77 s`（`15.73x`）；q9 `13.25 s` 对 `1.11 s`（`11.94x`）；q5 `9.76 s` 对 `0.91 s`（`10.73x`）。上述为本次实测，未做任何重测或插值。

## 门禁与复审记录

- 待最终门禁完成后补充。
