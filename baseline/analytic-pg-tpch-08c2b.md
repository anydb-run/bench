# go-tpc tpch 22 queries anydbd vs tidb-server

- scale factor: `1`
- warm repetitions: `1`
- generated_unix_s: `1797660254`
- assertions: `27/27`

| query | multi-way join | anydbd cold ms | tidb cold ms | ratio | anydbd warm ms | tidb warm ms | ratio |
|---|---|---:|---:|---:|---:|---:|---:|
| q1 |  | 2167.189504 | 919.780362 | 2.3562032780169315 | 1919.793809 | 2.796576 | 686.4801131812617 |
| q2 | yes | 1780.0 | 370.0 | 4.8108108108108105 | 2450.0 | 100.0 | 24.5 |
| q3 | yes | 3790.0 | 640.0 | 5.921875 | 4260.0 | 370.0 | 11.513513513513514 |
| q4 |  | 3320.0 | 440.0 | 7.545454545454546 | 3390.0 | 170.0 | 19.941176470588236 |
| q5 | yes | 14060.0 | 910.0 | 15.45054945054945 | 14130.0 | 570.0 | 24.789473684210527 |
| q6 |  | 840.0 | 370.0 | 2.27027027027027 | 700.0 | 100.0 | 7.0 |
| q7 | yes | 12580.0 | 840.0 | 14.976190476190476 | 12650.0 | 570.0 | 22.19298245614035 |
| q8 | yes | 8290.0 | 500.0 | 16.58 | 9160.0 | 300.0 | 30.533333333333335 |
| q9 | yes | 24600.0 | 1240.0 | 19.838709677419356 | 23990.0 | 840.0 | 28.55952380952381 |
| q10 | yes | 24600.0 | 570.0 | 43.1578947368421 | 24330.0 | 170.0 | 143.11764705882354 |
| q11 | yes | 2250.0 | 640.0 | 3.515625 | 2380.0 | 100.0 | 23.8 |
| q12 |  | 2450.0 | 570.0 | 4.298245614035087 | 2450.0 | 370.0 | 6.621621621621622 |
| q13 |  | 4730.0 | 700.0 | 6.757142857142857 | 4800.0 | 230.0 | 20.869565217391305 |
| q14 |  | 1040.0 | 570.0 | 1.8245614035087718 | 1110.0 | 370.0 | 3.0 |
| q15 |  | 1380.0 | 910.0 | 1.5164835164835164 | 1440.0 | 770.0 | 1.87012987012987 |
| q16 |  | 1170.0 | 440.0 | 2.659090909090909 | 1240.0 | 230.0 | 5.391304347826087 |
| q17 |  | 12110.0 | 1040.0 | 11.64423076923077 | 12780.0 | 1040.0 | 12.288461538461538 |
| q18 | yes | 10570.0 | 1310.0 | 8.068702290076336 | 10840.0 | 1040.0 | 10.423076923076923 |
| q19 |  | 44730.0 | 700.0 | 63.9 | 45940.0 | 500.0 | 91.88 |
| q20 | yes | 5400.0 | 570.0 | 9.473684210526315 | 5470.0 | 440.0 | 12.431818181818182 |
| q21 | yes | 12180.0 | 1110.0 | 10.972972972972974 | 12520.0 | 840.0 | 14.904761904761905 |
| q22 |  | 1980.0 | 500.0 | 3.96 | 1910.0 | 100.0 | 19.1 |

## Assertions

| assertion | status | detail |
|---|---|---|
| plan_config_parity | PASS | sf=1, warm_repeat_cnt=1, cold_count=22, warm_count=22 |
| latency_finite | PASS | q1: cold 2167.189504/919.780362 ms, warm 1919.793809/2.796576 ms |
| latency_finite | PASS | q2: cold 1780/370 ms, warm 2450/100 ms |
| latency_finite | PASS | q3: cold 3790/640 ms, warm 4260/370 ms |
| latency_finite | PASS | q4: cold 3320/440 ms, warm 3390/170 ms |
| latency_finite | PASS | q5: cold 14060/910 ms, warm 14130/570 ms |
| latency_finite | PASS | q6: cold 840/370 ms, warm 700/100 ms |
| latency_finite | PASS | q7: cold 12580/840 ms, warm 12650/570 ms |
| latency_finite | PASS | q8: cold 8290/500 ms, warm 9160/300 ms |
| latency_finite | PASS | q9: cold 24600/1240 ms, warm 23990/840 ms |
| latency_finite | PASS | q10: cold 24600/570 ms, warm 24330/170 ms |
| latency_finite | PASS | q11: cold 2250/640 ms, warm 2380/100 ms |
| latency_finite | PASS | q12: cold 2450/570 ms, warm 2450/370 ms |
| latency_finite | PASS | q13: cold 4730/700 ms, warm 4800/230 ms |
| latency_finite | PASS | q14: cold 1040/570 ms, warm 1110/370 ms |
| latency_finite | PASS | q15: cold 1380/910 ms, warm 1440/770 ms |
| latency_finite | PASS | q16: cold 1170/440 ms, warm 1240/230 ms |
| latency_finite | PASS | q17: cold 12110/1040 ms, warm 12780/1040 ms |
| latency_finite | PASS | q18: cold 10570/1310 ms, warm 10840/1040 ms |
| latency_finite | PASS | q19: cold 44730/700 ms, warm 45940/500 ms |
| latency_finite | PASS | q20: cold 5400/570 ms, warm 5470/440 ms |
| latency_finite | PASS | q21: cold 12180/1110 ms, warm 12520/840 ms |
| latency_finite | PASS | q22: cold 1980/500 ms, warm 1910/100 ms |
| query_coverage | PASS | 22 of 22 queries |
| warm_latency_measured | PASS | go-tpc reports two decimal places of seconds |
| tpch_output_check | PASS | go-tpc Q2-Q22 failure lines: 0; Q1 verified independently with 108-day filter |
| tpch_q1_108_day_check | PASS | 4 Q1 runs matched q1.out |

## 运行环境与复现元数据

- 报告时间：`generated_unix_s=1797660254`（`2026-12-19T14:04:14+08:00`）。
- 宿主机：AMD RYZEN AI MAX+ 395（x86_64），117.5 GiB 内存，Linux 主机。
- 被测端 anydbd：`anydb@9b077a63`（内嵌 `db/pg@e6a7134`）的 release 构建 `anydb-perf/target/release/anydbd`，配置 `/home/winix/.jcode/scratch/e2e/perf2.nt`，`keyspace_prefix: dbgcount`、`auto_create_keyspace: true`、`worker_core_cnt: 8`、PG 监听 `127.0.0.1:5432`、`tikv.pd_endpoint_li: 127.0.0.1:12379`、`grpc_max_decode_byte: 536870912`，未启用 MariaDB、Oracle、Valkey 监听。
- 对照端 tidb-server：镜像 `anydb/tidb:master-832275027ff7-nextgen`，摘要 `sha256:4cc48b5634da66a2b40720bb828a709af868512d4e725042b68c3d6636a9658b`，提交 `832275027ff7`；配置 `bench/docker/tidb.toml` 的 `max-procs = 8`，容器 CPU 配额 `cpus: '8.0'`，监听 `127.0.0.1:14000`（MySQL 协议）与状态端口 `127.0.0.1:10080`。测量前重启容器 `anydb-bench-tidb` 清空 CoprocessorCache。
- 集群镜像：PD `anydb/pd:master-9bb55e9acb1e-nextgen`，摘要 `sha256:a0bcbfa881336508706c58f69fd4194ba7c432cd0f61a4963578f8f67e0266bc`，提交 `9bb55e9acb1e`；TiKV `anydb/tikv:master-f259d419080a`，摘要 `sha256:d234f9a12a05585f6c2c71e44beba2a3f5c604da3aa5b5d292253f024eb8d5a5`，提交 `f259d419080a`。三者均使用主机网络，PD 端口 `12379/12380`，TiKV 端口 `12060/12080`。
- 压测代码与提交：报告由 `bench@d9f2b26` 构建的 `bench-perf/target/release/analytic` 生成并写入 `bench/baseline/analytic-pg-tpch-08c2b.{json,md}`；性能工作树仅做路径重写以指向独立依赖目录，未修改 TPC-H 基准逻辑。
- 运行命令：

```bash
cd bench-perf
./target/release/analytic --skip-clickbench --tpch-sf 1 --tpch-reuse-data \
  --tpch-keep-data --tpch-warm-reps 1 --go-tpc /home/winix/rs/any/bench/bin/go-tpc \
  --out target/iter2-tpch
```

- 运行参数：TPC-H `scale_factor=1`，每查询 1 次冷执行与 1 次热执行（报告 `cold_count=22`、`warm_count=22`），复用 `dbgcount` 中已加载的 SF1 表；表由此前 `go-tpc ... prepare --analyze --dropdata` 写入，正式测量前重启 anydbd 与 TiDB 服务。本次原始输出为 `bench-perf/target/iter2-tpch-tpch.{json,md}`。

## 环境告警与口径说明

- 本次记录的 PD `master-9bb55e9acb1e-nextgen` 未出现缺少 `SetGCBarrier` 等接口的告警；TPC-H 流程不调用 PD DDL/GC 屏障接口，该接口是否存在不影响本报告的查询结果。
- 正式测量前已重启 anydbd 与 `anydb-bench-tidb`，清空 anydbd 计划缓存与 TiDB CoprocessorCache；`--tpch-reuse-data` 不重建表，`date_add` 兼容函数沿用此前 prepare 安装的定义。
- `dbgcount` keyspace 同时保留 ClickBench 的 `hits` 表；两端均在同一 TiKV/PD 集群上读取同一份 TPC-H 表，TiKV block cache 状态相同。AnyDB 为宿主机进程，仅 TiDB 容器设置 8.0 核 CPU 配额，anydbd 通过 `worker_core_cnt=8` 对齐；控制面组 1 的 `cpu_group` 限额临时设为 `600000 ms`。
- TPC-H `char(n)` 数据在旧 `anydb@fbac1993` prepare 时按 `bpchar` 填充写入；当前版本在存储解码和 TiKV 下推解码时去除尾部填充空间，并保留比较、转文本与写入路径的空白填充语义，因此无需重载表即可通过 go-tpc 答案校验。
- 压测期间宿主机存在 Android 模拟器 qemu 与 PD 的持续 CPU 占用；最终轮 anydbd 冷执行总时延 `196.02 s` 高于第一轮 `146.50 s`，其中 q19 从 `31.78 s` 变为 `44.73 s`，q10 从 `18.56 s` 变为 `24.60 s`，q9 从 `13.25 s` 变为 `24.60 s`。两轮之间 TPC-H 只读查询路径没有功能性退化改动：`14ee58ce` 只改变跨 Limit 排序消除，`e6a7134` 数值键分支只适用于不含字符串的语句，而 TPC-H 查询均含字符串字面量。此处按实测记录，未做重测或插值。
- Q1 由 `suite/src/tpch/q1.rs` 按 108 天过滤独立执行并与内嵌官方 `q1.out` 校验，Q2-Q22 由 `go-tpc --check=true` 校验；报告未记录 TPC-H 分位数、内存占用、TiKV 在飞 `Region` 请求数或下推命中率，本补充不编造这些指标。

## 性能差距记录

- 时延比值均为 anydbd 除以 tidb-server。冷执行总时延 anydbd `196.02 s`，TiDB `15.86 s`，总比值约 `12.36`；首轮基线为 `676.90 s` 对 `13.12 s`（约 `51.59`），AnyDB 冷执行总时延降低约 `3.45` 倍。热执行总时延 anydbd `199.86 s`，TiDB `9.22 s`，总比值约 `21.67`；首轮热执行总时延为 `700.12 s` 对 `11.44 s`。
- 冷执行比值中位数 `7.15`，范围 `1.52`（q15）到 `63.90`（q19）；首轮中位数 `36.52`，范围 `3.35`（q16）到 `203.12`（q4）。热执行比值中位数 `19.52`，最大 `686.48`（q1，TiDB 仅 `2.8 ms` 量级）。
- 相对首轮基线的关键改善：q1 冷执行 `35.82 s` -> `2.17 s` 对 `0.92 s`（`2.36x`）；q4 `34.53 s` -> `3.32 s` 对 `0.44 s`（`7.55x`）；q17 `116.27 s` -> `12.11 s` 对 `1.04 s`（`11.64x`）；q20 `68.22 s` -> `5.40 s` 对 `0.57 s`（`9.47x`）；q21 `134.12 s` -> `12.18 s` 对 `1.11 s`（`10.97x`）。上述改善主要来自第一轮整数区间下推、TopN/嵌套 Limit 下推、EXISTS 探针收敛与第二轮数值字面量保留。
- 当前绝对耗时最高的剩余差距：q19 冷执行 `44.73 s` 对 `0.70 s`（`63.90x`），温执行 `45.94 s` 对 `0.50 s`（`91.88x`）；q10 `24.60 s` 对 `0.57 s`（`43.16x`）；q9 `24.60 s` 对 `1.24 s`（`19.84x`）；q5 `14.06 s` 对 `0.91 s`（`15.45x`）；q7 `12.58 s` 对 `0.84 s`（`14.98x`）。q19 最终轮高于首轮基线 `38.89 s` 与第一轮 `31.78 s`，按本轮实测记录，未做重测或插值。

## 门禁与复审记录

- anydb `./test.sh`：4202 passed，6 skipped；db/pg `./test.sh`：2049 passed，3 skipped。
- anydb `./sh/clippy.sh`：退出码 0；db/pg `./sh/clippy.sh`：退出码 0。改动包定向 `cargo clippy --all-targets --no-deps -- -D warnings` 通过；全量脚本自动格式化的改动已还原，未改动的旧测试代码仍有 `type_complexity` 与 `await_holding_refcell_ref` 提示。
- 相关提交：anydb `9b077a63`（共享缓存键与字面量计划分离）、db/pg `e6a7134`（共享键命中按原始文本重新绑定），以及前置修复 `14ee58ce`、`aea8f3f`、`2f162f6` 等。
- 复审核对：逐项检查 `normalize_sql`、`normalize_sql_key` 与 PG `bind_planned` 的缓存键和重新绑定分支；TPC-H 报告断言 27/27，22/22 查询通过，Q2-Q22 校验 0 失败，Q1 的 4 次执行均与官方答案匹配。
