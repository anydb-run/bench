# go-tpc tpch 22 queries anydbd vs tidb-server

- scale factor: `1`
- warm repetitions: `1`
- generated_unix_s: `1797567622`
- assertions: `27/27`

| query | multi-way join | anydbd cold ms | tidb cold ms | ratio | anydbd warm ms | tidb warm ms | ratio |
|---|---|---:|---:|---:|---:|---:|---:|
| q1 |  | 35815.407526 | 926.2223710000001 | 38.66826007164104 | 36611.319209 | 2.394265 | 15291.256067728511 |
| q2 | yes | 4400.0 | 370.0 | 11.891891891891891 | 4660.0 | 370.0 | 12.594594594594595 |
| q3 | yes | 20500.0 | 440.0 | 46.59090909090909 | 19900.0 | 370.0 | 53.78378378378378 |
| q4 |  | 34530.0 | 170.0 | 203.11764705882354 | 35200.0 | 170.0 | 207.05882352941177 |
| q5 | yes | 21110.0 | 640.0 | 32.984375 | 21580.0 | 570.0 | 37.85964912280702 |
| q6 |  | 15200.0 | 370.0 | 41.08108108108108 | 14730.0 | 100.0 | 147.3 |
| q7 | yes | 31570.0 | 570.0 | 55.3859649122807 | 34120.0 | 570.0 | 59.85964912280702 |
| q8 | yes | 12720.0 | 370.0 | 34.37837837837838 | 12050.0 | 300.0 | 40.166666666666664 |
| q9 | yes | 35670.0 | 1310.0 | 27.229007633587788 | 38820.0 | 1310.0 | 29.633587786259543 |
| q10 | yes | 10170.0 | 300.0 | 33.9 | 9090.0 | 230.0 | 39.52173913043478 |
| q11 | yes | 2180.0 | 640.0 | 3.40625 | 2050.0 | 640.0 | 3.203125 |
| q12 |  | 2520.0 | 440.0 | 5.7272727272727275 | 2450.0 | 440.0 | 5.568181818181818 |
| q13 |  | 12380.0 | 300.0 | 41.266666666666666 | 12380.0 | 230.0 | 53.82608695652174 |
| q14 |  | 11780.0 | 500.0 | 23.56 | 11370.0 | 570.0 | 19.94736842105263 |
| q15 |  | 21510.0 | 840.0 | 25.607142857142858 | 21910.0 | 840.0 | 26.083333333333332 |
| q16 |  | 1240.0 | 370.0 | 3.3513513513513513 | 1240.0 | 370.0 | 3.3513513513513513 |
| q17 |  | 116270.0 | 1040.0 | 111.79807692307692 | 124250.0 | 1040.0 | 119.47115384615384 |
| q18 | yes | 32040.0 | 1040.0 | 30.807692307692307 | 33190.0 | 1040.0 | 31.91346153846154 |
| q19 |  | 38890.0 | 700.0 | 55.55714285714286 | 39090.0 | 700.0 | 55.84285714285714 |
| q20 | yes | 68220.0 | 640.0 | 106.59375 | 71710.0 | 570.0 | 125.80701754385964 |
| q21 | yes | 134120.0 | 840.0 | 159.66666666666666 | 139790.0 | 910.0 | 153.6153846153846 |
| q22 |  | 14060.0 | 300.0 | 46.86666666666667 | 13930.0 | 100.0 | 139.3 |

## Assertions

| assertion | status | detail |
|---|---|---|
| plan_config_parity | PASS | sf=1, warm_repeat_cnt=1, cold_count=22, warm_count=22 |
| latency_finite | PASS | q1: cold 35815.407526/926.2223710000001 ms, warm 36611.319209/2.394265 ms |
| latency_finite | PASS | q2: cold 4400/370 ms, warm 4660/370 ms |
| latency_finite | PASS | q3: cold 20500/440 ms, warm 19900/370 ms |
| latency_finite | PASS | q4: cold 34530/170 ms, warm 35200/170 ms |
| latency_finite | PASS | q5: cold 21110/640 ms, warm 21580/570 ms |
| latency_finite | PASS | q6: cold 15200/370 ms, warm 14730/100 ms |
| latency_finite | PASS | q7: cold 31570/570 ms, warm 34120/570 ms |
| latency_finite | PASS | q8: cold 12720/370 ms, warm 12050/300 ms |
| latency_finite | PASS | q9: cold 35670/1310 ms, warm 38820/1310 ms |
| latency_finite | PASS | q10: cold 10170/300 ms, warm 9090/230 ms |
| latency_finite | PASS | q11: cold 2180/640 ms, warm 2050/640 ms |
| latency_finite | PASS | q12: cold 2520/440 ms, warm 2450/440 ms |
| latency_finite | PASS | q13: cold 12380/300 ms, warm 12380/230 ms |
| latency_finite | PASS | q14: cold 11780/500 ms, warm 11370/570 ms |
| latency_finite | PASS | q15: cold 21510/840 ms, warm 21910/840 ms |
| latency_finite | PASS | q16: cold 1240/370 ms, warm 1240/370 ms |
| latency_finite | PASS | q17: cold 116270/1040 ms, warm 124250/1040 ms |
| latency_finite | PASS | q18: cold 32040/1040 ms, warm 33190/1040 ms |
| latency_finite | PASS | q19: cold 38890/700 ms, warm 39090/700 ms |
| latency_finite | PASS | q20: cold 68220/640 ms, warm 71710/570 ms |
| latency_finite | PASS | q21: cold 134120/840 ms, warm 139790/910 ms |
| latency_finite | PASS | q22: cold 14060/300 ms, warm 13930/100 ms |
| query_coverage | PASS | 22 of 22 queries |
| warm_latency_measured | PASS | go-tpc reports two decimal places of seconds |
| tpch_output_check | PASS | go-tpc Q2-Q22 failure lines: 0; Q1 verified independently with 108-day filter |
| tpch_q1_108_day_check | PASS | 4 Q1 runs matched q1.out |

## 运行环境与复现元数据

- 报告时间：`generated_unix_s=1797567622`（2026-12-18 12:20:22 CST）。
- 宿主机：AMD RYZEN AI MAX+ 395（x86_64），117.5 GiB 内存，Linux 主机。
- 被测端 anydbd：`anydb@442740d7` 的 release 构建 `target/release/anydbd`，配置 `/home/winix/.jcode/scratch/e2e/cb.nt`，`keyspace_prefix: bench08c2b`、`auto_create_keyspace: true`、`node_id: 7`、`worker_core_cnt: 8`、PG 监听 `127.0.0.1:5432`、`tikv.pd_endpoint_li: 127.0.0.1:12379`、`grpc_max_decode_byte: 536870912`，未启用 MariaDB、Oracle、Valkey 监听。
- 对照端 tidb-server：镜像 `anydb/tidb:master-832275027ff7-nextgen`，摘要 `sha256:4cc48b5634da66a2b40720bb828a709af868512d4e725042b68c3d6636a9658b`，提交 `832275027ff7`；配置 `bench/docker/tidb.toml` 的 `max-procs = 8`，容器 CPU 配额 `cpus: '8.0'`，监听 `127.0.0.1:14000`（MySQL 协议）与状态端口 `127.0.0.1:10080`。
- 集群镜像：PD `anydb/pd:master-9bb55e9acb1e-nextgen`，摘要 `sha256:a0bcbfa881336508706c58f69fd4194ba7c432cd0f61a4963578f8f67e0266bc`，提交 `9bb55e9acb1e`；TiKV `anydb/tikv:master-f259d419080a`，摘要 `sha256:d234f9a12a05585f6c2c71e44beba2a3f5c604da3aa5b5d292253f024eb8d5a5`，提交 `f259d419080a`。三者均使用主机网络，PD 端口 `12379/12380`，TiKV 端口 `12060/12080`。
- 资源限制：三个容器均未设置内存上限，只有 TiDB 容器设置 CPU 配额 `8.0`；anydbd 为宿主机进程，未设置 cgroup CPU 配额与内存上限，通过 `worker_core_cnt = 8` 与 TiDB 的 8 核配额对齐。
- 压测代码与提交：报告由 `bench@8c57a85` 构建的 `./target/debug/analytic` 生成，经 `bench@80c3ad1` 落盘 `bench/baseline/analytic-pg-tpch-08c2b.{json,md}`；`go-tpc` 二进制启用 `bench/docker/go_tpc.patch`，将 PostgreSQL 查询与 MySQL 查询及答案集对齐。
- 运行命令：

```bash
cd bench
./target/debug/analytic --skip-clickbench --tpch-reuse-data --tpch-keep-data --keep \
  --go-tpc bin/go-tpc --tpch-warm-reps 1 --out /tmp/analytic_tpch
cp /tmp/analytic_tpch-tpch.json baseline/analytic-pg-tpch-08c2b.json
cp /tmp/analytic_tpch-tpch.md baseline/analytic-pg-tpch-08c2b.md
```

- 运行参数：TPC-H `scale_factor=1`，warm 每查询 1 次（报告 `cold_count=22`、`warm_count=22`），复用 keyspace `bench08c2b` 中既有 SF1 表（`--tpch-reuse-data`），Q1 按 108 天过滤由 `suite/src/tpch/q1.rs` 独立执行并与内嵌官方 `q1.out` 四行答案校验，Q2 到 Q22 由 `go-tpc --check=true` 校验。

## 环境告警与复现注意

- 本次记录的 PD `master-9bb55e9acb1e-nextgen` 未出现缺少 `SetGCBarrier` 等接口的告警；TPC-H 流程不调用 PD DDL/GC 屏障接口，该接口是否存在不影响本报告的查询结果。
- 当前工作区 `bench/bin/go-tpc` 不在位，`ref/bench/` 仅有 `README.md`，`bench/docker/build_go_tpc.sh` 默认读取 `../ref/bench/go_tpc`（可用 `GO_TPC_SRC` 指定上游源码）并应用 `docker/go_tpc.patch`。复现前需同步参考仓库或通过 `GO_TPC_SRC` 指向含 `tpch/output/q1.out` 的 `go-tpc` 源码重新构建 `bin/go-tpc`。Q1 官方答案已内嵌在 `suite/src/tpch/q1.rs`，不依赖本地 `q1.out` 文件。
- 报告未记录 TPC-H 分位数、内存占用、TiKV 在飞 `Region` 请求数或下推命中率，本补充不编造这些指标。

## 性能差距记录

- 时延比值均为 anydbd 除以 tidb-server。冷执行总时延 anydbd `676.90 s`，TiDB `13.12 s`；热执行总时延 anydbd `700.12 s`，TiDB `11.44 s`。冷执行比值中位数 `36.52`，范围 `3.35`（q16）到 `203.12`（q4）；热执行比值中位数 `46.98`，范围 `3.20`（q11）到 `15291.26`（q1）。
- 最突出差距：q4 冷执行 `34.53 s` 对 `0.17 s`（`203.12x`），热执行 `35.20 s` 对 `0.17 s`（`207.06x`）；q21 冷执行 `134.12 s` 对 `0.84 s`（`159.67x`），热执行 `139.79 s` 对 `0.91 s`（`153.62x`）；q17 冷执行 `116.27 s` 对 `1.04 s`（`111.80x`），热执行 `124.25 s` 对 `1.04 s`（`119.47x`）；q20 冷执行 `68.22 s` 对 `0.64 s`（`106.59x`），热执行 `71.71 s` 对 `0.57 s`（`125.81x`）。
- q1 热执行比值含 TiDB 侧 `2.39 ms` 的极小值，而 TiDB q1 冷执行为 `926.22 ms`，报告未说明该差异原因，按原始数据保留，不据此推断加速机制。其余多表连接查询 q3、q9、q18、q19 冷执行比值分别为 `46.59x`、`27.23x`、`30.81x`、`55.56x`。

## 门禁与复审记录

- 2026-12-19 在 `bench/` 当前 `bench@576bb9b`、`anydb@28cd4e0b` 执行门禁：
  - `./test.sh`：首次运行 `idle_rss::idle_slot_and_metering_stay_within_budget` 因宿主机负载（当时 load average 约 6.12，外部 `rustc` 与 `qemu` 占用 CPU）导致 metering 中位开销 `0.01040` 超过阈值 `0.01`，失败 1 项；随后复跑 65/65 通过，0 跳过。
  - `cargo +nightly clippy -p anydb_bench --tests --all-targets --all-features -- -D warnings -W clippy::absolute_paths`：通过，零警告。
  - `cargo +nightly fmt -- --check`（仅 bench 包）：通过，零差异。`cargo +nightly fmt --all -- --check` 退出非零，346 处差异片段全部位于允许路径外 `anydb/` 既有文件，`bench/` 受控文件无差异。
  - `cargo test -p anydb_bench --all-features`：前 39 项测试通过后进入 `idle_dehydration` 二进制的 `idle_dehydration_sequence`；该测试在 `--all-features` 启用 `idle-mock` 的百万连接用例上运行 58 分 11 秒仍占满单核、RSS 约 1.45 GiB 且无失败输出，按协调者要求终止以避免长时间阻塞。随后以 `cargo test -p anydb_bench --all-features -- --skip idle_dehydration_sequence` 验证其余 64 项全部通过、1 项过滤、0 失败。该慢测属基线既有用例，不在本卡允许路径内。
  - 压测残留核对：`docker ps -a` 无容器；进程列表发现遗留 `anydbd`（PID 1605300，`--config /home/winix/.jcode/scratch/e2e/cb.nt`，keyspace `bench08c2b`，2026-12-18 19:55 启动），已发送 SIGTERM 终止，复核进程列表与 `5432/14000/12060/12379/19188` 端口无监听，当前零残留。
- 复审信息：本轮改动仅位于 `bench/baseline/` 的四个报告文件，未修改源码、`issue/`、Cargo 清单与锁文件，未提交；报告仅补齐元数据、告警、性能差距与门禁记录，未修改测量数值、校验结果与断言。允许路径内格式无差异，允许路径外 `anydb/` 既有差异及 all-features 百万连接慢测已如实记录，待主控按共用门禁独立复审后归档。
