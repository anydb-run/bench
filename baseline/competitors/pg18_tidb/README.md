# PostgreSQL 18 与 TiDB 竞品单次基准基线档案

本目录归档了单次采集的 PostgreSQL 18.7 与 TiDB 竞品基准测试原始结果，用于在对齐强持久化配置下为后续内核演进提供外部对照基线。所有数据文件均为原始采集产物脱敏核验后的归档，未做插值或修改。

## 持久化对齐配置与测试环境

- 受测 PostgreSQL 实例版本：`server_version=18.7`
- 持久化等级：`tier=strong_always`（`fsync=on`、`synchronous_commit=on`、`verified=true`）
- 本机回环监听地址：`127.0.0.1:15432`（脱敏范围仅保留回环地址与端口，无外部地址或凭据）
- 采集宿主机环境：`linux` / `x86_64`，`cpu_cores=32`，`ulimit_nofile=65536`，`build_profile=release`，`cpu_governor=powersave`（原始报告已记录该环境告警）
- 槽位命名说明：复用 `anydb_bench` 既有报告模式时，`pg18_point_in.json`、`pg18_point_in_mt.json`、`ycsb_pg18_tidb.*` 与 `analytic_pg18_tidb-*` 仍将 PostgreSQL 线协议受测槽位标记为 `anydb` 或 `anydbd`，实际受测目标由各报告内的 `persistence` 字段及 `pg_persistence_tier` / `pg_persistence_verified` 断言核验为 PostgreSQL `18.7`。

## 文件索引

| 文件 | 基准套件 | 规模与核心参数 | 断言与覆盖情况 |
|---|---|---|---|
| `pg18_point_in.json` | `point_in` | `rows=10000`、`ops=5000`、`warmup=500`、`index_mode=primary_key`、`txn_mode=autocommit`，`in_size` 覆盖 `1, 4, 16, 64, 256, 1024, 1025, 4096` 共 8 组 | 8 组实测均完成，已核验 `persistence.verified=true` |
| `pg18_point_in_mt.json` | `point_in_mt` | `rows=10000`、`ops=5000`、`warmup=500`，`mode` 覆盖 `pk`、`covering`、`heap_fetch`、`any_arr`、`mixed_in`，并发 `1, 8, 32`，流水线 `1, 16`，`in_size` 覆盖 `1` 至 `1025` 共 210 组 | `3/3` 核验通过（`zero_errors`、`zero_row_mismatches`、`pg_persistence_verified`） |
| `ycsb_pg18_tidb.json` / `ycsb_pg18_tidb.md` | `go-ycsb v1.0.3` | `record_cnt=1000000`、`op_cnt=1000000`、`warmup_s=30`，载荷 `A, B, C, F`，线程 `8, 16, 32` 共 12 组对照 | `39/39` 全部通过，`score_vs_tidb=2.595x`、`p50` 比值几何均值 `0.268x`、`p99` 比值几何均值 `0.558x` |
| `analytic_pg18_tidb-clickbench.json` / `analytic_pg18_tidb-clickbench.md` | `ClickBench` | `rows=600000`、`warm_cnt=3`，覆盖全部 43 条查询 | `90/90` 全部通过，38 条严格校验和匹配、冷执行比值几何均值 `0.392x`、热执行 `p50` 比值几何均值 `12.277x` |
| `analytic_pg18_tidb-tpch.json` / `analytic_pg18_tidb-tpch.md` | `go-tpc tpch` | `scale_factor=1`、`warm_repeat_cnt=3` | `6/28` 通过：仅采集到 `q1` 与 `q2`，`q3` 至 `q22` 缺失，且 `tpch_output_check` 记录 `go-tpc` 失败行 4 条 |
