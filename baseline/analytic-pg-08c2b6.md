# 08c2b6 ClickBench 差异诊断与修复记录

## 代码能力

- `suite/src/clickbench/diagnose.rs` 对失败查询保留两端前 10 行列描述、原始单元格文本、原始字节十六进制与规范化 checksum 编码，报告 JSON 输出 `diag_li`，Markdown 输出 `Mismatch diagnostics` 章节。
- 失败查询原始行落盘能力已由 `diagnose::tests` 与 `analytic` 集成测试覆盖；2000 行 smoke 与 600000 行全量使用同一 `canonical_cell` 和严格 checksum 判定规则。
- `suite/src/clickbench/checksum.rs` 的整数、整值浮点、九位有效数字科学计数法与时间规范化规则保持不变，没有放宽数值容差。

## 600000 行差异取证

在清洁 keyspace `bench08c2b`、600000 行 `hits`（每端 1000 行一条 INSERT，warm 3）的复跑中，补齐 Q9、Q11、Q12、Q14 的确定性 tie-breaker 后严格 checksum 为 35/38，Q3、Q28、Q29 的 `diag_li` 原始行证据如下：

| 查询 | 端 | 列名与类型 | 原始单元格 | 规范化编码 |
|---|---|---|---|---|
| Q3 | anydbd | `sum int8` | `437578120` | `int:437578120` |
| Q3 | anydbd | `count int8` | `600000` | `int:600000` |
| Q3 | anydbd | `avg numeric` | `1363.4635333333333333` | `float:1.363463533e3` |
| Q3 | tidb-server | `SUM(AdvEngineID) newdecimal` | `437578120` | `int:437578120` |
| Q3 | tidb-server | `COUNT(*) bigint` | `600000` | `int:600000` |
| Q3 | tidb-server | `AVG(ResolutionWidth) newdecimal` | `1363.4635` | `float:1.363463500e3` |
| Q28 | anydbd | `counterid int4` | `62` | `int:62` |
| Q28 | anydbd | `l numeric` | `32.6552916666666667` | `float:3.265529167e1` |
| Q28 | anydbd | `c int8` | `600000` | `int:600000` |
| Q28 | tidb-server | `CounterID int` | `62` | `int:62` |
| Q28 | tidb-server | `l newdecimal` | `32.6553` | `float:3.265530000e1` |
| Q28 | tidb-server | `c bigint` | `600000` | `int:600000` |
| Q29 | anydbd | `k text` | `ref.example.com` | `text:ref.example.com` |
| Q29 | anydbd | `l numeric` | `27.1573250000000000` | `float:2.715732500e1` |
| Q29 | anydbd | `c int8` | `600000` | `int:600000` |
| Q29 | anydbd | `min text` | `https://ref.example.com/0` | `text:https://ref.example.com/0` |
| Q29 | tidb-server | `k var_string` | `1` | `int:1` |
| Q29 | tidb-server | `l newdecimal` | `27.1573` | `float:2.715730000e1` |
| Q29 | tidb-server | `c bigint` | `600000` | `int:600000` |
| Q29 | tidb-server | `MIN(Referer) blob` | `https://ref.example.com/0` | `text:https://ref.example.com/0` |

## 根因分类

- Q3、Q28、Q29 的平均值差异来自 MySQL/TiDB 对整数 `AVG` 返回四位小数 `newdecimal`，AnyDB 的 PostgreSQL `numeric` 保留完整精度。两端的 SUM、COUNT、MIN 与数据内容一致；差异不是加载数据、整数宽度或聚合正确性问题。
- Q29 的 `k` 差异来自 MySQL 字符串字面量反斜线转义：`'\1'` 被 MySQL 解析为 `1`，而 TiDB `REGEXP_REPLACE` 需要实际的反斜线捕获串，即 SQL 文本 `'\\1'`；AnyDB 的 PostgreSQL 查询保持 `'\1'`。
- Q9、Q11、Q12、Q14 的差异是 `ORDER BY ... LIMIT 10` 边界计数并列；已在 `query_pg.sql` 与 `query_my.sql` 中追加主键列 tie-breaker，并新增 `clickbench_tied_limits_have_deterministic_order` 单测。

## 修复与真机复核

- `bench@b1ae1f4`：追加 Q9/Q11/Q12/Q14 tie-breaker，恢复基线 gRPC 解码预算配置。
- `bench@0b8be52`：`query_my.sql` 将整数 `AVG` 改为 `CAST(SUM(...) AS DOUBLE) / COUNT(*)`，Q29 替换串改为 `'\\1'`；新增 dialect 回归测试。保留的 600000 行真机表复测结果：Q3 为 `1363.4635333333333333` 对 `1363.4635333333333333`；Q28 为 `32.6552916666666667` 对 `32.65529166666666`；Q29 两端均为 `ref.example.com`、`27.157325` 与 `600000`，九位有效数字规范化编码一致。
- ClickBench 最终全量报告见 `analytic-pg-clickbench.json` 与 `analytic-pg-clickbench.md`；`analytic-pg-08c2b.md` 记录环境、命令与 TPC-H 复测。

## 环境与复现

- anydb：`442740d7` release `target/release/anydbd`，8 个 worker core，`keyspace_prefix bench08c2b`，`grpc_max_decode_byte 536870912`，PD `127.0.0.1:12379`，TiKV `12060`，TiDB `14000`，PG `5432`。
- 容器镜像：PD `anydb/pd:master-9bb55e9acb1e-nextgen`（`sha256:a0bcbfa881336508706c58f69fd4194ba7c432cd0f61a4963578f8f67e0266bc`），TiKV `anydb/tikv:master-f259d419080a`（`sha256:d234f9a12a05585f6c2c71e44beba2a3f5c604da3aa5b5d292253f024eb8d5a5`），TiDB `anydb/tidb:master-832275027ff7-nextgen`（`sha256:4cc48b5634da66a2b40720bb828a709af868512d4e725042b68c3d6636a9658b`，CPU 配额 8 核）。

```bash
cd bench
./target/debug/analytic --skip-tpch --clickbench-rows 600000 --clickbench-warm 3 \
  --clickbench-keep-data --out /home/winix/.jcode/scratch/bench/cb600-final3 \
  --timeout 900
cargo test -p anydb_bench --all-features --test analytic
cargo +nightly clippy -p anydb_bench --tests --all-targets --all-features -- \
  -D warnings -W clippy::absolute_paths
```

## 门禁验证

- `cargo test -p anydb_bench --all-features --test analytic`：24 个测试全部通过。
- 严格 scoped Clippy：通过，零警告。
- 2026-12-19 门禁复跑基线核对：`bench@80c3ad1`，`anydb@a965e1bb`。已删除 `valkey_bench` 目标、四个 `anydb_valkey_*` 路径依赖、`pub mod valkey`、`suite/src/bin/valkey_bench.rs`、`suite/src/valkey/` 与 `suite/tests/valkey_bench.rs`，并刷新 `Cargo.lock`；`cargo metadata` 可正常加载 bench 工作区，未发现其他 valkey 残留引用。
- `rustfmt --check`：当前 nightly 的 `cargo +nightly fmt -- --check`（仅 bench 包）通过，bench 受控文件无差异；`cargo +nightly fmt --all -- --check` 会连同本地路径依赖扫描 `anydb/`，剩余差异全部位于允许路径外 `anydb/` 既有文件，本卡受控 `bench/` 文件无差异。
- 授权对齐：按 2026-12-19 授权修改 `suite/src/isolation.rs` 与 `suite/src/datatype/gin.rs`，移除对已删除 `anydb_kv::table_key` 的依赖并改用 `sql_range_end` 构造表区间，补齐 `BenchGinStore` 的 `put_with_assertion` 与 `delete_with_assertion` 实现。
- `./test.sh`：`cargo nextest run` 65 个测试全部通过，0 跳过。
- `cargo clippy -p anydb_bench --all-features --all-targets -- -D warnings`：通过，零警告。
