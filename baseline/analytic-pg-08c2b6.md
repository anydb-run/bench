# 08c2b6 ClickBench 差异诊断与环境复核记录

## 代码变更

- `bench/suite/src/clickbench/diagnose.rs` 新增失败查询诊断：每个对照端保留前 10 行列描述、原始单元格文本、原始字节十六进制以及规范化 checksum 编码。
- PostgreSQL 客户端解析 `RowDescription` 的列名与类型 OID，MySQL 客户端解析 `ColumnDefinition41` 的列名与类型字节；类型名映射保留 `int8`、`numeric`、`bigint`、`double` 等引擎侧类型标签。
- `ClickBenchReport` 在断言失败时填充 `diag_li`，报告 JSON 直接携带失败查询证据，Markdown 增加 `Mismatch diagnostics` 章节；`to_diag_json` 与 `write_diag_file` 可单独落盘 JSON 诊断文件。
- 既有 `canonical_cell` 归一规则、科学计数法 9 位有效小数与 2000 行 smoke 判定规则保持不变。

## 环境限制

2026-12-15 复核时本机仅有 `127.0.0.1:15000` 监听，没有 `anydbd` 的 5432 监听端口，也缺少可复用的清洁 PD、TiKV 与 TiDB 容器集群，因此未执行 600000 行全量真机复核，现有 `analytic-pg-clickbench.json` 未伪造或补写失败查询证据。需要在清洁集群就绪后重跑下方命令，从新报告 JSON 的 `diag_li` 或 Markdown 的 `Mismatch diagnostics` 章节取得 Q3、Q9、Q11、Q12、Q14、Q28、Q29 的逐列原文。

## 复现命令

全量 600000 行：

```bash
cd bench
cargo run --release -p anydb_bench --bin analytic -- \
  --skip-tpch --tidb-port 15000 \
  --out /home/winix/.jcode/scratch/bench/clickbench-600k \
  --timeout 900
```

2000 行 smoke 复核：

```bash
cd bench
cargo run --release -p anydb_bench --bin analytic -- \
  --smoke --skip-tpch --tidb-port 15000 \
  --out /home/winix/.jcode/scratch/bench/clickbench-smoke \
  --timeout 900
```

单测复核：

```bash
cd bench
cargo test -p anydb_bench --all-features --test analytic clickbench_
```

## 门禁验证

- `cargo test -p anydb_bench --all-features clickbench_`：17 个 ClickBench 测试全部通过。
- `./sh/clippy.sh` 与包级 `cargo +nightly clippy -p anydb_bench --tests --all-targets --all-features -- -D warnings -W clippy::absolute_paths`：通过。
- `./test.sh`：80 个测试全部通过。
- `cargo +nightly fmt --all -- --check`：仅报告基线既有文件 `suite/src/isolation.rs:688` 的排版差异，该文件不在本卡允许修改路径内，保持未改动。
- `cargo test -p anydb_bench --all-features` 全量运行会进入基线既有的 `idle_dehydration_sequence` 百万连接 mock 测试并长时间占用单个核心，与 ClickBench 无关且本次未修改 `idle` 代码，已取消该无关慢测并改用相关测试与 `./test.sh` 完成验证。
