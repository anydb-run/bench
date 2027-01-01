# go-tpc tpch 22 queries anydbd vs tidb-server

- scale factor: `1`
- warm repetitions: `3`
- generated_unix_s: `1798814277`
- assertions: `6/28`

## Environment

- build_profile: `release`
- host_os: `linux`
- host_arch: `x86_64`
- cpu_cores: `32`
- container_qemu: `unchecked` (no running anydb-bench containers)
- anydb_conf_dir: `unchecked`
- worker_core_cnt: `unchecked`
- conf_valid: `unchecked`
- conf_detail: unchecked
- cpu_governor: `powersave`
- ulimit_nofile: `65536`
- disk_free_gib: `110`
- warnings:
  - CPU governor is 'powersave' (prefer 'performance')

## Summary (Geometric Mean)

| metric | value | direction |
|---|---:|---|
| score_vs_tidb (warm speedup geomean) | 1.042x | higher is better (> 1.0x beats TiDB) |
| cold ratio geomean | 0.486x | lower is better (< 1.0x beats TiDB) |
| warm ratio geomean | 0.960x | lower is better (< 1.0x beats TiDB) |
| multi-way join warm ratio geomean | 0.415x | lower is better (< 1.0x beats TiDB) |
| anydbd cold geomean ms | 403.966 | lower is better |
| anydbd warm geomean ms | 372.775 | lower is better |
| tidb warm geomean ms | 388.264 | baseline |
| wins (cold / warm) | 2/2 / 1/2 | higher is better |

| query | multi-way join | anydbd cold ms | tidb cold ms | ratio | anydbd warm ms | tidb warm ms | ratio |
|---|---|---:|---:|---:|---:|---:|---:|
| q1 |  | 959.933015 | 1081.193726 | 0.8878455284340042 | 817.417147 | 367.68028066666665 | 2.223173746271854 |
| q2 | yes | 170.0 | 640.0 | 0.265625 | 170.0 | 410.0 | 0.4146341463414634 |

## Assertions

| assertion | status | detail |
|---|---|---|
| plan_config_parity | PASS | sf=1, warm_repeat_cnt=3, cold_count=22, warm_count=66 |
| latency_finite | PASS | q1: cold 959.933015/1081.193726 ms, warm 817.417147/367.68028066666665 ms |
| latency_finite | PASS | q2: cold 170/640 ms, warm 170/410 ms |
| query_coverage | FAIL | q3 is absent from a TPC-H summary |
| query_coverage | FAIL | q4 is absent from a TPC-H summary |
| query_coverage | FAIL | q5 is absent from a TPC-H summary |
| query_coverage | FAIL | q6 is absent from a TPC-H summary |
| query_coverage | FAIL | q7 is absent from a TPC-H summary |
| query_coverage | FAIL | q8 is absent from a TPC-H summary |
| query_coverage | FAIL | q9 is absent from a TPC-H summary |
| query_coverage | FAIL | q10 is absent from a TPC-H summary |
| query_coverage | FAIL | q11 is absent from a TPC-H summary |
| query_coverage | FAIL | q12 is absent from a TPC-H summary |
| query_coverage | FAIL | q13 is absent from a TPC-H summary |
| query_coverage | FAIL | q14 is absent from a TPC-H summary |
| query_coverage | FAIL | q15 is absent from a TPC-H summary |
| query_coverage | FAIL | q16 is absent from a TPC-H summary |
| query_coverage | FAIL | q17 is absent from a TPC-H summary |
| query_coverage | FAIL | q18 is absent from a TPC-H summary |
| query_coverage | FAIL | q19 is absent from a TPC-H summary |
| query_coverage | FAIL | q20 is absent from a TPC-H summary |
| query_coverage | FAIL | q21 is absent from a TPC-H summary |
| query_coverage | FAIL | q22 is absent from a TPC-H summary |
| query_coverage | FAIL | 2 of 22 queries |
| warm_latency_measured | PASS | go-tpc reports two decimal places of seconds |
| tpch_output_check | FAIL | go-tpc Q2-Q22 failure lines: 4; Q1 checks=4 |
| tpch_q1_108_day_check | PASS | 4 Q1 runs matched q1.out |
| pg_persistence_tier | PASS | tier=strong_always fsync=on synchronous_commit=on server_version=18.7 |

