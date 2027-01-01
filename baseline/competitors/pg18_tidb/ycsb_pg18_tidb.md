# go-ycsb v1.0.3 anydbd vs tidb-server

- record_cnt: `1000000`
- op_cnt: `1000000`
- warmup_s: `30`
- generated_unix_s: `1798810372`
- assertions: `39/39`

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
- disk_free_gib: `126`
- warnings:
  - CPU governor is 'powersave' (prefer 'performance')

## Summary (Geometric Mean)

| metric | value | direction |
|---|---:|---|
| score_vs_tidb (ops ratio geomean) | 2.595x | higher is better (> 1.0x beats TiDB) |
| p50 ratio geomean | 0.268x | lower is better (< 1.0x beats TiDB) |
| p95 ratio geomean | 0.445x | lower is better (< 1.0x beats TiDB) |
| p99 ratio geomean | 0.558x | lower is better (< 1.0x beats TiDB) |
| anydbd OPS geomean | 39169.505 | higher is better |
| tidb-server OPS geomean | 15092.898 | baseline |
| anydbd p50 geomean us | 115.616 | lower is better |
| anydbd p99 geomean us | 2664.006 | lower is better |
| OPS wins | 12/12 | higher is better |

## Throughput

Ratios are `anydbd / tidb-server`; higher is better.

| workload | threads | anydbd OPS | tidb-server OPS | ratio |
|---|---:|---:|---:|---:|
| A | 8 | 5885.0 | 2445.4 | 2.406559254109757 |
| A | 16 | 14313.1 | 5029.8 | 2.8456598671915385 |
| A | 32 | 16175.1 | 6723.6 | 2.4057201499196856 |
| B | 8 | 32979.9 | 14406.4 | 2.2892533873833854 |
| B | 16 | 87262.2 | 26926.3 | 3.2407794609731004 |
| B | 32 | 75965.3 | 47880.0 | 1.586576858813701 |
| C | 8 | 195726.8 | 34547.2 | 5.66548953316043 |
| C | 16 | 232284.4 | 68836.5 | 3.3744365271331342 |
| C | 32 | 251017.0 | 92184.4 | 2.722987837421516 |
| F | 8 | 11082.0 | 3646.1 | 3.0394119744384414 |
| F | 16 | 17431.1 | 8512.3 | 2.047754425948334 |
| F | 32 | 19862.9 | 13369.6 | 1.485676460028722 |

## Tail latency (microseconds)

| workload | threads | anydbd p50 | anydbd p95 | anydbd p99 | tidb-server p50 | tidb-server p95 | tidb-server p99 |
|---|---:|---:|---:|---:|---:|---:|---:|
| A | 8 | 425.0 | 5731.0 | 7215.0 | 1066.0 | 8015.0 | 9791.0 |
| A | 16 | 780.0 | 1518.0 | 9423.0 | 1196.0 | 8447.0 | 13671.0 |
| A | 32 | 863.0 | 6135.0 | 12495.0 | 3817.0 | 11671.0 | 16511.0 |
| B | 8 | 40.0 | 815.0 | 5411.0 | 212.0 | 906.0 | 6219.0 |
| B | 16 | 51.0 | 747.0 | 1342.0 | 238.0 | 981.0 | 6463.0 |
| B | 32 | 73.0 | 917.0 | 1742.0 | 282.0 | 3689.0 | 8599.0 |
| C | 8 | 34.0 | 63.0 | 161.0 | 223.0 | 312.0 | 388.0 |
| C | 16 | 55.0 | 120.0 | 313.0 | 220.0 | 327.0 | 441.0 |
| C | 32 | 83.0 | 331.0 | 542.0 | 310.0 | 593.0 | 845.0 |
| F | 8 | 79.0 | 1347.0 | 5991.0 | 313.0 | 6711.0 | 8767.0 |
| F | 16 | 91.0 | 5515.0 | 6295.0 | 340.0 | 5987.0 | 10103.0 |
| F | 32 | 120.0 | 6011.0 | 11543.0 | 365.0 | 8783.0 | 14407.0 |

## Latency ratios

Ratios are `anydbd / tidb-server`; lower is better.

| workload | threads | p50 ratio | p95 ratio | p99 ratio |
|---|---:|---:|---:|---:|
| A | 8 | 0.398686679174484 | 0.7150343106674985 | 0.7369012358288224 |
| A | 16 | 0.6521739130434783 | 0.17970877234521132 | 0.6892692560895326 |
| A | 32 | 0.2260937909352895 | 0.5256618970096821 | 0.7567682151293077 |
| B | 8 | 0.18867924528301888 | 0.8995584988962473 | 0.8700755748512623 |
| B | 16 | 0.21428571428571427 | 0.7614678899082569 | 0.20764350920625096 |
| B | 32 | 0.25886524822695034 | 0.24857685009487665 | 0.20258169554599373 |
| C | 8 | 0.15246636771300448 | 0.20192307692307693 | 0.41494845360824745 |
| C | 16 | 0.25 | 0.3669724770642202 | 0.7097505668934241 |
| C | 32 | 0.267741935483871 | 0.5581787521079258 | 0.6414201183431952 |
| F | 8 | 0.2523961661341853 | 0.20071524362986143 | 0.6833580472225391 |
| F | 16 | 0.2676470588235294 | 0.9211625187907132 | 0.6230822527961991 |
| F | 32 | 0.3287671232876712 | 0.684390299442104 | 0.8012077462344693 |

## Assertions

| assertion | status | detail |
|---|---|---|
| plan_config_parity | PASS | record_cnt=1000000, op_cnt=1000000, warmup_s=30, thread_li=[8, 16, 32] |
| measured_operation_count | PASS | A 8T: anydbd 1000000, tidb-server 1000000 |
| no_operation_error | PASS | A 8T: 0 error rows, 0 failed ops |
| identical_workload_config | PASS | A 8T: record_cnt=1000000, op_cnt=1000000, warmup_s=30 |
| measured_operation_count | PASS | A 16T: anydbd 1000000, tidb-server 1000000 |
| no_operation_error | PASS | A 16T: 0 error rows, 0 failed ops |
| identical_workload_config | PASS | A 16T: record_cnt=1000000, op_cnt=1000000, warmup_s=30 |
| measured_operation_count | PASS | A 32T: anydbd 1000000, tidb-server 1000000 |
| no_operation_error | PASS | A 32T: 0 error rows, 0 failed ops |
| identical_workload_config | PASS | A 32T: record_cnt=1000000, op_cnt=1000000, warmup_s=30 |
| measured_operation_count | PASS | B 8T: anydbd 1000000, tidb-server 1000000 |
| no_operation_error | PASS | B 8T: 0 error rows, 0 failed ops |
| identical_workload_config | PASS | B 8T: record_cnt=1000000, op_cnt=1000000, warmup_s=30 |
| measured_operation_count | PASS | B 16T: anydbd 1000000, tidb-server 1000000 |
| no_operation_error | PASS | B 16T: 0 error rows, 0 failed ops |
| identical_workload_config | PASS | B 16T: record_cnt=1000000, op_cnt=1000000, warmup_s=30 |
| measured_operation_count | PASS | B 32T: anydbd 1000000, tidb-server 1000000 |
| no_operation_error | PASS | B 32T: 0 error rows, 0 failed ops |
| identical_workload_config | PASS | B 32T: record_cnt=1000000, op_cnt=1000000, warmup_s=30 |
| measured_operation_count | PASS | C 8T: anydbd 1000000, tidb-server 1000000 |
| no_operation_error | PASS | C 8T: 0 error rows, 0 failed ops |
| identical_workload_config | PASS | C 8T: record_cnt=1000000, op_cnt=1000000, warmup_s=30 |
| measured_operation_count | PASS | C 16T: anydbd 1000000, tidb-server 1000000 |
| no_operation_error | PASS | C 16T: 0 error rows, 0 failed ops |
| identical_workload_config | PASS | C 16T: record_cnt=1000000, op_cnt=1000000, warmup_s=30 |
| measured_operation_count | PASS | C 32T: anydbd 1000000, tidb-server 1000000 |
| no_operation_error | PASS | C 32T: 0 error rows, 0 failed ops |
| identical_workload_config | PASS | C 32T: record_cnt=1000000, op_cnt=1000000, warmup_s=30 |
| measured_operation_count | PASS | F 8T: anydbd 1500063, tidb-server 1500353 |
| no_operation_error | PASS | F 8T: 0 error rows, 0 failed ops |
| identical_workload_config | PASS | F 8T: record_cnt=1000000, op_cnt=1000000, warmup_s=30 |
| measured_operation_count | PASS | F 16T: anydbd 1500557, tidb-server 1499443 |
| no_operation_error | PASS | F 16T: 0 error rows, 0 failed ops |
| identical_workload_config | PASS | F 16T: record_cnt=1000000, op_cnt=1000000, warmup_s=30 |
| measured_operation_count | PASS | F 32T: anydbd 1500149, tidb-server 1500605 |
| no_operation_error | PASS | F 32T: 0 error rows, 0 failed ops |
| identical_workload_config | PASS | F 32T: record_cnt=1000000, op_cnt=1000000, warmup_s=30 |
| pair_coverage | PASS | 12 of 12 pairs |
| pg_persistence_tier | PASS | tier=strong_always fsync=on synchronous_commit=on server_version=18.7 |

