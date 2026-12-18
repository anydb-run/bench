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

