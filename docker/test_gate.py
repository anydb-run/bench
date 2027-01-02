#!/usr/bin/env python3
"""Unit tests for the PF2_04 offline benchmark regression gate (gate.py)."""

from __future__ import annotations

import copy
import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

BENCH_DIR = Path(__file__).resolve().parent.parent
BASELINE_DIR = BENCH_DIR / "baseline"
GATE_PY = Path(__file__).resolve().parent / "gate.py"
BENCH_SH = Path(__file__).resolve().parent / "bench.sh"
THRESHOLDS_JSON = BASELINE_DIR / "thresholds.json"


def run_gate(
    *args: str,
    expect_json: bool = False,
) -> tuple[subprocess.CompletedProcess[str], dict | None]:
    cmd = [sys.executable, str(GATE_PY), *args]
    proc = subprocess.run(cmd, capture_output=True, text=True, check=False)
    parsed = json.loads(proc.stdout) if expect_json else None
    return proc, parsed


def load_baseline(name: str) -> dict:
    with open(BASELINE_DIR / name, "r", encoding="utf-8") as fh:
        return json.load(fh)


def write_json(directory: Path, name: str, data: object) -> str:
    path = directory / name
    with open(path, "w", encoding="utf-8") as fh:
        json.dump(data, fh)
    return str(path)


def make_tpcc_report() -> dict:
    return {
        "title": "go-tpc v1.0.12 TPC-C anydbd vs tidb-server",
        "generated_unix_s": 1797660000,
        "warehouse_li": [10],
        "warmup_s": 30,
        "run_s": 60,
        "row_li": [
            {
                "warehouse_cnt": 10,
                "thread_cnt": 8,
                "tpmc_ratio": 1.2,
                "new_order_p50_ratio": 0.9,
                "new_order_p95_ratio": 0.9,
                "new_order_p99_ratio": 0.9,
                "payment_p50_ratio": 0.9,
                "payment_p95_ratio": 0.9,
                "payment_p99_ratio": 0.9,
                "anydb": {
                    "target": "anydbd",
                    "warehouse_cnt": 10,
                    "thread_cnt": 8,
                    "tpmc": {"tpm_c": 1000.0, "tpm_total": 2200.0, "efficiency_pct": 95.0},
                    "op_li": [
                        {"op": "NEW_ORDER", "count": 500, "p50_ms": 10.0, "p95_ms": 20.0, "p99_ms": 30.0},
                        {"op": "PAYMENT", "count": 500, "p50_ms": 5.0, "p95_ms": 10.0, "p99_ms": 15.0},
                    ],
                },
                "tidb": {
                    "target": "tidb-server",
                    "warehouse_cnt": 10,
                    "thread_cnt": 8,
                    "tpmc": {"tpm_c": 833.3, "tpm_total": 1800.0, "efficiency_pct": 90.0},
                    "op_li": [
                        {"op": "NEW_ORDER", "count": 500, "p50_ms": 11.1, "p95_ms": 22.2, "p99_ms": 33.3},
                        {"op": "PAYMENT", "count": 500, "p50_ms": 5.5, "p95_ms": 11.1, "p99_ms": 16.6},
                    ],
                },
            }
        ],
        "check_li": [{"name": "measured_operation_count", "passed": True, "detail": "ok"}],
    }


def make_sysbench_report() -> dict:
    return {
        "title": "sysbench 1.0.20 anydbd vs tidb-server",
        "generated_unix_s": 1797660000,
        "table_cnt": 4,
        "table_size": 100000,
        "warmup_s": 10,
        "run_s": 60,
        "row_li": [
            {
                "workload": "oltp_read_write",
                "thread_cnt": 16,
                "txn_ratio": 1.1,
                "query_ratio": 1.1,
                "p50_ratio": 0.9,
                "p95_ratio": 0.9,
                "p99_ratio": 0.9,
                "anydb": {
                    "target": "anydbd",
                    "workload": "oltp_read_write",
                    "thread_cnt": 16,
                    "txn_per_s": 2000.0,
                    "query_per_s": 40000.0,
                    "p50_ms": 4.0,
                    "p95_ms": 8.0,
                    "p99_ms": 12.0,
                },
                "tidb": {
                    "target": "tidb-server",
                    "workload": "oltp_read_write",
                    "thread_cnt": 16,
                    "txn_per_s": 1818.0,
                    "query_per_s": 36360.0,
                    "p50_ms": 4.4,
                    "p95_ms": 8.9,
                    "p99_ms": 13.3,
                },
            }
        ],
        "check_li": [{"name": "measured_event_count", "passed": True, "detail": "ok"}],
    }


def make_s3_report() -> dict:
    return {
        "title": "anydb s3 mixed-object benchmark",
        "mode": "smoke",
        "live": True,
        "generated_unix_s": 1797660000,
        "bucket": "bench-smoke",
        "obj_cnt": 64,
        "seeded_obj_cnt": 64,
        "round_cnt": 3,
        "round_secs": 5,
        "stream_window_bytes": 1048576,
        "expected_group_cnt": 1,
        "ryow_passed": True,
        "ryow_checked_cnt": 1,
        "ryow_detail": "head length and streamed digest matched",
        "seed_rss_delta_byte": 1048576,
        "rss_byte_per_obj": 16384.0,
        "group_li": [
            {
                "size_byte": 65536,
                "dist": "uniform",
                "mix": "read_only",
                "concurrency": 4,
                "phase_cold": {
                    "phase": "cold",
                    "round_idx": 0,
                    "op_cnt": 500,
                    "err_cnt": 0,
                    "socket_error_cnt": 0,
                    "byte_cnt": 32768000,
                    "elapsed_s": 0.4,
                    "throughput_byte_s": 81920000.0,
                    "p50_us": 450.0,
                    "p95_us": 800.0,
                    "p99_us": 1050.0,
                    "first_byte_p50_us": 260.0,
                    "first_byte_p99_us": 580.0,
                    "valid": True,
                    "rss_byte": 67108864.0,
                    "heap_peak_byte": 4194304,
                },
                "phase_warm": {
                    "phase": "warm",
                    "round_idx": 1,
                    "op_cnt": 600,
                    "err_cnt": 0,
                    "socket_error_cnt": 0,
                    "byte_cnt": 39321600,
                    "elapsed_s": 0.393216,
                    "throughput_byte_s": 100000000.0,
                    "p50_us": 400.0,
                    "p95_us": 700.0,
                    "p99_us": 900.0,
                    "first_byte_p50_us": 220.0,
                    "first_byte_p99_us": 500.0,
                    "valid": True,
                    "rss_byte": 67108864.0,
                    "heap_peak_byte": 4194304,
                },
                "median_throughput_byte_s": 100000000.0,
                "fluctuation_pct": 2.0,
                "cold_vs_warm_ratio": 0.8192,
                "bottleneck": "server",
                "warm_round_cnt": 3,
                "warm_throughput_li": [99000000.0, 100000000.0, 101000000.0],
            }
        ],
        "tier_amp_li": [],
        "server_write_amp": None,
        "memory_ablation": {
            "client_cnt": 4,
            "obj_byte": 65536,
            "window_byte": 65536,
            "buffered_peak_byte": 262144,
            "streamed_peak_byte": 262144,
            "buffered_time_ns": 500000,
            "streamed_time_ns": 480000,
            "buffered_status": 200,
            "streamed_status": 200,
            "peak_ratio": 1.0,
        },
        "cancel": {
            "executed": True,
            "key": "obj/65536/000000.bin",
            "range_status": 206,
            "range_prefix_ok": True,
            "range_terminal_chunk_absent": True,
            "range_decoded_byte": 4096,
            "range_content_range": "bytes 0-65535/65536",
            "put_status": 0,
            "put_absent_ok": True,
            "reread_status": 200,
            "reread_ok": True,
            "passed": True,
        },
        "cleanup": {
            "bucket": "bench-smoke",
            "seeded_obj_cnt": 64,
            "listed_obj_cnt": 64,
            "deleted_obj_cnt": 64,
            "remaining_obj_cnt": 0,
            "bucket_deleted": True,
            "clean": True,
            "cleanup_err": None,
        },
        "checks": [
            {"name": "s3_ryow_readable", "passed": True, "detail": "ok"},
            {"name": "s3_cancel_audit", "passed": True, "detail": "ok"},
            {"name": "s3_cleanup_clean", "passed": True, "detail": "ok"},
        ],
    }


def make_idle_bench_report(
    slot_meta: float = 96.0,
    meta_per_conn: float = 96.0,
    wake_p99: float = 500.0,
    remote_wake_p99: float | None = None,
    reclaim_ns: float | None = None,
) -> dict:
    rows = [
        {"dimension": "idle", "metric": "tier1_slot_meta_byte", "value": slot_meta, "unit": "B", "note": "slot"},
        {"dimension": "idle", "metric": "meta_byte_per_conn", "value": meta_per_conn, "unit": "B/conn", "note": "meta"},
        {"dimension": "idle", "metric": "wake_p50", "value": 100.0, "unit": "us", "note": "wake"},
        {"dimension": "idle", "metric": "wake_p99", "value": wake_p99, "unit": "us", "note": ""},
    ]
    if remote_wake_p99 is not None:
        rows.append(
            {"dimension": "idle", "metric": "remote_wake_p99", "value": remote_wake_p99, "unit": "us", "note": "remote"}
        )
    if reclaim_ns is not None:
        rows.append(
            {"dimension": "idle", "metric": "reclaim_ns", "value": reclaim_ns, "unit": "ns", "note": "reclaim"}
        )
    return {
        "title": "anydb idle-1m benchmark",
        "mode": "full",
        "live": True,
        "generated_unix_s": 1797660000,
        "row_li": rows,
        "ablation_li": [],
        "check_li": [{"name": "idle_slot_meta_budget", "passed": True, "detail": "ok"}],
    }


class TestGate(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.tmp = Path(self._tmp.name)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_real_baselines_self_compare(self) -> None:
        names = [
            "ycsb-8core.json",
            "analytic-pg-tpch-08c2b.json",
            "analytic-pg-clickbench.json",
            "valkey-meter-on.json",
        ]
        for name in names:
            with self.subTest(baseline=name):
                p = str(BASELINE_DIR / name)
                proc, out = run_gate("--baseline", p, "--current", p, "--json", expect_json=True)
                self.assertEqual(proc.returncode, 0, proc.stdout + proc.stderr)
                assert out is not None
                self.assertTrue(out["passed"])
                self.assertEqual(out["exit_code"], 0)
                self.assertEqual(out["summary"]["total_suites"], 1)

        joined = ",".join(str(BASELINE_DIR / n) for n in names)
        proc, out = run_gate("--baseline", joined, "--current", joined, "--json", expect_json=True)
        self.assertEqual(proc.returncode, 0, proc.stdout + proc.stderr)
        assert out is not None
        self.assertEqual(out["summary"]["total_suites"], 4)

    def test_throughput_drop_15pct_exits_1(self) -> None:
        base = load_baseline("ycsb-8core.json")
        cur = copy.deepcopy(base)
        cur["row_li"][0]["anydb"]["ops"] *= 0.85
        bp = write_json(self.tmp, "base.json", base)
        cp = write_json(self.tmp, "cur.json", cur)
        proc, out = run_gate("--baseline", bp, "--current", cp, "--json", expect_json=True)
        self.assertEqual(proc.returncode, 1, proc.stdout + proc.stderr)
        assert out is not None
        self.assertFalse(out["passed"])
        self.assertGreaterEqual(out["summary"]["regressions"], 1)

    def test_latency_rise_25pct_exits_1(self) -> None:
        for name, mutate in [
            ("ycsb-8core.json", lambda d: d["row_li"][0]["anydb"].__setitem__("p99_us", d["row_li"][0]["anydb"]["p99_us"] * 1.25)),
            ("analytic-pg-tpch-08c2b.json", lambda d: d["row_li"][0].__setitem__("anydb_warm_ms", d["row_li"][0]["anydb_warm_ms"] * 1.25)),
            ("analytic-pg-clickbench.json", lambda d: d["row_li"][0]["anydb"].__setitem__("warm_p50_us", d["row_li"][0]["anydb"]["warm_p50_us"] * 1.25)),
            ("valkey-meter-on.json", lambda d: [r.__setitem__("p50_us", r["p50_us"] * 1.25) for r in d["raw_rep_li"] if r["scenario"] == "point_read"]),
        ]:
            with self.subTest(baseline=name):
                base = load_baseline(name)
                cur = copy.deepcopy(base)
                mutate(cur)
                bp = write_json(self.tmp, f"b-{name}", base)
                cp = write_json(self.tmp, f"c-{name}", cur)
                proc, out = run_gate("--baseline", bp, "--current", cp, "--json", expect_json=True)
                self.assertEqual(proc.returncode, 1, proc.stdout + proc.stderr)
                assert out is not None
                self.assertGreaterEqual(out["summary"]["regressions"], 1)

    def test_exact_threshold_boundary(self) -> None:
        base = load_baseline("ycsb-8core.json")
        # Throughput: exact 10.0% drop passes, 10.1% drop fails.
        cur_eq = copy.deepcopy(base)
        cur_eq["row_li"][0]["anydb"]["ops"] = base["row_li"][0]["anydb"]["ops"] * 0.90
        cur_over = copy.deepcopy(base)
        cur_over["row_li"][0]["anydb"]["ops"] = base["row_li"][0]["anydb"]["ops"] * 0.899

        bp = write_json(self.tmp, "ycsb-b.json", base)
        ep = write_json(self.tmp, "ycsb-eq.json", cur_eq)
        op = write_json(self.tmp, "ycsb-over.json", cur_over)

        proc_eq, _ = run_gate("--baseline", bp, "--current", ep)
        self.assertEqual(proc_eq.returncode, 0, proc_eq.stdout + proc_eq.stderr)
        proc_over, _ = run_gate("--baseline", bp, "--current", op)
        self.assertEqual(proc_over.returncode, 1, proc_over.stdout + proc_over.stderr)

        # Latency: exact 20.0% rise passes, 20.1% rise fails.
        lat_eq = copy.deepcopy(base)
        lat_eq["row_li"][0]["anydb"]["p99_us"] = base["row_li"][0]["anydb"]["p99_us"] * 1.20
        lat_over = copy.deepcopy(base)
        lat_over["row_li"][0]["anydb"]["p99_us"] = base["row_li"][0]["anydb"]["p99_us"] * 1.201

        lep = write_json(self.tmp, "ycsb-leq.json", lat_eq)
        lop = write_json(self.tmp, "ycsb-lover.json", lat_over)

        proc_leq, _ = run_gate("--baseline", bp, "--current", lep)
        self.assertEqual(proc_leq.returncode, 0, proc_leq.stdout + proc_leq.stderr)
        proc_lover, _ = run_gate("--baseline", bp, "--current", lop)
        self.assertEqual(proc_lover.returncode, 1, proc_lover.stdout + proc_lover.stderr)

        # Geomean score_vs_tidb: exact 10.0% drop passes, 10.1% drop fails.
        base_sc = copy.deepcopy(base)
        base_sc["summary"] = {"score_vs_tidb": 2.0}
        sc_eq = copy.deepcopy(base_sc)
        sc_eq["summary"] = {"score_vs_tidb": 1.8}
        sc_over = copy.deepcopy(base_sc)
        sc_over["summary"] = {"score_vs_tidb": 2.0 * 0.899}

        bsp = write_json(self.tmp, "ycsb-sb.json", base_sc)
        sep = write_json(self.tmp, "ycsb-seq.json", sc_eq)
        sop = write_json(self.tmp, "ycsb-sover.json", sc_over)

        self.assertEqual(run_gate("--baseline", bsp, "--current", sep)[0].returncode, 0)
        self.assertEqual(run_gate("--baseline", bsp, "--current", sop)[0].returncode, 1)

    def test_check_li_failure_exits_1(self) -> None:
        base = load_baseline("ycsb-8core.json")
        cur = copy.deepcopy(base)
        cur["check_li"][0]["passed"] = False
        bp = write_json(self.tmp, "b.json", base)
        cp = write_json(self.tmp, "c.json", cur)
        proc, out = run_gate("--baseline", bp, "--current", cp, "--json", expect_json=True)
        self.assertEqual(proc.returncode, 1)
        assert out is not None
        self.assertEqual(out["summary"]["failed_checks"], 1)

    def test_scale_mismatch_exits_2(self) -> None:
        cases = [
            ("ycsb-8core.json", lambda d: d.__setitem__("record_cnt", d["record_cnt"] + 1)),
            ("ycsb-8core.json", lambda d: d.__setitem__("op_cnt", d["op_cnt"] + 1)),
            ("ycsb-8core.json", lambda d: d.__setitem__("warmup_s", d["warmup_s"] + 1)),
            ("analytic-pg-tpch-08c2b.json", lambda d: d.__setitem__("scale_factor", d["scale_factor"] + 1)),
            ("analytic-pg-clickbench.json", lambda d: d.__setitem__("row_cnt", d["row_cnt"] + 1)),
            ("valkey-meter-on.json", lambda d: d["params"].__setitem__("ops", d["params"]["ops"] + 1)),
        ]
        for idx, (name, mutate) in enumerate(cases):
            with self.subTest(case=idx, baseline=name):
                base = load_baseline(name)
                cur = copy.deepcopy(base)
                mutate(cur)
                bp = write_json(self.tmp, f"sb-{idx}.json", base)
                cp = write_json(self.tmp, f"sc-{idx}.json", cur)
                proc, out = run_gate("--baseline", bp, "--current", cp, "--json", expect_json=True)
                self.assertEqual(proc.returncode, 2, proc.stdout + proc.stderr)
                assert out is not None
                self.assertGreaterEqual(out["summary"]["errors"], 1)

    def test_missing_item_default_2_allow_missing_0(self) -> None:
        base = load_baseline("ycsb-8core.json")
        cur = copy.deepcopy(base)
        cur["row_li"] = cur["row_li"][:-1]
        bp = write_json(self.tmp, "b.json", base)
        cp = write_json(self.tmp, "c.json", cur)

        proc_strict, out_strict = run_gate("--baseline", bp, "--current", cp, "--json", expect_json=True)
        self.assertEqual(proc_strict.returncode, 2)
        assert out_strict is not None
        self.assertGreaterEqual(out_strict["summary"]["missing_items"], 1)

        proc_allow, out_allow = run_gate(
            "--baseline", bp, "--current", cp, "--allow-missing", "--json", expect_json=True
        )
        self.assertEqual(proc_allow.returncode, 0, proc_allow.stdout + proc_allow.stderr)
        assert out_allow is not None
        self.assertGreaterEqual(len(out_allow["warnings"]), 1)

    def test_unknown_schema_and_invalid_json_exit_2(self) -> None:
        unknown = write_json(self.tmp, "unknown.json", {"foo": "bar"})
        proc, out = run_gate("--baseline", unknown, "--current", unknown, "--json", expect_json=True)
        self.assertEqual(proc.returncode, 2)
        assert out is not None
        self.assertEqual(out["exit_code"], 2)

        bad_path = self.tmp / "bad.json"
        bad_path.write_text("{not json", encoding="utf-8")
        proc_bad, _ = run_gate("--baseline", str(bad_path), "--current", str(bad_path))
        self.assertEqual(proc_bad.returncode, 2)

        proc_args, _ = run_gate("--baseline", unknown)
        self.assertEqual(proc_args.returncode, 2)

    def test_idle_hard_limits(self) -> None:
        ok = make_idle_bench_report(slot_meta=112.0, meta_per_conn=112.0, wake_p99=1000.0, remote_wake_p99=1000.0)
        ok_p = write_json(self.tmp, "idle-ok.json", ok)
        proc_ok, _ = run_gate("--baseline", ok_p, "--current", ok_p)
        self.assertEqual(proc_ok.returncode, 0, proc_ok.stdout + proc_ok.stderr)

        reclaim_ok = make_idle_bench_report(
            slot_meta=112.0,
            meta_per_conn=112.0,
            wake_p99=1000.0,
            remote_wake_p99=1000.0,
            reclaim_ns=1000000000.0,
        )
        reclaim_ok_p = write_json(self.tmp, "idle-reclaim-ok.json", reclaim_ok)
        proc_reclaim_ok, _ = run_gate("--baseline", ok_p, "--current", reclaim_ok_p)
        self.assertEqual(proc_reclaim_ok.returncode, 0, proc_reclaim_ok.stdout + proc_reclaim_ok.stderr)
        proc_reclaim_self, _ = run_gate("--baseline", reclaim_ok_p, "--current", reclaim_ok_p)
        self.assertEqual(proc_reclaim_self.returncode, 0, proc_reclaim_self.stdout + proc_reclaim_self.stderr)

        for label, report in [
            ("slot_over", make_idle_bench_report(slot_meta=113.0, remote_wake_p99=1000.0)),
            ("meta_per_conn_over", make_idle_bench_report(meta_per_conn=112.1, remote_wake_p99=1000.0)),
            ("wake_p99_over", make_idle_bench_report(wake_p99=1000.1, remote_wake_p99=1000.0)),
            ("remote_wake_p99_over", make_idle_bench_report(remote_wake_p99=1200.0)),
            ("reclaim_ns_over", make_idle_bench_report(remote_wake_p99=1000.0, reclaim_ns=1000000001.0)),
        ]:
            with self.subTest(case=label):
                bad_p = write_json(self.tmp, f"{label}.json", report)
                proc, out = run_gate("--baseline", ok_p, "--current", bad_p, "--json", expect_json=True)
                self.assertEqual(proc.returncode, 1, proc.stdout + proc.stderr)
                assert out is not None
                self.assertGreaterEqual(out["summary"]["failed_hard_limits"], 1)

    def test_tpcc_sysbench_s3_valkey_smoke(self) -> None:
        # TPC-C
        tpcc_b = make_tpcc_report()
        tpcc_c = copy.deepcopy(tpcc_b)
        tpcc_c["row_li"][0]["anydb"]["tpmc"]["tpm_c"] = 800.0
        tb = write_json(self.tmp, "tpcc-b.json", tpcc_b)
        tc = write_json(self.tmp, "tpcc-c.json", tpcc_c)
        self.assertEqual(run_gate("--baseline", tb, "--current", tb)[0].returncode, 0)
        self.assertEqual(run_gate("--baseline", tb, "--current", tc)[0].returncode, 1)

        # sysbench
        sys_b = make_sysbench_report()
        sys_c = copy.deepcopy(sys_b)
        sys_c["row_li"][0]["anydb"]["txn_per_s"] = 1600.0
        sb = write_json(self.tmp, "sys-b.json", sys_b)
        sc = write_json(self.tmp, "sys-c.json", sys_c)
        self.assertEqual(run_gate("--baseline", sb, "--current", sb)[0].returncode, 0)
        self.assertEqual(run_gate("--baseline", sb, "--current", sc)[0].returncode, 1)

        # S3
        s3_b = make_s3_report()
        s3_c = copy.deepcopy(s3_b)
        s3_c["checks"][0]["passed"] = False
        s3b = write_json(self.tmp, "s3-b.json", s3_b)
        s3c = write_json(self.tmp, "s3-c.json", s3_c)
        self.assertEqual(run_gate("--baseline", s3b, "--current", s3b)[0].returncode, 0)
        self.assertEqual(run_gate("--baseline", s3b, "--current", s3c)[0].returncode, 1)

        # valkey_meter
        vk_b = load_baseline("valkey-meter-on.json")
        vk_c = copy.deepcopy(vk_b)
        for rep in vk_c["raw_rep_li"]:
            if rep["scenario"] == "point_read":
                rep["requests_per_s"] *= 0.80
        vkb = write_json(self.tmp, "vk-b.json", vk_b)
        vkc = write_json(self.tmp, "vk-c.json", vk_c)
        self.assertEqual(run_gate("--baseline", vkb, "--current", vkb)[0].returncode, 0)
        self.assertEqual(run_gate("--baseline", vkb, "--current", vkc)[0].returncode, 1)

    def test_zero_and_non_finite_safe(self) -> None:
        base = load_baseline("ycsb-8core.json")
        cur = copy.deepcopy(base)
        base["row_li"][0]["ops_ratio"] = 0.0
        cur["row_li"][0]["anydb"]["ops"] = float("nan")
        cur["row_li"][0]["anydb"]["p99_us"] = float("inf")
        bp = write_json(self.tmp, "zero-b.json", base)
        cp = write_json(self.tmp, "nan-c.json", cur)
        proc, _ = run_gate(
            "--baseline", bp, "--current", cp, "--thresholds", str(THRESHOLDS_JSON), "--allow-missing"
        )
        self.assertNotIn("ZeroDivisionError", proc.stderr)
        self.assertNotIn("ValueError", proc.stderr)
        self.assertEqual(proc.returncode, 0, proc.stdout + proc.stderr)

    def test_non_positive_latency_and_throughput_gated(self) -> None:
        # Sub-10ms TPC-H rounding to 0.00s (0.0 ms) must not be silently skipped.
        tpch_b = load_baseline("analytic-pg-tpch-08c2b.json")
        for label, b_warm, c_warm in [
            ("tpch_zero_base_regresses", 0.0, 50.0),
            ("tpch_zero_both", 0.0, 0.0),
            ("tpch_zero_cur", 50.0, 0.0),
            ("tpch_negative_cur", 50.0, -1.0),
        ]:
            with self.subTest(case=label):
                b = copy.deepcopy(tpch_b)
                c = copy.deepcopy(tpch_b)
                b["row_li"][0]["anydb_warm_ms"] = b_warm
                c["row_li"][0]["anydb_warm_ms"] = c_warm
                bp = write_json(self.tmp, f"{label}-b.json", b)
                cp = write_json(self.tmp, f"{label}-c.json", c)
                proc, out = run_gate("--baseline", bp, "--current", cp, "--json", expect_json=True)
                self.assertEqual(proc.returncode, 1, proc.stdout + proc.stderr)
                assert out is not None
                self.assertEqual(out["suites"][0]["regressions"][0]["metric"], "warm_ms")
                self.assertEqual(out["suites"][0]["regressions"][0]["reason"], "non_positive_latency")

        # Real throughput <= 0 must be gated on both baseline and current.
        ycsb_b = load_baseline("ycsb-8core.json")
        for label, b_ops, c_ops in [
            ("ycsb_zero_base", 0.0, 1000.0),
            ("ycsb_zero_cur", 1000.0, 0.0),
            ("ycsb_zero_both", 0.0, 0.0),
        ]:
            with self.subTest(case=label):
                b = copy.deepcopy(ycsb_b)
                c = copy.deepcopy(ycsb_b)
                b["row_li"][0]["anydb"]["ops"] = b_ops
                c["row_li"][0]["anydb"]["ops"] = c_ops
                bp = write_json(self.tmp, f"{label}-b.json", b)
                cp = write_json(self.tmp, f"{label}-c.json", c)
                proc, out = run_gate("--baseline", bp, "--current", cp, "--json", expect_json=True)
                self.assertEqual(proc.returncode, 1, proc.stdout + proc.stderr)
                assert out is not None
                self.assertEqual(out["suites"][0]["regressions"][0]["metric"], "ops")
                self.assertEqual(out["suites"][0]["regressions"][0]["reason"], "non_positive_throughput")

        # Explicit non-latency counts and percentage fluctuation at 0.0 remain valid,
        # while a zero latency metric in bench_report is gated.
        br_b = {
            "title": "bench report zero check",
            "mode": "smoke",
            "live": True,
            "row_li": [
                {"dimension": "s3_object", "metric": "parked_cnt", "value": 0.0, "unit": "count", "note": ""},
                {"dimension": "s3_object", "metric": "fluctuation_pct", "value": 0.0, "unit": "%", "note": ""},
                {"dimension": "idle", "metric": "wake_p99", "value": 100.0, "unit": "us", "note": ""},
            ],
            "ablation_li": [],
            "check_li": [],
        }
        br_c_ok = copy.deepcopy(br_b)
        br_c_bad = copy.deepcopy(br_b)
        br_c_bad["row_li"][2]["value"] = 0.0
        br_bp = write_json(self.tmp, "br-b.json", br_b)
        br_okp = write_json(self.tmp, "br-ok.json", br_c_ok)
        br_badp = write_json(self.tmp, "br-bad.json", br_c_bad)
        self.assertEqual(run_gate("--baseline", br_bp, "--current", br_okp)[0].returncode, 0)
        proc_br, out_br = run_gate("--baseline", br_bp, "--current", br_badp, "--json", expect_json=True)
        self.assertEqual(proc_br.returncode, 1, proc_br.stdout + proc_br.stderr)
        assert out_br is not None
        self.assertEqual(out_br["suites"][0]["regressions"][0]["reason"], "non_positive_latency")

    def test_mail_schema_gate(self) -> None:
        base = {
            "title": "anydb mail smtp benchmark",
            "mode": "smoke",
            "live": True,
            "msg_bytes": 4096,
            "round_cnt": 3,
            "round_secs": 5,
            "expected_group_cnt": 2,
            "group_li": [
                {
                    "role": "submit_465",
                    "msg_bytes": 4096,
                    "concurrency": 8,
                    "qps": 1000.0,
                    "throughput_byte_s": 4096000.0,
                    "p50_us": 6500.0,
                    "p95_us": 9800.0,
                    "p99_us": 12000.0,
                    "tls_p50_us": 1800.0,
                    "tls_p95_us": 2600.0,
                    "tls_p99_us": 3400.0,
                    "queue_p50_us": 1200.0,
                    "queue_p95_us": 2100.0,
                    "queue_p99_us": 3000.0,
                },
                {
                    "role": "inbound_25",
                    "msg_bytes": 4096,
                    "concurrency": 8,
                    "qps": 1200.0,
                    "throughput_byte_s": 4915200.0,
                    "p50_us": 5000.0,
                    "p95_us": 8000.0,
                    "p99_us": 10000.0,
                    "tls_p50_us": None,
                    "tls_p95_us": None,
                    "tls_p99_us": None,
                    "queue_p50_us": 900.0,
                    "queue_p95_us": 1600.0,
                    "queue_p99_us": 2500.0,
                },
            ],
            "check_li": [{"name": "mail_all_roles_reachable", "passed": True, "detail": "2/2 ok"}],
        }
        bp = write_json(self.tmp, "mail-b.json", base)
        self.assertEqual(run_gate("--baseline", bp, "--current", bp)[0].returncode, 0)

        drop_qps = copy.deepcopy(base)
        drop_qps["group_li"][0]["qps"] = 850.0
        dp = write_json(self.tmp, "mail-qps.json", drop_qps)
        self.assertEqual(run_gate("--baseline", bp, "--current", dp)[0].returncode, 1)

        rise_tls = copy.deepcopy(base)
        rise_tls["group_li"][0]["tls_p99_us"] = 4500.0
        tp = write_json(self.tmp, "mail-tls.json", rise_tls)
        self.assertEqual(run_gate("--baseline", bp, "--current", tp)[0].returncode, 1)

        bad_scale = copy.deepcopy(base)
        bad_scale["msg_bytes"] = 8192
        sp = write_json(self.tmp, "mail-scale.json", bad_scale)
        self.assertEqual(run_gate("--baseline", bp, "--current", sp)[0].returncode, 2)

    def test_point_in_schema_gate(self) -> None:
        base = {
            "benchmark": "point_in",
            "endpoint": "127.0.0.1:5432",
            "db": "postgres",
            "rows": 10000,
            "ops": 2000,
            "warmup": 200,
            "txn_mode": "autocommit",
            "index_mode": "primary_key",
            "results": [
                {
                    "in_size": 1,
                    "ops": 2000,
                    "warmup": 200,
                    "rows_per_op": 1,
                    "elapsed_s": 0.2,
                    "qps": 10000.0,
                    "mean_us": 90.0,
                    "p50_us": 85.0,
                    "p95_us": 120.0,
                    "p99_us": 160.0,
                    "p999_us": 220.0,
                    "max_us": 400.0,
                },
                {
                    "in_size": 16,
                    "ops": 2000,
                    "warmup": 200,
                    "rows_per_op": 16,
                    "elapsed_s": 0.25,
                    "qps": 8000.0,
                    "mean_us": 120.0,
                    "p50_us": 110.0,
                    "p95_us": 160.0,
                    "p99_us": 200.0,
                    "p999_us": 280.0,
                    "max_us": 500.0,
                },
            ],
        }
        bp = write_json(self.tmp, "point_in-b.json", base)
        proc_ok, out_ok = run_gate("--baseline", bp, "--current", bp, "--json", expect_json=True)
        self.assertEqual(proc_ok.returncode, 0, proc_ok.stdout + proc_ok.stderr)
        assert out_ok is not None
        self.assertTrue(out_ok["passed"])
        self.assertEqual(out_ok["suites"][0]["schema"], "point_in")

        # QPS drop > 10% triggers exit 1.
        drop_qps = copy.deepcopy(base)
        drop_qps["results"][0]["qps"] = 8500.0
        qp = write_json(self.tmp, "point_in-qps.json", drop_qps)
        proc_qps, out_qps = run_gate("--baseline", bp, "--current", qp, "--json", expect_json=True)
        self.assertEqual(proc_qps.returncode, 1, proc_qps.stdout + proc_qps.stderr)
        assert out_qps is not None
        self.assertEqual(out_qps["suites"][0]["regressions"][0]["item"], "in-1")
        self.assertEqual(out_qps["suites"][0]["regressions"][0]["metric"], "qps")

        # Latency tail rise > 20% triggers exit 1.
        for metric in ("mean_us", "p50_us", "p95_us", "p99_us", "p999_us", "max_us"):
            with self.subTest(metric=metric):
                rise_lat = copy.deepcopy(base)
                rise_lat["results"][1][metric] = base["results"][1][metric] * 1.25
                lp = write_json(self.tmp, f"point_in-{metric}.json", rise_lat)
                proc_lat, out_lat = run_gate(
                    "--baseline", bp, "--current", lp, "--json", expect_json=True
                )
                self.assertEqual(proc_lat.returncode, 1, proc_lat.stdout + proc_lat.stderr)
                assert out_lat is not None
                self.assertEqual(out_lat["suites"][0]["regressions"][0]["item"], "in-16")
                self.assertEqual(out_lat["suites"][0]["regressions"][0]["metric"], metric)

        # Scale mismatches trigger exit 2.
        for field, bad_val in (
            ("rows", 20000),
            ("ops", 4000),
            ("warmup", 400),
            ("txn_mode", "explicit"),
            ("index_mode", "unique_idx"),
        ):
            with self.subTest(scale_field=field):
                bad_scale = copy.deepcopy(base)
                bad_scale[field] = bad_val
                sp = write_json(self.tmp, f"point_in-scale-{field}.json", bad_scale)
                self.assertEqual(run_gate("--baseline", bp, "--current", sp)[0].returncode, 2)

        # Missing in_size item exits 2 strictly, 0 with --allow-missing.
        missing_item = copy.deepcopy(base)
        missing_item["results"] = missing_item["results"][:1]
        mp = write_json(self.tmp, "point_in-missing.json", missing_item)
        self.assertEqual(run_gate("--baseline", bp, "--current", mp)[0].returncode, 2)
        self.assertEqual(
            run_gate("--baseline", bp, "--current", mp, "--allow-missing")[0].returncode, 0
        )

    def test_p999_gating_across_suites(self) -> None:
        # YCSB TOTAL p999_us regression exits 1.
        ycsb_b = load_baseline("ycsb-8core.json")
        ycsb_c = copy.deepcopy(ycsb_b)
        for op in ycsb_c["row_li"][0]["anydb"]["op_li"]:
            if op["op"] == "TOTAL":
                op["p999_us"] *= 1.30
        ybp = write_json(self.tmp, "ycsb-p999-b.json", ycsb_b)
        ycp = write_json(self.tmp, "ycsb-p999-c.json", ycsb_c)
        proc_y, out_y = run_gate("--baseline", ybp, "--current", ycp, "--json", expect_json=True)
        self.assertEqual(proc_y.returncode, 1, proc_y.stdout + proc_y.stderr)
        assert out_y is not None
        self.assertEqual(out_y["suites"][0]["regressions"][0]["metric"], "p999_us")

        # S3 warm p999_us and first_byte_p999_us regressions exit 1.
        s3_b = make_s3_report()
        s3_b["group_li"][0]["phase_warm"]["p999_us"] = 1200.0
        s3_b["group_li"][0]["phase_warm"]["first_byte_p999_us"] = 700.0
        s3_bp = write_json(self.tmp, "s3-p999-b.json", s3_b)
        for field, expected_metric in [
            ("p999_us", "warm_p999_us"),
            ("first_byte_p999_us", "first_byte_p999_us"),
        ]:
            s3_c = copy.deepcopy(s3_b)
            s3_c["group_li"][0]["phase_warm"][field] *= 1.30
            s3_cp = write_json(self.tmp, f"s3-{field}.json", s3_c)
            proc_s, out_s = run_gate("--baseline", s3_bp, "--current", s3_cp, "--json", expect_json=True)
            self.assertEqual(proc_s.returncode, 1, proc_s.stdout + proc_s.stderr)
            assert out_s is not None
            self.assertEqual(out_s["suites"][0]["regressions"][0]["metric"], expected_metric)

        # Mail p999_us / tls_p999_us / queue_p999_us regressions exit 1.
        mail_b = {
            "title": "anydb mail smtp benchmark",
            "mode": "smoke",
            "live": True,
            "msg_bytes": 4096,
            "round_cnt": 3,
            "round_secs": 5,
            "expected_group_cnt": 1,
            "group_li": [
                {
                    "role": "submit_465",
                    "msg_bytes": 4096,
                    "concurrency": 8,
                    "qps": 1000.0,
                    "throughput_byte_s": 4096000.0,
                    "p50_us": 6500.0,
                    "p95_us": 9800.0,
                    "p99_us": 12000.0,
                    "p999_us": 15000.0,
                    "tls_p50_us": 1800.0,
                    "tls_p95_us": 2600.0,
                    "tls_p99_us": 3400.0,
                    "tls_p999_us": 4500.0,
                    "queue_p50_us": 1200.0,
                    "queue_p95_us": 2100.0,
                    "queue_p99_us": 3000.0,
                    "queue_p999_us": 4200.0,
                }
            ],
            "check_li": [{"name": "mail_all_roles_reachable", "passed": True, "detail": "1/1 ok"}],
        }
        mail_bp = write_json(self.tmp, "mail-p999-b.json", mail_b)
        for field in ("p999_us", "tls_p999_us", "queue_p999_us"):
            mail_c = copy.deepcopy(mail_b)
            mail_c["group_li"][0][field] *= 1.30
            mail_cp = write_json(self.tmp, f"mail-{field}.json", mail_c)
            proc_m, out_m = run_gate("--baseline", mail_bp, "--current", mail_cp, "--json", expect_json=True)
            self.assertEqual(proc_m.returncode, 1, proc_m.stdout + proc_m.stderr)
            assert out_m is not None
            self.assertEqual(out_m["suites"][0]["regressions"][0]["metric"], field)

        # TPC-C p999_ms regression exits 1.
        tpcc_b = make_tpcc_report()
        tpcc_b["row_li"][0]["anydb"]["op_li"][0]["p999_ms"] = 45.0
        tpcc_c = copy.deepcopy(tpcc_b)
        tpcc_c["row_li"][0]["anydb"]["op_li"][0]["p999_ms"] = 60.0
        tpcc_bp = write_json(self.tmp, "tpcc-p999-b.json", tpcc_b)
        tpcc_cp = write_json(self.tmp, "tpcc-p999-c.json", tpcc_c)
        proc_t, out_t = run_gate("--baseline", tpcc_bp, "--current", tpcc_cp, "--json", expect_json=True)
        self.assertEqual(proc_t.returncode, 1, proc_t.stdout + proc_t.stderr)
        assert out_t is not None
        self.assertEqual(out_t["suites"][0]["regressions"][0]["metric"], "NEW_ORDER.p999_ms")

    def test_valkey_tcp_schema_gate(self) -> None:
        base = {
            "benchmark": "valkey_tcp",
            "title": "anydb valkey tcp benchmark",
            "git_sha": "deadbeef",
            "mismatch_cnt": 0,
            "params": {
                "ops": 10000,
                "warmup": 500,
                "sessions": [8, 32],
                "keys": 10000,
                "repeats": 3,
                "persistence_tier": "strong_always",
                "topology_tier": "single_node_wal",
                "metering_enabled": False,
            },
            "checks": [
                {"name": "zero_errors", "passed": True, "detail": "0 errors"},
                {"name": "zero_payload_mismatches", "passed": True, "detail": "mismatch_cnt=0"},
                {"name": "zero_connection_resets", "passed": True, "detail": "0 resets"},
                {"name": "rss_no_monotonic_leak", "passed": True, "detail": "bounded"},
            ],
            "group_li": [
                {
                    "target": "anydb",
                    "persistence_tier": "strong_always",
                    "topology_tier": "single_node_wal",
                    "command": "GET",
                    "pipeline": 1,
                    "sessions": 8,
                    "qps": 120000.0,
                    "p50_us": 60.0,
                    "p95_us": 110.0,
                    "p99_us": 160.0,
                    "p999_us": 260.0,
                    "peak_rss_byte": 67108864,
                    "competitor_qps_ratio": 1.05,
                    "mismatch_cnt": 0,
                },
                {
                    "target": "anydb",
                    "persistence_tier": "strong_always",
                    "topology_tier": "single_node_wal",
                    "command": "EVALSHA",
                    "pipeline": 16,
                    "sessions": 32,
                    "qps": 450000.0,
                    "p50_us": 220.0,
                    "p95_us": 390.0,
                    "p99_us": 520.0,
                    "p999_us": 810.0,
                    "peak_rss_byte": 71303168,
                    "competitor_qps_ratio": 1.12,
                    "mismatch_cnt": 0,
                },
                {
                    "target": "valkey_9_2_2",
                    "persistence_tier": "strong_always",
                    "topology_tier": "single_node_wal",
                    "command": "GET",
                    "pipeline": 1,
                    "sessions": 8,
                    "qps": 114000.0,
                    "p50_us": 65.0,
                    "p95_us": 120.0,
                    "p99_us": 180.0,
                    "p999_us": 300.0,
                    "peak_rss_byte": 50331648,
                    "competitor_qps_ratio": None,
                    "mismatch_cnt": 0,
                },
                {
                    "target": "redis_server",
                    "persistence_tier": "strong_always",
                    "topology_tier": "single_node_wal",
                    "command": "GET",
                    "pipeline": 1,
                    "sessions": 8,
                    "qps": 110000.0,
                    "p50_us": 68.0,
                    "p95_us": 125.0,
                    "p99_us": 190.0,
                    "p999_us": 320.0,
                    "peak_rss_byte": 52428800,
                    "competitor_qps_ratio": None,
                    "mismatch_cnt": 0,
                },
            ],
        }
        bp = write_json(self.tmp, "valkey_tcp-b.json", base)
        proc_ok, out_ok = run_gate("--baseline", bp, "--current", bp, "--json", expect_json=True)
        self.assertEqual(proc_ok.returncode, 0, proc_ok.stdout + proc_ok.stderr)
        assert out_ok is not None
        self.assertTrue(out_ok["passed"])
        self.assertEqual(out_ok["suites"][0]["schema"], "valkey_tcp")

        # Competitor jitter must not fail AnyDB gate.
        comp_jitter = copy.deepcopy(base)
        comp_jitter["group_li"][2]["qps"] = 50000.0
        comp_jitter["group_li"][2]["p99_us"] = 9999.0
        comp_jitter["group_li"][3]["qps"] = 40000.0
        comp_jitter["group_li"][3]["p99_us"] = 9999.0
        cjp = write_json(self.tmp, "valkey_tcp-comp.json", comp_jitter)
        self.assertEqual(run_gate("--baseline", bp, "--current", cjp)[0].returncode, 0)

        # AnyDB QPS drop > 10% exits 1.
        drop_qps = copy.deepcopy(base)
        drop_qps["group_li"][0]["qps"] = 100000.0
        qp = write_json(self.tmp, "valkey_tcp-qps.json", drop_qps)
        proc_qps, out_qps = run_gate("--baseline", bp, "--current", qp, "--json", expect_json=True)
        self.assertEqual(proc_qps.returncode, 1, proc_qps.stdout + proc_qps.stderr)
        assert out_qps is not None
        self.assertEqual(out_qps["suites"][0]["regressions"][0]["item"], "anydb-GET-p1-c8")
        self.assertEqual(out_qps["suites"][0]["regressions"][0]["metric"], "qps")

        # AnyDB tail latency & peak_rss_byte rise > 20% exits 1.
        for metric in ("p50_us", "p95_us", "p99_us", "p999_us", "peak_rss_byte"):
            with self.subTest(metric=metric):
                rise_m = copy.deepcopy(base)
                rise_m["group_li"][1][metric] = int(base["group_li"][1][metric] * 1.25)
                lp = write_json(self.tmp, f"valkey_tcp-{metric}.json", rise_m)
                proc_m, out_m = run_gate(
                    "--baseline", bp, "--current", lp, "--json", expect_json=True
                )
                self.assertEqual(proc_m.returncode, 1, proc_m.stdout + proc_m.stderr)
                assert out_m is not None
                self.assertEqual(out_m["suites"][0]["regressions"][0]["item"], "anydb-EVALSHA-p16-c32")
                self.assertEqual(out_m["suites"][0]["regressions"][0]["metric"], metric)

        # Failed check or non-zero mismatch_cnt exits 1.
        bad_chk = copy.deepcopy(base)
        bad_chk["checks"][0]["passed"] = False
        bcp = write_json(self.tmp, "valkey_tcp-chk.json", bad_chk)
        self.assertEqual(run_gate("--baseline", bp, "--current", bcp)[0].returncode, 1)

        bad_mm = copy.deepcopy(base)
        bad_mm["mismatch_cnt"] = 1
        bad_mm["group_li"][0]["mismatch_cnt"] = 1
        mmp = write_json(self.tmp, "valkey_tcp-mm.json", bad_mm)
        self.assertEqual(run_gate("--baseline", bp, "--current", mmp)[0].returncode, 1)

        # Scale mismatches exit 2.
        for field, bad_val in (
            ("ops", 20000),
            ("warmup", 1000),
            ("sessions", [8, 64]),
            ("keys", 20000),
            ("repeats", 5),
            ("persistence_tier", "ref_everysec"),
            ("topology_tier", "three_node_quorum"),
            ("metering_enabled", True),
        ):
            with self.subTest(scale_field=field):
                bad_scale = copy.deepcopy(base)
                bad_scale["params"][field] = bad_val
                sp = write_json(self.tmp, f"valkey_tcp-scale-{field}.json", bad_scale)
                self.assertEqual(run_gate("--baseline", bp, "--current", sp)[0].returncode, 2)

        # Missing group exits 2 strictly, 0 with --allow-missing.
        missing_group = copy.deepcopy(base)
        missing_group["group_li"] = [base["group_li"][0], base["group_li"][2]]
        mp = write_json(self.tmp, "valkey_tcp-missing.json", missing_group)
        self.assertEqual(run_gate("--baseline", bp, "--current", mp)[0].returncode, 2)
        self.assertEqual(
            run_gate("--baseline", bp, "--current", mp, "--allow-missing")[0].returncode, 0
        )

    def test_worker_cross_schema_gate(self) -> None:
        base = {
            "benchmark": "worker_cross",
            "title": "anydb worker cross-protocol benchmark",
            "git_sha": "deadbeef",
            "topology_tier": "single_node_wal",
            "persistence_tier": "strong_always",
            "mismatch_cnt": 0,
            "zero_tcp_verified": True,
            "params": {
                "requests": 10000,
                "warmup": 500,
                "concurrency": [32],
                "topology_tier": "single_node_wal",
                "persistence_tier": "strong_always",
                "workload_mix": "composite_biz",
                "trace_syscall": True,
            },
            "checks": [
                {"name": "worker_cross_matrix_complete", "passed": True, "detail": "3 of 3 groups"},
                {"name": "exclusive_serial_window", "passed": True, "detail": "clean"},
                {"name": "result_consistency_ok", "passed": True, "detail": "verified"},
                {"name": "zero_internal_tcp", "passed": True, "detail": "0 connect 0 send"},
            ],
            "group_li": [
                {
                    "group": "embedded_worker",
                    "competitor_name": "anydb_worker",
                    "topology_tier": "single_node_wal",
                    "persistence_tier": "strong_always",
                    "workload": "composite_biz",
                    "concurrency": 32,
                    "qps": 85000.0,
                    "p50_us": 320.0,
                    "p95_us": 580.0,
                    "p99_us": 810.0,
                    "p999_us": 1350.0,
                    "trace_status": "collected_bpftrace",
                    "syscall_per_req": 4.2,
                    "ctx_switch_per_req": 0.4,
                    "internal_tcp_connect_cnt": 0,
                    "internal_loopback_send_cnt": 0,
                },
                {
                    "group": "external_tcp_anydb",
                    "competitor_name": "anydb_tcp",
                    "topology_tier": "single_node_wal",
                    "persistence_tier": "strong_always",
                    "workload": "composite_biz",
                    "concurrency": 32,
                    "qps": 42000.0,
                    "p50_us": 680.0,
                    "p95_us": 1200.0,
                    "p99_us": 1750.0,
                    "p999_us": 2900.0,
                    "syscall_per_req": 18.5,
                    "ctx_switch_per_req": 2.4,
                    "internal_tcp_connect_cnt": 12,
                    "internal_loopback_send_cnt": 30000,
                },
                {
                    "group": "external_tcp_competitor",
                    "competitor_name": "valkey",
                    "topology_tier": "single_node_wal",
                    "persistence_tier": "strong_always",
                    "workload": "composite_biz",
                    "concurrency": 32,
                    "qps": 39000.0,
                    "p50_us": 740.0,
                    "p95_us": 1300.0,
                    "p99_us": 1900.0,
                    "p999_us": 3200.0,
                    "syscall_per_req": None,
                    "ctx_switch_per_req": None,
                    "internal_tcp_connect_cnt": None,
                    "internal_loopback_send_cnt": None,
                },
            ],
            "decomposition_li": [
                {
                    "kind": "a_vs_b",
                    "workload": "composite_biz",
                    "concurrency": 32,
                    "qps_ratio": 2.024,
                    "p50_diff_us": -360.0,
                    "p99_diff_us": -940.0,
                    "syscall_saved_per_req": 14.3,
                    "ctx_switch_saved_per_req": 2.0,
                }
            ],
        }
        bp = write_json(self.tmp, "worker_cross-b.json", base)
        proc_ok, out_ok = run_gate("--baseline", bp, "--current", bp, "--json", expect_json=True)
        self.assertEqual(proc_ok.returncode, 0, proc_ok.stdout + proc_ok.stderr)
        assert out_ok is not None
        self.assertTrue(out_ok["passed"])
        self.assertEqual(out_ok["suites"][0]["schema"], "worker_cross")

        # Hard limit: embedded_worker must have 0 internal TCP connect/send.
        for field in ("internal_tcp_connect_cnt", "internal_loopback_send_cnt"):
            with self.subTest(hard_limit=field):
                bad_hl = copy.deepcopy(base)
                bad_hl["group_li"][0][field] = 1
                hlp = write_json(self.tmp, f"wc-hl-{field}.json", bad_hl)
                proc_hl, out_hl = run_gate(
                    "--baseline", bp, "--current", hlp, "--json", expect_json=True
                )
                self.assertEqual(proc_hl.returncode, 1, proc_hl.stdout + proc_hl.stderr)
                assert out_hl is not None
                self.assertGreaterEqual(out_hl["summary"]["failed_hard_limits"], 1)

        # Missing trace counts, trace_syscall=False, partial_perf_only, or mismatch_cnt>0 all exit 1.
        missing_trace = copy.deepcopy(base)
        missing_trace["group_li"][0]["internal_tcp_connect_cnt"] = None
        mtp = write_json(self.tmp, "wc-missing-trace.json", missing_trace)
        self.assertEqual(run_gate("--baseline", bp, "--current", mtp)[0].returncode, 1)

        no_trace = copy.deepcopy(base)
        no_trace["zero_tcp_verified"] = False
        no_trace["params"]["trace_syscall"] = False
        for grp in no_trace["group_li"]:
            grp["trace_status"] = "disabled"
            grp["syscall_per_req"] = None
            grp["ctx_switch_per_req"] = None
            grp["internal_tcp_connect_cnt"] = None
            grp["internal_loopback_send_cnt"] = None
        ntp = write_json(self.tmp, "wc-no-trace.json", no_trace)
        self.assertEqual(run_gate("--baseline", ntp, "--current", ntp)[0].returncode, 1)
        self.assertEqual(
            run_gate("--baseline", bp, "--current", ntp, "--allow-missing")[0].returncode, 1
        )

        perf_only = copy.deepcopy(base)
        perf_only["zero_tcp_verified"] = False
        perf_only["group_li"][0]["trace_status"] = "partial_perf_only"
        pop = write_json(self.tmp, "wc-perf-only.json", perf_only)
        self.assertEqual(run_gate("--baseline", bp, "--current", pop)[0].returncode, 1)

        bad_mm = copy.deepcopy(base)
        bad_mm["mismatch_cnt"] = 2
        mmp = write_json(self.tmp, "wc-mismatch.json", bad_mm)
        self.assertEqual(run_gate("--baseline", bp, "--current", mmp)[0].returncode, 1)

        # QPS drop > 10% exits 1.
        drop_qps = copy.deepcopy(base)
        drop_qps["group_li"][0]["qps"] = 72000.0
        qp = write_json(self.tmp, "wc-qps.json", drop_qps)
        self.assertEqual(run_gate("--baseline", bp, "--current", qp)[0].returncode, 1)

        # Latency & syscall/ctx_switch rise > 20% exits 1.
        for metric in ("p50_us", "p95_us", "p99_us", "p999_us", "syscall_per_req", "ctx_switch_per_req"):
            with self.subTest(metric=metric):
                rise = copy.deepcopy(base)
                rise["group_li"][0][metric] = base["group_li"][0][metric] * 1.25
                rp = write_json(self.tmp, f"wc-{metric}.json", rise)
                proc_r, out_r = run_gate(
                    "--baseline", bp, "--current", rp, "--json", expect_json=True
                )
                self.assertEqual(proc_r.returncode, 1, proc_r.stdout + proc_r.stderr)
                assert out_r is not None
                self.assertEqual(out_r["suites"][0]["regressions"][0]["metric"], metric)

        # Failed check exits 1.
        bad_chk = copy.deepcopy(base)
        bad_chk["checks"][1]["passed"] = False
        bcp = write_json(self.tmp, "wc-chk.json", bad_chk)
        self.assertEqual(run_gate("--baseline", bp, "--current", bcp)[0].returncode, 1)

        # Scale mismatches exit 2.
        for field, bad_val in (
            ("requests", 20000),
            ("warmup", 1000),
            ("concurrency", [8, 32]),
            ("topology_tier", "three_node_quorum"),
            ("persistence_tier", "ref_everysec"),
            ("workload_mix", "pg_point_rw"),
        ):
            with self.subTest(scale_field=field):
                bad_scale = copy.deepcopy(base)
                bad_scale["params"][field] = bad_val
                sp = write_json(self.tmp, f"wc-scale-{field}.json", bad_scale)
                self.assertEqual(run_gate("--baseline", bp, "--current", sp)[0].returncode, 2)

        # Missing item exits 2 strictly, 0 with --allow-missing.
        missing_item = copy.deepcopy(base)
        missing_item["group_li"] = base["group_li"][:2]
        mp = write_json(self.tmp, "wc-missing.json", missing_item)
        self.assertEqual(run_gate("--baseline", bp, "--current", mp)[0].returncode, 2)
        self.assertEqual(
            run_gate("--baseline", bp, "--current", mp, "--allow-missing")[0].returncode, 0
        )

        # --ignore-competitor-regression ignores external_tcp_competitor regressions and switches.
        comp_reg = copy.deepcopy(base)
        comp_reg["group_li"][2]["qps"] = 20000.0
        comp_reg["group_li"][2]["p99_us"] = 5000.0
        crp = write_json(self.tmp, "wc-comp-reg.json", comp_reg)
        self.assertEqual(run_gate("--baseline", bp, "--current", crp)[0].returncode, 1)
        self.assertEqual(
            run_gate("--baseline", bp, "--current", crp, "--ignore-competitor-regression")[0].returncode,
            0,
        )

        comp_switch = copy.deepcopy(base)
        comp_switch["group_li"][2]["competitor_name"] = "redis"
        comp_switch["group_li"][2]["qps"] = 20000.0
        csp = write_json(self.tmp, "wc-comp-switch.json", comp_switch)
        self.assertEqual(run_gate("--baseline", bp, "--current", csp)[0].returncode, 2)
        self.assertEqual(
            run_gate("--baseline", bp, "--current", csp, "--ignore-competitor-regression")[0].returncode,
            0,
        )

        # AnyDB regression and internal_tcp_connect_cnt > 0 still fail with --ignore-competitor-regression.
        self.assertEqual(
            run_gate("--baseline", bp, "--current", qp, "--ignore-competitor-regression")[0].returncode,
            1,
        )

        # Multi-size S3 payload rows (e.g. 4096 and 65536) must be gated independently without overwriting.
        multi_base = copy.deepcopy(base)
        multi_base["params"]["workload_mix"] = "s3_small_mid_rw"
        multi_base["params"]["s3_payload_bytes"] = [4096, 65536]
        s3_4k = copy.deepcopy(base["group_li"][0])
        s3_4k["workload"] = "s3_small_mid_rw"
        s3_4k["payload_bytes"] = 4096
        s3_64k = copy.deepcopy(s3_4k)
        s3_64k["payload_bytes"] = 65536
        s3_64k["qps"] = 40000.0
        multi_base["group_li"] = [s3_4k, s3_64k]
        mbp = write_json(self.tmp, "wc-multi-base.json", multi_base)
        self.assertEqual(run_gate("--baseline", mbp, "--current", mbp)[0].returncode, 0)

        multi_reg_4k = copy.deepcopy(multi_base)
        multi_reg_4k["group_li"][0]["qps"] = 50000.0
        mrp = write_json(self.tmp, "wc-multi-reg4k.json", multi_reg_4k)
        proc_m, out_m = run_gate("--baseline", mbp, "--current", mrp, "--json", expect_json=True)
        self.assertEqual(proc_m.returncode, 1, proc_m.stdout + proc_m.stderr)
        assert out_m is not None
        self.assertIn("4096b", out_m["suites"][0]["regressions"][0]["item"])
        bad_tcp = copy.deepcopy(base)
        bad_tcp["group_li"][0]["internal_tcp_connect_cnt"] = 1
        btp = write_json(self.tmp, "wc-bad-tcp-ignore-comp.json", bad_tcp)
        self.assertEqual(
            run_gate("--baseline", bp, "--current", btp, "--ignore-competitor-regression")[0].returncode,
            1,
        )

    def test_ycsb_ignore_competitor_regression(self) -> None:
        base = load_baseline("ycsb-8core.json")
        base["summary"] = {"score_vs_tidb": 2.0}
        score_drop = copy.deepcopy(base)
        score_drop["summary"] = {"score_vs_tidb": 1.7}

        bp = write_json(self.tmp, "ycsb-icr-b.json", base)
        sdp = write_json(self.tmp, "ycsb-icr-score-drop.json", score_drop)

        self.assertEqual(run_gate("--baseline", bp, "--current", sdp)[0].returncode, 1)
        proc_ok, out_ok = run_gate(
            "--baseline",
            bp,
            "--current",
            sdp,
            "--ignore-competitor-regression",
            "--json",
            expect_json=True,
        )
        self.assertEqual(proc_ok.returncode, 0, proc_ok.stdout + proc_ok.stderr)
        assert out_ok is not None
        self.assertIsNone(out_ok["suites"][0]["score"])

        anydb_drop = copy.deepcopy(base)
        anydb_drop["row_li"][0]["anydb"]["ops"] *= 0.85
        adp = write_json(self.tmp, "ycsb-icr-anydb-drop.json", anydb_drop)
        self.assertEqual(
            run_gate("--baseline", bp, "--current", adp, "--ignore-competitor-regression")[0].returncode,
            1,
        )

    def test_point_in_mt_schema_gate(self) -> None:
        base = {
            "benchmark": "point_in_mt",
            "endpoint": "127.0.0.1:5432",
            "db": "anydb",
            "rows": 10000,
            "ops": 2000,
            "warmup": 200,
            "persistence_tier": "strong_always",
            "checks": [
                {"name": "zero_errors", "passed": True, "detail": "err_cnt=0"},
                {"name": "zero_row_mismatches", "passed": True, "detail": "row_mismatch_cnt=0"},
                {"name": "pg_persistence_verified", "passed": True, "detail": "verified"},
            ],
            "results": [
                {
                    "mode": "pk",
                    "concurrency": 8,
                    "pipeline": 16,
                    "in_size": 1,
                    "ops": 2000,
                    "batches": 125,
                    "total_rows": 2000,
                    "rows_per_op": 16.0,
                    "elapsed_s": 0.1,
                    "qps": 20000.0,
                    "mean_us": 400.0,
                    "p50_us": 380.0,
                    "p95_us": 520.0,
                    "p99_us": 650.0,
                    "p999_us": 900.0,
                    "max_us": 1400.0,
                    "err_cnt": 0,
                    "bad_packet_cnt": 0,
                    "server_err_cnt": 0,
                    "row_mismatch_cnt": 0,
                    "io_err_cnt": 0,
                }
            ],
        }
        bp = write_json(self.tmp, "point_in_mt-b.json", base)
        proc_ok, out_ok = run_gate("--baseline", bp, "--current", bp, "--json", expect_json=True)
        self.assertEqual(proc_ok.returncode, 0, proc_ok.stdout + proc_ok.stderr)
        assert out_ok is not None
        self.assertTrue(out_ok["passed"])
        self.assertEqual(out_ok["suites"][0]["schema"], "point_in_mt")

        for field in ("err_cnt", "row_mismatch_cnt"):
            with self.subTest(hard_limit=field):
                bad = copy.deepcopy(base)
                bad["results"][0][field] = 1
                ep = write_json(self.tmp, f"pimt-{field}.json", bad)
                self.assertEqual(run_gate("--baseline", bp, "--current", ep)[0].returncode, 1)

                miss = copy.deepcopy(base)
                del miss["results"][0][field]
                mp = write_json(self.tmp, f"pimt-miss-{field}.json", miss)
                self.assertEqual(run_gate("--baseline", bp, "--current", mp)[0].returncode, 1)

        drop_qps = copy.deepcopy(base)
        drop_qps["results"][0]["qps"] = 16000.0
        qp = write_json(self.tmp, "pimt-qps.json", drop_qps)
        self.assertEqual(run_gate("--baseline", bp, "--current", qp)[0].returncode, 1)

        rise_lat = copy.deepcopy(base)
        rise_lat["results"][0]["p99_us"] = 900.0
        lp = write_json(self.tmp, "pimt-p99.json", rise_lat)
        self.assertEqual(run_gate("--baseline", bp, "--current", lp)[0].returncode, 1)

        bad_tier = copy.deepcopy(base)
        bad_tier["persistence_tier"] = "ref_everysec"
        tp = write_json(self.tmp, "pimt-tier.json", bad_tier)
        self.assertEqual(run_gate("--baseline", bp, "--current", tp)[0].returncode, 2)

    def test_s3_full_schema_and_regressions_gate(self) -> None:
        base = make_s3_report()
        # Cover all 3 placement tiers: inline (4 KiB), pack (64 KiB), strip (5.2 MiB).
        g_inline = copy.deepcopy(base["group_li"][0])
        g_inline["size_byte"] = 4096
        g_inline["median_throughput_byte_s"] = 25000000.0
        g_inline["phase_warm"]["throughput_byte_s"] = 25000000.0
        g_inline["phase_warm"]["p99_us"] = 300.0
        g_strip = copy.deepcopy(base["group_li"][0])
        g_strip["size_byte"] = 5200000
        g_strip["median_throughput_byte_s"] = 400000000.0
        g_strip["phase_warm"]["throughput_byte_s"] = 400000000.0
        g_strip["phase_warm"]["p99_us"] = 12000.0
        base["expected_group_cnt"] = 3
        base["group_li"] = [g_inline, base["group_li"][0], g_strip]
        base["tier_amp_li"] = [
            {
                "tier": "inline",
                "pattern": "uniform",
                "size_byte": 4096,
                "dist": "uniform",
                "mix": "read_only",
                "concurrency": 4,
                "warm_mib_s": 23.84,
                "warm_p99_us": 300.0,
                "server_amp": {
                    "gateway_write_amp": 1.15,
                    "obj_pool_write_amp": 1.0,
                },
            }
        ]
        base["server_write_amp"] = {
            "gateway_write_amp": 1.35,
            "obj_pool_write_amp": 1.50,
        }
        bp = write_json(self.tmp, "s3-full-b.json", base)
        proc_ok, out_ok = run_gate("--baseline", bp, "--current", bp, "--json", expect_json=True)
        self.assertEqual(proc_ok.returncode, 0, proc_ok.stdout + proc_ok.stderr)
        assert out_ok is not None
        self.assertTrue(out_ok["passed"])
        self.assertEqual(out_ok["suites"][0]["schema"], "s3")

        # Cancel skipped (executed=False, passed=True) is valid.
        cancel_skip = copy.deepcopy(base)
        cancel_skip["cancel"]["executed"] = False
        cancel_skip["cancel"]["passed"] = True
        csp = write_json(self.tmp, "s3-cancel-skip.json", cancel_skip)
        self.assertEqual(run_gate("--baseline", bp, "--current", csp)[0].returncode, 0)

        # Fail-closed rejections: ryow_passed=false/missing, cancel failed/missing, cleanup unclean/missing.
        for label, mutate in [
            ("ryow_false", lambda d: d.__setitem__("ryow_passed", False)),
            ("ryow_missing", lambda d: d.pop("ryow_passed")),
            ("cancel_failed", lambda d: d["cancel"].__setitem__("passed", False)),
            ("cancel_prefix_bad", lambda d: d["cancel"].__setitem__("range_prefix_ok", False)),
            ("cancel_missing", lambda d: d.pop("cancel")),
            ("cleanup_unclean", lambda d: d["cleanup"].__setitem__("clean", False)),
            ("cleanup_remaining", lambda d: d["cleanup"].__setitem__("remaining_obj_cnt", 2)),
            ("cleanup_err", lambda d: d["cleanup"].__setitem__("cleanup_err", "timeout")),
            ("cleanup_missing", lambda d: d.pop("cleanup")),
            ("warm_err_cnt", lambda d: d["group_li"][0]["phase_warm"].__setitem__("err_cnt", 1)),
            ("warm_sock_err", lambda d: d["group_li"][0]["phase_warm"].__setitem__("socket_error_cnt", 1)),
            ("warm_invalid", lambda d: d["group_li"][0]["phase_warm"].__setitem__("valid", False)),
            ("ablation_unbounded", lambda d: d["memory_ablation"].__setitem__("streamed_peak_byte", 999999)),
        ]:
            with self.subTest(reject_case=label):
                bad = copy.deepcopy(base)
                mutate(bad)
                cp = write_json(self.tmp, f"s3-{label}.json", bad)
                proc, _ = run_gate("--baseline", bp, "--current", cp)
                self.assertEqual(proc.returncode, 1, f"{label}: {proc.stdout} {proc.stderr}")

        # Tiered throughput drop > 10% and tail latency rise > 20% exit 1.
        for idx, tier_name in enumerate(("inline", "pack", "strip")):
            drop_tput = copy.deepcopy(base)
            drop_tput["group_li"][idx]["median_throughput_byte_s"] *= 0.85
            drop_tput["group_li"][idx]["phase_warm"]["throughput_byte_s"] *= 0.85
            tp = write_json(self.tmp, f"s3-drop-{tier_name}.json", drop_tput)
            self.assertEqual(run_gate("--baseline", bp, "--current", tp)[0].returncode, 1)

            rise_p99 = copy.deepcopy(base)
            rise_p99["group_li"][idx]["phase_warm"]["p99_us"] *= 1.25
            lp = write_json(self.tmp, f"s3-p99-{tier_name}.json", rise_p99)
            self.assertEqual(run_gate("--baseline", bp, "--current", lp)[0].returncode, 1)

        # Custom per-tier threshold override in thresholds.json works independently per tier.
        with open(THRESHOLDS_JSON, "r", encoding="utf-8") as fh:
            custom_thresh = json.load(fh)
        custom_thresh["suites"]["s3"]["tiers"]["inline"]["max_latency_rise_pct"] = 10.0
        ctp = write_json(self.tmp, "custom-s3-thresholds.json", custom_thresh)

        inline_15 = copy.deepcopy(base)
        inline_15["group_li"][0]["phase_warm"]["p99_us"] *= 1.15
        i15p = write_json(self.tmp, "s3-inline-15.json", inline_15)
        self.assertEqual(
            run_gate("--baseline", bp, "--current", i15p, "--thresholds", ctp)[0].returncode, 1
        )
        strip_15 = copy.deepcopy(base)
        strip_15["group_li"][2]["phase_warm"]["p99_us"] *= 1.15
        s15p = write_json(self.tmp, "s3-strip-15.json", strip_15)
        self.assertEqual(
            run_gate("--baseline", bp, "--current", s15p, "--thresholds", ctp)[0].returncode, 0
        )

        # Scale & durability alignment mismatch exits 2.
        for field, val in (
            ("obj_cnt", 128),
            ("stream_window_bytes", 2097152),
            ("durability_tier", "everysec"),
        ):
            base_d = copy.deepcopy(base)
            base_d.setdefault("durability_tier", "always")
            cur_d = copy.deepcopy(base_d)
            cur_d[field] = val
            bdp = write_json(self.tmp, f"s3-sb-{field}.json", base_d)
            cdp = write_json(self.tmp, f"s3-sc-{field}.json", cur_d)
            self.assertEqual(run_gate("--baseline", bdp, "--current", cdp)[0].returncode, 2)

    def test_valkey_tcp_ev1_05_matrix_and_durability_gate(self) -> None:
        cmds = ("GET", "SET", "INCR", "HSET", "LPUSH", "ZADD", "EVALSHA")
        pipelines = (1, 16, 64)
        groups = []
        for c_idx, cmd in enumerate(cmds):
            for p_idx, pipe in enumerate(pipelines):
                base_qps = 80000.0 * (1 + p_idx * 2.5) - c_idx * 2000.0
                groups.append(
                    {
                        "target": "anydb",
                        "durability_tier": "always",
                        "topology_tier": "single_node_wal",
                        "command": cmd,
                        "pipeline": pipe,
                        "sessions": 32,
                        "qps": base_qps,
                        "p50_us": 80.0 + p_idx * 40.0,
                        "p95_us": 140.0 + p_idx * 70.0,
                        "p99_us": 200.0 + p_idx * 100.0,
                        "p999_us": 320.0 + p_idx * 150.0,
                        "peak_rss_byte": 67108864 + c_idx * 1048576,
                        "err_cnt": 0,
                        "conn_reset_cnt": 0,
                        "mismatch_cnt": 0,
                        "appendonly": "engine_wal_default",
                        "appendfsync": "engine_wal_always",
                    }
                )
        groups.append(
            {
                "target": "valkey_9_2_2",
                "durability_tier": "always",
                "topology_tier": "single_node_wal",
                "command": "GET",
                "pipeline": 1,
                "sessions": 32,
                "qps": 95000.0,
                "p50_us": 70.0,
                "p95_us": 130.0,
                "p99_us": 190.0,
                "p999_us": 290.0,
                "peak_rss_byte": 52428800,
                "err_cnt": 0,
                "conn_reset_cnt": 0,
                "mismatch_cnt": 0,
                "appendonly": "yes",
                "appendfsync": "always",
            }
        )
        base = {
            "benchmark": "valkey_tcp",
            "title": "anydb valkey tcp benchmark",
            "driver": "memtier_benchmark",
            "git_sha": "deadbeef",
            "mismatch_cnt": 0,
            "params": {
                "ops": 10000,
                "warmup": 500,
                "pipeline": [1, 16, 64],
                "sessions": [32],
                "commands": list(cmds),
                "keys": 10000,
                "repeats": 3,
                "durability_tier": "always",
                "topology_tier": "single_node_wal",
                "metering_enabled": False,
            },
            "checks": [
                {"name": "valkey_tcp_matrix_complete", "passed": True, "detail": "ok"},
                {"name": "zero_errors", "passed": True, "detail": "err_cnt=0"},
                {"name": "zero_payload_mismatches", "passed": True, "detail": "mismatch_cnt=0"},
                {"name": "valkey_persistence_verified", "passed": True, "detail": "always"},
            ],
            "group_li": groups,
        }
        bp = write_json(self.tmp, "vk-matrix-b.json", base)
        proc_ok, out_ok = run_gate("--baseline", bp, "--current", bp, "--json", expect_json=True)
        self.assertEqual(proc_ok.returncode, 0, proc_ok.stdout + proc_ok.stderr)
        assert out_ok is not None
        self.assertTrue(out_ok["passed"])
        self.assertEqual(out_ok["suites"][0]["schema"], "valkey_tcp")

        # Support memtier_benchmark ALL STATS / valkey-benchmark field layouts as well.
        memtier_style = {
            "benchmark": "valkey_tcp",
            "driver": "valkey-benchmark",
            "durability_tier": "quorum",
            "mismatch_cnt": 0,
            "params": {
                "ops": 10000,
                "warmup": 500,
                "pipeline": [1, 64],
                "sessions": [16],
                "keys": 10000,
                "repeats": 3,
                "durability_tier": "quorum",
                "metering_enabled": False,
            },
            "group_li": [
                {
                    "target": "anydb",
                    "command": "SET",
                    "pipeline": 1,
                    "clients": 16,
                    "ALL STATS": {
                        "Totals": {
                            "Ops/sec": 75000.0,
                            "Percentile Latencies": {
                                "p50.00": 0.12,
                                "p95.00": 0.25,
                                "p99.00": 0.40,
                                "p99.90": 0.80,
                            },
                        }
                    },
                    "rss_byte": 67108864,
                    "mismatch_cnt": 0,
                },
                {
                    "target": "anydb",
                    "command": "GET",
                    "pipeline": 64,
                    "clients": 16,
                    "rps": 600000.0,
                    "p50_ms": 0.90,
                    "p95_ms": 1.60,
                    "p99_ms": 2.20,
                    "p999_ms": 3.50,
                    "rss_byte": 67108864,
                    "mismatch_cnt": 0,
                },
            ],
        }
        mp_alt = write_json(self.tmp, "vk-alt-b.json", memtier_style)
        self.assertEqual(run_gate("--baseline", mp_alt, "--current", mp_alt)[0].returncode, 0)

        # Missing or weak/disabled durability_tier must be rejected (exit 1).
        missing_tier = copy.deepcopy(base)
        del missing_tier["params"]["durability_tier"]
        for grp in missing_tier["group_li"]:
            del grp["durability_tier"]
        mtp = write_json(self.tmp, "vk-missing-tier.json", missing_tier)
        self.assertEqual(run_gate("--baseline", mtp, "--current", mtp)[0].returncode, 1)

        for weak in ("none", "off", "memory"):
            weak_rep = copy.deepcopy(base)
            weak_rep["params"]["durability_tier"] = weak
            for grp in weak_rep["group_li"]:
                grp["durability_tier"] = weak
            wp = write_json(self.tmp, f"vk-weak-{weak}.json", weak_rep)
            self.assertEqual(run_gate("--baseline", wp, "--current", wp)[0].returncode, 1)

        # Mixed strong vs weak persistence inside the same report must be rejected (exit 1).
        for label, mutate in [
            ("comp_everysec", lambda d: d["group_li"][-1].__setitem__("durability_tier", "everysec")),
            ("comp_aof_no", lambda d: d["group_li"][-1].__setitem__("appendonly", "no")),
            ("comp_fsync_everysec", lambda d: d["group_li"][-1].__setitem__("appendfsync", "everysec")),
            ("err_cnt_gt0", lambda d: d["group_li"][0].__setitem__("err_cnt", 1)),
            ("conn_reset_gt0", lambda d: d["group_li"][0].__setitem__("conn_reset_cnt", 1)),
        ]:
            with self.subTest(mix_case=label):
                bad = copy.deepcopy(base)
                mutate(bad)
                cp = write_json(self.tmp, f"vk-mix-{label}.json", bad)
                self.assertEqual(run_gate("--baseline", bp, "--current", cp)[0].returncode, 1)
                self.assertEqual(
                    run_gate("--baseline", bp, "--current", cp, "--ignore-competitor-regression")[0].returncode,
                    1,
                )

        # Cross-report durability_tier / pipeline / driver mismatches exit 2.
        for field, bad_val in (
            ("durability_tier", "everysec"),
            ("durability_tier", "quorum"),
            ("pipeline", [1, 16]),
            ("driver", "valkey-benchmark"),
        ):
            bad_s = copy.deepcopy(base)
            bad_s["params"][field] = bad_val
            if field == "durability_tier":
                for grp in bad_s["group_li"]:
                    grp["durability_tier"] = bad_val
                    grp["appendfsync"] = "everysec" if bad_val == "everysec" else "always"
            sp = write_json(self.tmp, f"vk-scale-{field}-{bad_val}.json", bad_s)
            self.assertEqual(run_gate("--baseline", bp, "--current", sp)[0].returncode, 2)

        # QPS drop > 10%, p99_us rise > 20%, peak_rss_byte rise > 20% exit 1.
        drop_qps = copy.deepcopy(base)
        drop_qps["group_li"][5]["qps"] *= 0.85
        qp = write_json(self.tmp, "vk-drop-qps.json", drop_qps)
        self.assertEqual(run_gate("--baseline", bp, "--current", qp)[0].returncode, 1)

        rise_p99 = copy.deepcopy(base)
        rise_p99["group_li"][10]["p99_us"] *= 1.25
        lp = write_json(self.tmp, "vk-rise-p99.json", rise_p99)
        self.assertEqual(run_gate("--baseline", bp, "--current", lp)[0].returncode, 1)

        rise_rss = copy.deepcopy(base)
        rise_rss["group_li"][0]["peak_rss_byte"] = int(
            rise_rss["group_li"][0]["peak_rss_byte"] * 1.25
        )
        rp = write_json(self.tmp, "vk-rise-rss.json", rise_rss)
        self.assertEqual(run_gate("--baseline", bp, "--current", rp)[0].returncode, 1)

    def test_valkey_tcp_vk2_02_commands_and_durability_parity(self) -> None:
        cmds = ("GET", "SET", "INCR", "DEL", "EXISTS", "TTL", "HSET", "HGET", "LPUSH", "ZADD", "EVALSHA")
        pipelines = (1, 16, 64)

        def build_report(
            report_tier: str,
            anydb_tier: str,
            comp_tier: str,
            topo_tier: str,
            pers_tier: str,
            comp_fsync: str,
            cmd_list: tuple[str, ...] = cmds,
        ) -> dict:
            groups = []
            for c_idx, cmd in enumerate(cmd_list):
                for p_idx, pipe in enumerate(pipelines):
                    qps = 95000.0 * (1 + p_idx * 2.2) - c_idx * 1500.0
                    groups.append(
                        {
                            "target": "anydb",
                            "durability_tier": anydb_tier,
                            "persistence_tier": pers_tier,
                            "topology_tier": topo_tier,
                            "command": cmd,
                            "pipeline": pipe,
                            "sessions": 32,
                            "qps": qps,
                            "p50_us": 70.0 + p_idx * 30.0,
                            "p95_us": 130.0 + p_idx * 60.0,
                            "p99_us": 190.0 + p_idx * 90.0,
                            "p999_us": 300.0 + p_idx * 130.0,
                            "peak_rss_byte": 67108864,
                            "err_cnt": 0,
                            "conn_reset_cnt": 0,
                            "mismatch_cnt": 0,
                            "appendonly": "engine_wal_default",
                            "appendfsync": "engine_wal_always",
                        }
                    )
                    groups.append(
                        {
                            "target": "valkey_9_2_2",
                            "durability_tier": comp_tier,
                            "persistence_tier": pers_tier,
                            "topology_tier": topo_tier,
                            "command": cmd,
                            "pipeline": pipe,
                            "sessions": 32,
                            "qps": qps * 0.95,
                            "p50_us": 75.0 + p_idx * 32.0,
                            "p95_us": 140.0 + p_idx * 65.0,
                            "p99_us": 205.0 + p_idx * 95.0,
                            "p999_us": 320.0 + p_idx * 140.0,
                            "peak_rss_byte": 52428800,
                            "err_cnt": 0,
                            "conn_reset_cnt": 0,
                            "mismatch_cnt": 0,
                            "appendonly": "yes",
                            "appendfsync": comp_fsync,
                        }
                    )
            return {
                "benchmark": "valkey_tcp",
                "title": "anydb valkey tcp benchmark",
                "driver": "memtier_benchmark",
                "git_sha": "deadbeef",
                "mismatch_cnt": 0,
                "params": {
                    "ops": 10000,
                    "warmup": 500,
                    "pipeline": list(pipelines),
                    "sessions": [32],
                    "commands": list(cmd_list),
                    "keys": 10000,
                    "repeats": 3,
                    "durability_tier": report_tier,
                    "persistence_tier": pers_tier,
                    "topology_tier": topo_tier,
                    "metering_enabled": False,
                },
                "checks": [
                    {"name": "valkey_tcp_matrix_complete", "passed": True, "detail": "ok"},
                    {"name": "durability_tier_tagged", "passed": True, "detail": "ok"},
                    {"name": "zero_errors", "passed": True, "detail": "err_cnt=0"},
                    {"name": "zero_payload_mismatches", "passed": True, "detail": "mismatch_cnt=0"},
                    {"name": "valkey_persistence_verified", "passed": True, "detail": "ok"},
                ],
                "group_li": groups,
            }

        # Valid 11-command paired reports across strong_wal_local, quorum_3node, and everysec reference.
        local_rep = build_report(
            "strong_wal_local",
            "strong_wal_local",
            "competitor_aof_always",
            "single_node_wal",
            "strong_always",
            "always",
        )
        quorum_rep = build_report(
            "quorum_3node",
            "quorum_3node",
            "competitor_aof_always",
            "three_node_quorum",
            "strong_always",
            "always",
        )
        everysec_rep = build_report(
            "competitor_aof_everysec",
            "strong_wal_local",
            "competitor_aof_everysec",
            "single_node_wal",
            "ref_everysec",
            "everysec",
        )
        lp = write_json(self.tmp, "vk2-local.json", local_rep)
        qp = write_json(self.tmp, "vk2-quorum.json", quorum_rep)
        ep = write_json(self.tmp, "vk2-everysec.json", everysec_rep)

        for label, path in (("strong_wal_local", lp), ("quorum_3node", qp), ("everysec", ep)):
            with self.subTest(valid_tier=label):
                proc, out = run_gate("--baseline", path, "--current", path, "--json", expect_json=True)
                self.assertEqual(proc.returncode, 0, proc.stdout + proc.stderr)
                assert out is not None
                self.assertTrue(out["passed"])

        # Regressions on DEL, EXISTS, TTL, and HGET are detected individually.
        for cmd_name in ("DEL", "EXISTS", "TTL", "HGET"):
            with self.subTest(cmd_reg=cmd_name):
                drop_qps = copy.deepcopy(local_rep)
                for grp in drop_qps["group_li"]:
                    if grp["target"] == "anydb" and grp["command"] == cmd_name and grp["pipeline"] == 16:
                        grp["qps"] *= 0.85
                        break
                dq_p = write_json(self.tmp, f"vk2-qps-{cmd_name}.json", drop_qps)
                proc_q, out_q = run_gate("--baseline", lp, "--current", dq_p, "--json", expect_json=True)
                self.assertEqual(proc_q.returncode, 1, proc_q.stdout + proc_q.stderr)
                assert out_q is not None
                self.assertEqual(out_q["suites"][0]["regressions"][0]["item"], f"anydb-{cmd_name}-p16-c32")
                self.assertEqual(out_q["suites"][0]["regressions"][0]["metric"], "qps")

                rise_p99 = copy.deepcopy(local_rep)
                for grp in rise_p99["group_li"]:
                    if grp["target"] == "anydb" and grp["command"] == cmd_name and grp["pipeline"] == 64:
                        grp["p99_us"] *= 1.25
                        break
                rp_p = write_json(self.tmp, f"vk2-p99-{cmd_name}.json", rise_p99)
                proc_p, out_p = run_gate("--baseline", lp, "--current", rp_p, "--json", expect_json=True)
                self.assertEqual(proc_p.returncode, 1, proc_p.stdout + proc_p.stderr)
                assert out_p is not None
                self.assertEqual(out_p["suites"][0]["regressions"][0]["item"], f"anydb-{cmd_name}-p64-c32")
                self.assertEqual(out_p["suites"][0]["regressions"][0]["metric"], "p99_us")

        # Per-command threshold override under suites.valkey_tcp.tiers works for VK2_02 commands.
        with open(THRESHOLDS_JSON, "r", encoding="utf-8") as fh:
            custom_thresh = json.load(fh)
        custom_thresh["suites"]["valkey_tcp"]["tiers"]["TTL"]["max_latency_rise_pct"] = 10.0
        ctp = write_json(self.tmp, "vk2-custom-thresh.json", custom_thresh)
        ttl_15 = copy.deepcopy(local_rep)
        for grp in ttl_15["group_li"]:
            if grp["target"] == "anydb" and grp["command"] == "TTL" and grp["pipeline"] == 1:
                grp["p99_us"] *= 1.15
        hget_15 = copy.deepcopy(local_rep)
        for grp in hget_15["group_li"]:
            if grp["target"] == "anydb" and grp["command"] == "HGET" and grp["pipeline"] == 1:
                grp["p99_us"] *= 1.15
        t15_p = write_json(self.tmp, "vk2-ttl-15.json", ttl_15)
        h15_p = write_json(self.tmp, "vk2-hget-15.json", hget_15)
        self.assertEqual(run_gate("--baseline", lp, "--current", t15_p, "--thresholds", ctp)[0].returncode, 1)
        self.assertEqual(run_gate("--baseline", lp, "--current", h15_p, "--thresholds", ctp)[0].returncode, 0)

        # Durability-tier parity violations must fail with exit 1.
        parity_cases = [
            ("anydb_uses_competitor_tag", local_rep, lambda d: d["group_li"][0].__setitem__("durability_tier", "competitor_aof_always")),
            ("comp_uses_wal_tag", local_rep, lambda d: d["group_li"][1].__setitem__("durability_tier", "strong_wal_local")),
            ("comp_uses_quorum_tag", quorum_rep, lambda d: d["group_li"][1].__setitem__("durability_tier", "quorum_3node")),
            ("strong_local_vs_comp_everysec", local_rep, lambda d: d["group_li"][1].__setitem__("durability_tier", "competitor_aof_everysec")),
            ("quorum_vs_comp_everysec", quorum_rep, lambda d: d["group_li"][1].__setitem__("durability_tier", "competitor_aof_everysec")),
            ("quorum_wrong_topology", quorum_rep, lambda d: d["params"].__setitem__("topology_tier", "single_node_wal")),
            ("local_wrong_topology", local_rep, lambda d: d["params"].__setitem__("topology_tier", "three_node_quorum")),
            ("comp_always_fsync_everysec", local_rep, lambda d: d["group_li"][1].__setitem__("appendfsync", "everysec")),
            ("comp_everysec_fsync_always", everysec_rep, lambda d: d["group_li"][1].__setitem__("appendfsync", "always")),
            ("anydb_wal_fsync_everysec_in_everysec_rep", everysec_rep, lambda d: d["group_li"][0].__setitem__("appendfsync", "everysec")),
            ("anydb_quorum_fsync_everysec_in_everysec_rep", everysec_rep, lambda d: (d["group_li"][0].__setitem__("durability_tier", "quorum_3node"), d["group_li"][0].__setitem__("topology_tier", "three_node_quorum"), d["params"].__setitem__("topology_tier", "three_node_quorum"), [g.__setitem__("topology_tier", "three_node_quorum") for g in d["group_li"]], d["group_li"][0].__setitem__("appendfsync", "everysec"))),
        ]
        for label, src, mutate in parity_cases:
            with self.subTest(parity_fail=label):
                bad = copy.deepcopy(src)
                mutate(bad)
                cp_file = write_json(self.tmp, f"vk2-parity-{label}.json", bad)
                self.assertEqual(run_gate("--baseline", cp_file, "--current", cp_file)[0].returncode, 1)

        # Disallowed command, duplicate group, and incomplete matrix must fail with exit 1.
        bad_cmd = copy.deepcopy(local_rep)
        bad_cmd["params"]["commands"].append("FLUSHALL")
        bcmd_p = write_json(self.tmp, "vk2-bad-cmd.json", bad_cmd)
        self.assertEqual(run_gate("--baseline", bcmd_p, "--current", bcmd_p)[0].returncode, 1)

        dup_grp = copy.deepcopy(local_rep)
        dup_grp["group_li"].append(copy.deepcopy(dup_grp["group_li"][0]))
        dup_p = write_json(self.tmp, "vk2-dup.json", dup_grp)
        self.assertEqual(run_gate("--baseline", lp, "--current", dup_p)[0].returncode, 1)

        incomplete = copy.deepcopy(local_rep)
        incomplete["group_li"] = [
            g for g in incomplete["group_li"] if not (g["target"] == "anydb" and g["command"] == "TTL" and g["pipeline"] == 64)
        ]
        inc_p = write_json(self.tmp, "vk2-incomplete.json", incomplete)
        self.assertEqual(run_gate("--baseline", inc_p, "--current", inc_p)[0].returncode, 1)
        self.assertEqual(run_gate("--baseline", lp, "--current", inc_p, "--allow-missing")[0].returncode, 1)

        # Cross-tier and command-subset comparisons must exit 2 (scale mismatch).
        self.assertEqual(run_gate("--baseline", lp, "--current", qp)[0].returncode, 2)
        self.assertEqual(run_gate("--baseline", lp, "--current", ep)[0].returncode, 2)
        subset_rep = build_report(
            "strong_wal_local",
            "strong_wal_local",
            "competitor_aof_always",
            "single_node_wal",
            "strong_always",
            "always",
            cmd_list=("GET", "SET", "INCR", "HSET", "LPUSH", "ZADD", "EVALSHA"),
        )
        sub_p = write_json(self.tmp, "vk2-subset.json", subset_rep)
        self.assertEqual(run_gate("--baseline", lp, "--current", sub_p)[0].returncode, 2)

    def test_competitor_only_valkey92_redis88_and_rustfs11(self) -> None:
        def make_comp_valkey(
            target: str,
            competitor_only_flag: bool | None,
            qps: float = 95000.0,
        ) -> dict:
            params: dict[str, object] = {
                "ops": 10000,
                "warmup": 500,
                "pipeline": [1, 16],
                "sessions": [8],
                "commands": ["GET", "SET"],
                "keys": 10000,
                "repeats": 3,
                "durability_tier": "competitor_aof_always",
                "persistence_tier": "strong_always",
                "topology_tier": "single_node_wal",
                "metering_enabled": False,
            }
            if competitor_only_flag is not None:
                params["competitor_only"] = competitor_only_flag
            groups = []
            for cmd in ("GET", "SET"):
                for pipe in (1, 16):
                    groups.append(
                        {
                            "target": target,
                            "durability_tier": "competitor_aof_always",
                            "persistence_tier": "strong_always",
                            "topology_tier": "single_node_wal",
                            "command": cmd,
                            "pipeline": pipe,
                            "sessions": 8,
                            "qps": qps * (1.0 if pipe == 1 else 4.0),
                            "p50_us": 70.0,
                            "p95_us": 130.0,
                            "p99_us": 190.0,
                            "p999_us": 290.0,
                            "peak_rss_byte": 52428800,
                            "err_cnt": 0,
                            "conn_reset_cnt": 0,
                            "mismatch_cnt": 0,
                            "appendonly": "yes",
                            "appendfsync": "always",
                        }
                    )
            return {
                "benchmark": "valkey_tcp",
                "title": "anydb valkey tcp benchmark",
                "driver": "memtier_benchmark",
                "git_sha": "deadbeef",
                "mismatch_cnt": 0,
                "params": params,
                "checks": [
                    {"name": "valkey_tcp_matrix_complete", "passed": True, "detail": "ok"},
                    {"name": "durability_tier_tagged", "passed": True, "detail": "ok"},
                    {"name": "zero_errors", "passed": True, "detail": "err_cnt=0"},
                    {"name": "zero_payload_mismatches", "passed": True, "detail": "mismatch_cnt=0"},
                    {"name": "valkey_persistence_verified", "passed": True, "detail": "always"},
                ],
                "group_li": groups,
            }

        # 1. valkey92 and redis88 with params.competitor_only=True validate cleanly without --competitor-only.
        for target in ("valkey_9_2_2", "redis_server"):
            rep = make_comp_valkey(target, True)
            rp = write_json(self.tmp, f"comp-{target}.json", rep)
            proc, out = run_gate("--baseline", rp, "--current", rp, "--json", expect_json=True)
            self.assertEqual(proc.returncode, 0, proc.stdout + proc.stderr)
            assert out is not None
            self.assertTrue(out["passed"])
            self.assertEqual(out["suites"][0]["schema"], "valkey_tcp")

            # Regressions between two competitor baselines are caught when validating standalone competitors.
            drop = make_comp_valkey(target, True, qps=70000.0)
            dp = write_json(self.tmp, f"comp-{target}-drop.json", drop)
            self.assertEqual(run_gate("--baseline", rp, "--current", dp)[0].returncode, 1)

        # 2. Without params.competitor_only, --competitor-only enables standalone validation,
        # while omitting --competitor-only preserves strict gate_valkey_anydb_present failure.
        vk_unmarked = make_comp_valkey("valkey_9_2_2", None)
        up = write_json(self.tmp, "comp-valkey-unmarked.json", vk_unmarked)
        self.assertEqual(
            run_gate("--competitor-only", "--baseline", up, "--current", up)[0].returncode, 0
        )
        proc_strict, out_strict = run_gate(
            "--baseline", up, "--current", up, "--json", expect_json=True
        )
        self.assertEqual(proc_strict.returncode, 1, proc_strict.stdout + proc_strict.stderr)
        assert out_strict is not None
        self.assertEqual(
            out_strict["suites"][0]["checks_failed"][0]["name"],
            "gate_valkey_anydb_present",
        )

        # 3. Incomplete competitor matrix still fails even with --competitor-only.
        vk_incomplete = make_comp_valkey("valkey_9_2_2", True)
        vk_incomplete["group_li"].pop()
        ip = write_json(self.tmp, "comp-valkey-incomplete.json", vk_incomplete)
        self.assertEqual(
            run_gate("--competitor-only", "--baseline", ip, "--current", ip)[0].returncode, 1
        )

        # 4. Standalone rustfs11 S3 baseline validates cleanly (with competitor_only or --competitor-only).
        rustfs_rep = make_s3_report()
        rustfs_rep["target"] = "rustfs11"
        rustfs_rep["competitor_only"] = True
        for grp in rustfs_rep["group_li"]:
            grp["target"] = "rustfs11"
        rf_p = write_json(self.tmp, "comp-rustfs11.json", rustfs_rep)
        proc_rf, out_rf = run_gate("--baseline", rf_p, "--current", rf_p, "--json", expect_json=True)
        self.assertEqual(proc_rf.returncode, 0, proc_rf.stdout + proc_rf.stderr)
        assert out_rf is not None
        self.assertTrue(out_rf["passed"])

        rustfs_unmarked = copy.deepcopy(rustfs_rep)
        del rustfs_unmarked["competitor_only"]
        del rustfs_unmarked["target"]
        rfu_p = write_json(self.tmp, "comp-rustfs11-unmarked.json", rustfs_unmarked)
        self.assertEqual(
            run_gate("--competitor-only", "--baseline", rfu_p, "--current", rfu_p)[0].returncode,
            0,
        )
        # Without --competitor-only and without competitor_only:true, rustfs11-only s3 report must fail closed.
        proc_s3_strict, out_s3_strict = run_gate(
            "--baseline", rfu_p, "--current", rfu_p, "--json", expect_json=True
        )
        self.assertEqual(proc_s3_strict.returncode, 1, proc_s3_strict.stdout + proc_s3_strict.stderr)
        assert out_s3_strict is not None
        self.assertEqual(
            out_s3_strict["suites"][0]["checks_failed"][0]["name"],
            "gate_s3_anydb_present",
        )

        # 5. competitor_only=True with only anydb/untagged groups must fail closed for both s3 and valkey_tcp.
        s3_fake_comp = make_s3_report()
        s3_fake_comp["competitor_only"] = True
        s3_fc_p = write_json(self.tmp, "s3-fake-comp.json", s3_fake_comp)
        proc_s3_fc, out_s3_fc = run_gate(
            "--baseline", s3_fc_p, "--current", s3_fc_p, "--json", expect_json=True
        )
        self.assertEqual(proc_s3_fc.returncode, 1, proc_s3_fc.stdout + proc_s3_fc.stderr)
        assert out_s3_fc is not None
        self.assertEqual(
            out_s3_fc["suites"][0]["checks_failed"][0]["name"],
            "gate_s3_competitor_present",
        )

        vk_fake_comp = make_comp_valkey("anydb", True)
        for grp in vk_fake_comp["group_li"]:
            grp["durability_tier"] = "strong_wal_local"
            grp["appendonly"] = "engine_wal_default"
            grp["appendfsync"] = "engine_wal_always"
        vk_fake_comp["params"]["durability_tier"] = "strong_wal_local"
        vk_fc_p = write_json(self.tmp, "vk-fake-comp.json", vk_fake_comp)
        proc_vk_fc, out_vk_fc = run_gate(
            "--baseline", vk_fc_p, "--current", vk_fc_p, "--json", expect_json=True
        )
        self.assertEqual(proc_vk_fc.returncode, 1, proc_vk_fc.stdout + proc_vk_fc.stderr)
        assert out_vk_fc is not None
        self.assertIn(
            out_vk_fc["suites"][0]["checks_failed"][0]["name"],
            ("gate_valkey_competitor_only_conflict", "gate_valkey_competitor_present"),
        )

        # 6. s3 expected_group_cnt mismatch must fail closed.
        s3_bad_cnt = make_s3_report()
        s3_bad_cnt["expected_group_cnt"] = 2
        s3_bc_p = write_json(self.tmp, "s3-bad-cnt.json", s3_bad_cnt)
        proc_s3_bc, out_s3_bc = run_gate(
            "--baseline", s3_bc_p, "--current", s3_bc_p, "--json", expect_json=True
        )
        self.assertEqual(proc_s3_bc.returncode, 1, proc_s3_bc.stdout + proc_s3_bc.stderr)
        assert out_s3_bc is not None
        self.assertEqual(
            out_s3_bc["suites"][0]["checks_failed"][0]["name"],
            "gate_s3_expected_group_cnt",
        )

    def test_gate_no_args_baseline_self_check(self) -> None:
        proc, out = run_gate("--json", expect_json=True)
        self.assertEqual(proc.returncode, 0, proc.stdout + proc.stderr)
        assert out is not None
        self.assertTrue(out["passed"])
        self.assertEqual(out["exit_code"], 0)
        self.assertGreaterEqual(out["summary"]["total_suites"], 4)

    def test_bench_sh_gate_forward(self) -> None:
        p = str(BASELINE_DIR / "ycsb-8core.json")
        proc = subprocess.run(
            ["bash", str(BENCH_SH), "gate", "--baseline", p, "--current", p],
            capture_output=True,
            text=True,
            check=False,
        )
        self.assertEqual(proc.returncode, 0, proc.stdout + proc.stderr)
        self.assertIn("gate: PASS", proc.stdout)


if __name__ == "__main__":
    unittest.main()
