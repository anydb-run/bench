#!/usr/bin/env python3
"""Offline benchmark regression gate (PF2_04).

Compares current benchmark JSON reports against baseline JSON reports using
configurable regression thresholds and hard limits (stdlib only).

Exit codes:
  0  All checks passed and no metric exceeded its threshold.
  1  At least one assertion failed, hard limit exceeded, or regression detected.
  2  Argument error, JSON parse error, unknown schema, scale mismatch, or missing
     baseline entry without --allow-missing.
"""

from __future__ import annotations

import argparse
import json
import math
import statistics
import sys
from pathlib import Path
from typing import Any

DEFAULT_THRESHOLDS_PATH = (
    Path(__file__).resolve().parent.parent / "baseline" / "thresholds.json"
)

EPS = 1e-9

SUPPORTED_SCHEMAS = (
    "ycsb",
    "tpch",
    "clickbench",
    "tpcc",
    "sysbench",
    "bench_report",
    "s3",
    "mail",
    "valkey_meter",
    "valkey_tcp",
    "worker_cross",
    "point_in",
    "point_in_mt",
)

SCALE_KEYS = {
    "ycsb": ("record_cnt", "op_cnt", "warmup_s"),
    "tpch": ("scale_factor", "warm_repeat_cnt", "cold_count", "warm_count"),
    "clickbench": ("row_cnt", "chunk_row_cnt", "warm_cnt"),
    "tpcc": ("warehouse_li", "warmup_s", "run_s"),
    "sysbench": ("table_cnt", "table_size", "warmup_s", "run_s"),
    "bench_report": ("mode", "live"),
    "s3": (
        "mode",
        "obj_cnt",
        "round_cnt",
        "round_secs",
        "stream_window_bytes",
        "expected_group_cnt",
    ),
    "mail": ("mode", "msg_bytes", "round_cnt", "round_secs", "expected_group_cnt"),
    "valkey_meter": ("ops", "warmup", "pipeline", "sessions", "keys", "repeats"),
    "valkey_tcp": (
        "ops",
        "warmup",
        "sessions",
        "keys",
        "repeats",
        "persistence_tier",
        "topology_tier",
        "metering_enabled",
    ),
    "worker_cross": (
        "requests",
        "warmup",
        "concurrency",
        "topology_tier",
        "persistence_tier",
        "workload_mix",
    ),
    "point_in": ("rows", "ops", "warmup", "txn_mode", "index_mode"),
    "point_in_mt": ("rows", "ops", "warmup", "persistence_tier"),
}


class GateInputError(Exception):
    """Raised for exit-code-2 errors."""


def finite_float(value: Any) -> float | None:
    """Returns a finite float, or None for bools, None, NaN, Inf, or non-numbers."""
    if isinstance(value, bool) or value is None:
        return None
    if not isinstance(value, (int, float)):
        return None
    try:
        out = float(value)
    except (OverflowError, TypeError, ValueError):
        return None
    return out if math.isfinite(out) else None


def inv_positive(value: Any) -> float | None:
    v = finite_float(value)
    if v is None or v <= 0.0:
        return None
    out = 1.0 / v
    return out if math.isfinite(out) else None


def geomean(values: list[float | None]) -> float | None:
    logs: list[float] = []
    for raw in values:
        v = finite_float(raw)
        if v is not None and v > 0.0:
            logs.append(math.log(v))
    if not logs:
        return None
    try:
        out = math.exp(sum(logs) / len(logs))
    except OverflowError:
        return None
    return out if math.isfinite(out) else None


def median_finite(values: list[Any]) -> float | None:
    vals = [v for raw in values if (v := finite_float(raw)) is not None]
    if not vals:
        return None
    med = float(statistics.median(vals))
    return med if math.isfinite(med) else None


def split_paths(raw_list: list[str]) -> list[str]:
    out: list[str] = []
    for entry in raw_list:
        for part in entry.split(","):
            stripped = part.strip()
            if stripped:
                out.append(stripped)
    return out


def load_json(path: str) -> Any:
    try:
        with open(path, "r", encoding="utf-8") as fh:
            return json.load(fh)
    except OSError as exc:
        raise GateInputError(f"cannot read '{path}': {exc}") from exc
    except json.JSONDecodeError as exc:
        raise GateInputError(f"invalid JSON in '{path}': {exc}") from exc


def load_thresholds(path: str) -> dict[str, Any]:
    data = load_json(path)
    if not isinstance(data, dict):
        raise GateInputError(f"thresholds file '{path}' must be a JSON object")
    defaults = data.get("defaults")
    if defaults is None or not isinstance(defaults, dict):
        raise GateInputError(f"thresholds file '{path}' missing object 'defaults'")
    return data


def suite_policy(thresholds: dict[str, Any], schema: str) -> dict[str, Any]:
    defaults = thresholds.get("defaults") or {}
    suite_cfg = (thresholds.get("suites") or {}).get(schema) or {}
    base_noise = dict(defaults.get("noise_floor") or {})
    suite_noise = suite_cfg.get("noise_floor") or {}
    if isinstance(suite_noise, dict):
        base_noise.update(suite_noise)
    return {
        "max_throughput_drop_pct": finite_float(
            suite_cfg.get("max_throughput_drop_pct", defaults.get("max_throughput_drop_pct", 10.0))
        ),
        "max_latency_rise_pct": finite_float(
            suite_cfg.get("max_latency_rise_pct", defaults.get("max_latency_rise_pct", 20.0))
        ),
        "max_score_drop_pct": finite_float(
            suite_cfg.get("max_score_drop_pct", defaults.get("max_score_drop_pct", 10.0))
        ),
        "require_checks_pass": bool(
            suite_cfg.get("require_checks_pass", defaults.get("require_checks_pass", True))
        ),
        "noise_floor": base_noise,
    }


def detect_schema(data: Any, path: str) -> str:
    if not isinstance(data, dict):
        raise GateInputError(f"report '{path}' must be a JSON object")
    title = str(data.get("title", "")).lower()
    rows = data.get("row_li")
    first_row = rows[0] if isinstance(rows, list) and rows and isinstance(rows[0], dict) else None

    if data.get("benchmark") == "point_in" and isinstance(data.get("results"), list):
        return "point_in"

    if data.get("benchmark") == "point_in_mt" and isinstance(data.get("results"), list):
        return "point_in_mt"

    if data.get("benchmark") == "valkey_tcp" and isinstance(data.get("group_li"), list):
        return "valkey_tcp"

    if data.get("benchmark") == "worker_cross" and isinstance(data.get("group_li"), list):
        return "worker_cross"

    if "raw_rep_li" in data and isinstance(data.get("raw_rep_li"), list):
        if "metering_enabled" in data or "valkey" in title or "meter" in title:
            return "valkey_meter"

    if "group_li" in data and isinstance(data.get("group_li"), list):
        if "mail" in title or "smtp" in title:
            return "mail"
        if "s3" in title or "expected_group_cnt" in data:
            return "s3"

    if "ycsb" in title or (first_row is not None and "ops_ratio" in first_row):
        return "ycsb"

    if "tpc-c" in title or "tpcc" in title or (first_row is not None and "tpmc_ratio" in first_row):
        return "tpcc"

    if "sysbench" in title or (first_row is not None and "txn_ratio" in first_row):
        return "sysbench"

    if "clickbench" in title or (first_row is not None and "warm_p50_ratio" in first_row):
        return "clickbench"

    if "tpc-h" in title or "tpch" in title or (first_row is not None and "warm_ratio" in first_row):
        return "tpch"

    if "row_li" in data and isinstance(rows, list):
        has_bench_row = first_row is not None and all(
            k in first_row for k in ("dimension", "metric", "value")
        )
        if has_bench_row or (not rows and ("ablation_li" in data or "mode" in data)):
            return "bench_report"

    raise GateInputError(f"unknown report schema: '{path}'")


def extract_scale(schema: str, data: dict[str, Any]) -> dict[str, Any]:
    source = (
        data.get("params")
        if schema in ("valkey_meter", "valkey_tcp", "worker_cross")
        else data
    )
    if not isinstance(source, dict):
        return {}
    out: dict[str, Any] = {}
    for key in SCALE_KEYS[schema]:
        if key in source:
            out[key] = source[key]
    return out


def extract_checks(data: dict[str, Any]) -> list[dict[str, Any]]:
    checks: list[dict[str, Any]] = []
    for field in ("check_li", "checks"):
        raw = data.get(field)
        if not isinstance(raw, list):
            continue
        for idx, item in enumerate(raw):
            if not isinstance(item, dict):
                checks.append(
                    {
                        "name": f"{field}[{idx}]",
                        "passed": False,
                        "detail": "check entry is not an object",
                    }
                )
                continue
            checks.append(
                {
                    "name": str(item.get("name", f"{field}[{idx}]")),
                    "passed": item.get("passed") is True,
                    "detail": str(item.get("detail", "")),
                }
            )
    return checks


def infer_bench_report_direction(metric: str, unit: str) -> str | None:
    m = metric.lower()
    u = unit.lower()
    if any(
        tok in m
        for tok in (
            "throughput",
            "page_per_s",
            "ops_per_s",
            "req_per_s",
            "qps",
            "mib_s",
            "byte_s",
        )
    ) or u in ("mib/s", "mb/s", "b/s", "byte/s", "ops/s", "req/s", "qps", "page/s"):
        return "higher"
    if m.endswith(("_secs", "_sec")) or m in (
        "parked_cnt",
        "idle_is_mock",
        "slab_page_cnt",
        "seeded_obj_cnt",
        "remote_round_cnt",
        "remote_sustain_secs",
        "remote_established_min",
        "remote_wake_ok_cnt",
        "disconnect_closed_cnt",
        "disconnect_reclaimed_page_cnt",
        "reclaimed_page_cnt",
        "tier2a_page_byte",
        "idle_conn_slot_byte",
        "idle_slot_byte",
    ):
        return None
    if any(
        tok in m
        for tok in (
            "p50",
            "p90",
            "p95",
            "p99",
            "p999",
            "overhead",
            "fluctuation",
            "reclaim_ns",
            "_us",
            "_ms",
            "_ns",
        )
    ) or u in ("us", "ms", "ns"):
        return "lower"
    return None


def noise_unit_key(direction: str, unit: str) -> str:
    u = unit.lower()
    if direction == "lower":
        if u == "us":
            return "latency_us"
        if u == "ms":
            return "latency_ms"
        if u == "ns":
            return "latency_ns"
    else:
        if u in ("byte_s", "b/s", "mib/s", "mb/s"):
            return "throughput_byte_s"
        if u == "tpmc":
            return "throughput_tpmc"
        if u in ("ops", "ops/s", "req/s", "qps"):
            return "throughput_ops"
    return ""


def parse_report(
    path: str,
    ignore_competitor_regression: bool = False,
) -> dict[str, Any]:
    data = load_json(path)
    schema = detect_schema(data, path)
    scale = extract_scale(schema, data)
    checks = extract_checks(data)
    summary = data.get("summary") if isinstance(data.get("summary"), dict) else {}
    rows = data.get("row_li") if isinstance(data.get("row_li"), list) else []

    items: dict[str, dict[str, dict[str, Any]]] = {}
    hard_limit_samples: list[dict[str, Any]] = []
    score: float | None = finite_float(summary.get("score_vs_tidb"))
    if score is not None and score <= 0.0:
        score = None

    def add_metric(
        item_key: str,
        metric: str,
        value: Any,
        direction: str,
        unit: str,
    ) -> None:
        v = finite_float(value)
        if v is None:
            return
        bucket = items.setdefault(item_key, {})
        bucket[metric] = {"value": v, "direction": direction, "unit": unit}

    if schema == "ycsb":
        speedups: list[float | None] = []
        for row in rows:
            if not isinstance(row, dict):
                continue
            item_key = f"{row.get('workload', '?')}-{row.get('thread_cnt', '?')}T"
            items.setdefault(item_key, {})
            speedups.append(finite_float(row.get("ops_ratio")))
            anydb = row.get("anydb") if isinstance(row.get("anydb"), dict) else {}
            add_metric(item_key, "ops", anydb.get("ops"), "higher", "ops")
            add_metric(item_key, "p50_us", anydb.get("p50_us"), "lower", "us")
            add_metric(item_key, "p95_us", anydb.get("p95_us"), "lower", "us")
            add_metric(item_key, "p99_us", anydb.get("p99_us"), "lower", "us")
            p999 = anydb.get("p999_us")
            if finite_float(p999) is None:
                op_li = anydb.get("op_li") if isinstance(anydb.get("op_li"), list) else []
                for op in op_li:
                    if isinstance(op, dict) and op.get("op") == "TOTAL":
                        p999 = op.get("p999_us")
                        break
            add_metric(item_key, "p999_us", p999, "lower", "us")
        if score is None:
            score = geomean(speedups)

    elif schema == "tpch":
        speedups = []
        for row in rows:
            if not isinstance(row, dict):
                continue
            item_key = str(row.get("name") or f"q{row.get('query_index', '?')}")
            items.setdefault(item_key, {})
            speedups.append(inv_positive(row.get("warm_ratio")))
            add_metric(item_key, "warm_ms", row.get("anydb_warm_ms"), "lower", "ms")
            add_metric(item_key, "cold_ms", row.get("anydb_cold_ms"), "lower", "ms")
        if score is None:
            score = geomean(speedups)

    elif schema == "clickbench":
        speedups = []
        for row in rows:
            if not isinstance(row, dict):
                continue
            item_key = f"Q{row.get('query_index', '?')}"
            items.setdefault(item_key, {})
            speedups.append(inv_positive(row.get("warm_p50_ratio")))
            anydb = row.get("anydb") if isinstance(row.get("anydb"), dict) else {}
            add_metric(item_key, "warm_p50_us", anydb.get("warm_p50_us"), "lower", "us")
            add_metric(item_key, "warm_p95_us", anydb.get("warm_p95_us"), "lower", "us")
            add_metric(item_key, "warm_p99_us", anydb.get("warm_p99_us"), "lower", "us")
            add_metric(item_key, "warm_p999_us", anydb.get("warm_p999_us"), "lower", "us")
            add_metric(item_key, "cold_us", anydb.get("cold_us"), "lower", "us")
        if score is None:
            score = geomean(speedups)

    elif schema == "tpcc":
        speedups = []
        for row in rows:
            if not isinstance(row, dict):
                continue
            item_key = f"{row.get('warehouse_cnt', '?')}W-{row.get('thread_cnt', '?')}T"
            items.setdefault(item_key, {})
            speedups.append(finite_float(row.get("tpmc_ratio")))
            anydb = row.get("anydb") if isinstance(row.get("anydb"), dict) else {}
            tpmc = anydb.get("tpmc") if isinstance(anydb.get("tpmc"), dict) else {}
            add_metric(item_key, "tpm_c", tpmc.get("tpm_c"), "higher", "tpmc")
            op_li = anydb.get("op_li") if isinstance(anydb.get("op_li"), list) else []
            for op in op_li:
                if not isinstance(op, dict):
                    continue
                op_name = str(op.get("op", ""))
                if op_name in ("NEW_ORDER", "PAYMENT"):
                    add_metric(item_key, f"{op_name}.p50_ms", op.get("p50_ms"), "lower", "ms")
                    add_metric(item_key, f"{op_name}.p95_ms", op.get("p95_ms"), "lower", "ms")
                    add_metric(item_key, f"{op_name}.p99_ms", op.get("p99_ms"), "lower", "ms")
                    add_metric(item_key, f"{op_name}.p999_ms", op.get("p999_ms"), "lower", "ms")
        if score is None:
            score = geomean(speedups)

    elif schema == "sysbench":
        speedups = []
        for row in rows:
            if not isinstance(row, dict):
                continue
            item_key = f"{row.get('workload', '?')}-{row.get('thread_cnt', '?')}T"
            items.setdefault(item_key, {})
            speedups.append(finite_float(row.get("txn_ratio")))
            anydb = row.get("anydb") if isinstance(row.get("anydb"), dict) else {}
            add_metric(item_key, "txn_per_s", anydb.get("txn_per_s"), "higher", "ops")
            add_metric(item_key, "query_per_s", anydb.get("query_per_s"), "higher", "ops")
            add_metric(item_key, "p50_ms", anydb.get("p50_ms"), "lower", "ms")
            add_metric(item_key, "p95_ms", anydb.get("p95_ms"), "lower", "ms")
            add_metric(item_key, "p99_ms", anydb.get("p99_ms"), "lower", "ms")
            add_metric(item_key, "p999_ms", anydb.get("p999_ms"), "lower", "ms")
        if score is None:
            score = geomean(speedups)

    elif schema == "bench_report":
        counts: dict[tuple[str, str], int] = {}
        for row in rows:
            if isinstance(row, dict):
                k = (str(row.get("dimension", "")), str(row.get("metric", "")))
                counts[k] = counts.get(k, 0) + 1
        seen: dict[str, int] = {}
        for row in rows:
            if not isinstance(row, dict):
                continue
            dim = str(row.get("dimension", ""))
            metric = str(row.get("metric", ""))
            unit = str(row.get("unit", ""))
            note = str(row.get("note", ""))
            raw_val = row.get("value")
            val = finite_float(raw_val)
            hard_limit_samples.append(
                {"dimension": dim, "metric": metric, "value": val, "raw_value": raw_val, "unit": unit}
            )
            direction = infer_bench_report_direction(metric, unit)
            if direction is None:
                continue
            base_key = f"{dim}:{metric}"
            if counts.get((dim, metric), 0) > 1 and note:
                base_key = f"{base_key}[{note}]"
            idx = seen.get(base_key, 0)
            seen[base_key] = idx + 1
            item_key = base_key if idx == 0 else f"{base_key}#{idx}"
            items.setdefault(item_key, {})
            add_metric(item_key, metric, val, direction, unit)

    elif schema == "s3":
        groups = data.get("group_li") if isinstance(data.get("group_li"), list) else []
        for group in groups:
            if not isinstance(group, dict):
                continue
            item_key = (
                f"{group.get('size_byte', '?')}b-"
                f"{group.get('dist', '?')}-"
                f"{group.get('mix', '?')}-"
                f"c{group.get('concurrency', '?')}"
            )
            items.setdefault(item_key, {})
            warm = group.get("phase_warm") if isinstance(group.get("phase_warm"), dict) else {}
            tput = group.get("median_throughput_byte_s")
            if finite_float(tput) is None:
                tput = warm.get("throughput_byte_s")
            add_metric(item_key, "warm_throughput_byte_s", tput, "higher", "byte_s")
            add_metric(item_key, "warm_p50_us", warm.get("p50_us"), "lower", "us")
            add_metric(item_key, "warm_p95_us", warm.get("p95_us"), "lower", "us")
            add_metric(item_key, "warm_p99_us", warm.get("p99_us"), "lower", "us")
            add_metric(item_key, "warm_p999_us", warm.get("p999_us"), "lower", "us")
            add_metric(item_key, "first_byte_p99_us", warm.get("first_byte_p99_us"), "lower", "us")
            add_metric(item_key, "first_byte_p999_us", warm.get("first_byte_p999_us"), "lower", "us")

    elif schema == "mail":
        groups = data.get("group_li") if isinstance(data.get("group_li"), list) else []
        for group in groups:
            if not isinstance(group, dict):
                continue
            item_key = (
                f"{group.get('role', '?')}-"
                f"{group.get('msg_bytes', '?')}b-"
                f"c{group.get('concurrency', '?')}"
            )
            items.setdefault(item_key, {})
            add_metric(item_key, "qps", group.get("qps"), "higher", "qps")
            add_metric(
                item_key,
                "throughput_byte_s",
                group.get("throughput_byte_s"),
                "higher",
                "byte_s",
            )
            for key in (
                "p50_us",
                "p95_us",
                "p99_us",
                "p999_us",
                "tls_p50_us",
                "tls_p95_us",
                "tls_p99_us",
                "tls_p999_us",
                "queue_p50_us",
                "queue_p95_us",
                "queue_p99_us",
                "queue_p999_us",
            ):
                add_metric(item_key, key, group.get(key), "lower", "us")

    elif schema == "valkey_meter":
        raw_reps = data.get("raw_rep_li") if isinstance(data.get("raw_rep_li"), list) else []
        by_scenario: dict[str, list[dict[str, Any]]] = {}
        for rep in raw_reps:
            if not isinstance(rep, dict):
                continue
            scenario = str(rep.get("scenario", "?"))
            by_scenario.setdefault(scenario, []).append(rep)
        for scenario, reps in sorted(by_scenario.items()):
            items.setdefault(scenario, {})
            add_metric(
                scenario,
                "requests_per_s",
                median_finite([r.get("requests_per_s") for r in reps]),
                "higher",
                "ops",
            )
            add_metric(
                scenario,
                "p50_us",
                median_finite([r.get("p50_us") for r in reps]),
                "lower",
                "us",
            )
            add_metric(
                scenario,
                "p99_us",
                median_finite([r.get("p99_us") for r in reps]),
                "lower",
                "us",
            )
            add_metric(
                scenario,
                "p999_us",
                median_finite([r.get("p999_us") for r in reps]),
                "lower",
                "us",
            )

    elif schema == "valkey_tcp":
        raw_root_mm = data.get("mismatch_cnt")
        hard_limit_samples.append(
            {
                "dimension": "valkey_tcp",
                "metric": "mismatch_cnt",
                "value": finite_float(raw_root_mm),
                "raw_value": raw_root_mm,
                "unit": "count",
                "require_present": True,
            }
        )
        groups = data.get("group_li") if isinstance(data.get("group_li"), list) else []
        for group in groups:
            if not isinstance(group, dict):
                continue
            raw_mm = group.get("mismatch_cnt")
            hard_limit_samples.append(
                {
                    "dimension": "valkey_tcp",
                    "metric": "mismatch_cnt",
                    "value": finite_float(raw_mm),
                    "raw_value": raw_mm,
                    "unit": "count",
                    "require_present": True,
                }
            )
            target = str(group.get("target", ""))
            if target != "anydb":
                continue
            item_key = (
                f"{target}-"
                f"{group.get('command', '?')}-"
                f"p{group.get('pipeline', '?')}-"
                f"c{group.get('sessions', '?')}"
            )
            items.setdefault(item_key, {})
            add_metric(item_key, "qps", group.get("qps"), "higher", "ops")
            for key in ("p50_us", "p95_us", "p99_us", "p999_us"):
                add_metric(item_key, key, group.get(key), "lower", "us")
            add_metric(item_key, "peak_rss_byte", group.get("peak_rss_byte"), "lower", "byte")

    elif schema == "worker_cross":
        raw_mm = data.get("mismatch_cnt")
        hard_limit_samples.append(
            {
                "dimension": "worker_cross",
                "metric": "mismatch_cnt",
                "value": finite_float(raw_mm),
                "raw_value": raw_mm,
                "unit": "count",
                "require_present": True,
            }
        )
        if data.get("zero_tcp_verified") is not True:
            checks.append(
                {
                    "name": "gate_zero_tcp_verified",
                    "passed": False,
                    "detail": f"zero_tcp_verified={data.get('zero_tcp_verified')!r}",
                }
            )
        groups = data.get("group_li") if isinstance(data.get("group_li"), list) else []
        params = data.get("params") if isinstance(data.get("params"), dict) else {}
        if params.get("trace_syscall") is not True:
            checks.append(
                {
                    "name": "gate_trace_syscall_enabled",
                    "passed": False,
                    "detail": f"trace_syscall={params.get('trace_syscall')!r}",
                }
            )
        saw_embedded = False
        base_key_counts: dict[tuple[str, str, str, str, str, Any], int] = {}
        for group in groups:
            if not isinstance(group, dict):
                continue
            grp = str(group.get("group", "?"))
            if ignore_competitor_regression and grp == "external_tcp_competitor":
                continue
            k = (
                grp,
                str(group.get("competitor_name", "none")),
                str(group.get("topology_tier", "?")),
                str(group.get("persistence_tier", "?")),
                str(group.get("workload", "?")),
                group.get("concurrency", "?"),
            )
            base_key_counts[k] = base_key_counts.get(k, 0) + 1
        for group in groups:
            if not isinstance(group, dict):
                continue
            grp = str(group.get("group", "?"))
            if ignore_competitor_regression and grp == "external_tcp_competitor":
                continue
            comp = str(group.get("competitor_name", "none"))
            topo = str(group.get("topology_tier", "?"))
            pers = str(group.get("persistence_tier", "?"))
            wl = str(group.get("workload", "?"))
            conc = group.get("concurrency", "?")
            base_tuple = (grp, comp, topo, pers, wl, conc)
            payload_bytes = group.get("payload_bytes")
            if base_key_counts.get(base_tuple, 0) > 1 and payload_bytes is not None:
                item_key = f"{grp}-{comp}-{topo}-{pers}-{wl}-{payload_bytes}b-c{conc}"
            else:
                item_key = f"{grp}-{comp}-{topo}-{pers}-{wl}-c{conc}"
            items.setdefault(item_key, {})
            add_metric(item_key, "qps", group.get("qps"), "higher", "ops")
            for key in ("p50_us", "p95_us", "p99_us", "p999_us"):
                add_metric(item_key, key, group.get(key), "lower", "us")
            add_metric(item_key, "syscall_per_req", group.get("syscall_per_req"), "lower", "count")
            add_metric(
                item_key,
                "ctx_switch_per_req",
                group.get("ctx_switch_per_req"),
                "lower",
                "count",
            )
            if grp == "embedded_worker":
                saw_embedded = True
                if group.get("trace_status") != "collected_bpftrace":
                    checks.append(
                        {
                            "name": "gate_bpftrace_required",
                            "passed": False,
                            "detail": f"trace_status={group.get('trace_status')!r}",
                        }
                    )
                for metric in ("internal_tcp_connect_cnt", "internal_loopback_send_cnt"):
                    raw_val = group.get(metric)
                    val = finite_float(raw_val)
                    hard_limit_samples.append(
                        {
                            "dimension": "worker_cross",
                            "metric": metric,
                            "value": val,
                            "raw_value": raw_val,
                            "unit": "count",
                            "require_present": True,
                        }
                    )
        if not saw_embedded:
            checks.append(
                {
                    "name": "gate_embedded_worker_present",
                    "passed": False,
                    "detail": "missing embedded_worker group",
                }
            )

    elif schema == "point_in":
        results = data.get("results") if isinstance(data.get("results"), list) else []
        for row in results:
            if not isinstance(row, dict):
                continue
            item_key = f"in-{row.get('in_size', '?')}"
            items.setdefault(item_key, {})
            add_metric(item_key, "qps", row.get("qps"), "higher", "qps")
            for key in ("mean_us", "p50_us", "p95_us", "p99_us", "p999_us", "max_us"):
                add_metric(item_key, key, row.get(key), "lower", "us")

    elif schema == "point_in_mt":
        results = data.get("results") if isinstance(data.get("results"), list) else []
        for row in results:
            if not isinstance(row, dict):
                continue
            item_key = (
                f"{row.get('mode', '?')}-"
                f"c{row.get('concurrency', '?')}-"
                f"p{row.get('pipeline', '?')}-"
                f"in{row.get('in_size', '?')}"
            )
            items.setdefault(item_key, {})
            add_metric(item_key, "qps", row.get("qps"), "higher", "ops")
            for key in ("mean_us", "p50_us", "p95_us", "p99_us", "p999_us", "max_us"):
                add_metric(item_key, key, row.get(key), "lower", "us")
            for err_field in ("err_cnt", "row_mismatch_cnt"):
                raw_val = row.get(err_field)
                hard_limit_samples.append(
                    {
                        "dimension": "point_in_mt",
                        "metric": err_field,
                        "value": finite_float(raw_val),
                        "raw_value": raw_val,
                        "unit": "count",
                        "require_present": True,
                    }
                )

    return {
        "schema": schema,
        "path": path,
        "scale": scale,
        "checks": checks,
        "score": score,
        "items": items,
        "hard_limit_samples": hard_limit_samples,
    }


def load_report_map(
    paths: list[str],
    label: str,
    ignore_competitor_regression: bool = False,
) -> dict[str, dict[str, Any]]:
    by_schema: dict[str, dict[str, Any]] = {}
    for path in paths:
        report = parse_report(
            path,
            ignore_competitor_regression=ignore_competitor_regression,
        )
        schema = report["schema"]
        if schema in by_schema:
            raise GateInputError(
                f"duplicate {label} report for schema '{schema}': "
                f"'{by_schema[schema]['path']}' and '{path}'"
            )
        by_schema[schema] = report
    return by_schema


def compare_scale(base: dict[str, Any], cur: dict[str, Any]) -> list[str]:
    mismatches: list[str] = []
    schema = cur["schema"]
    base_scale = base["scale"]
    cur_scale = cur["scale"]
    for key in SCALE_KEYS[schema]:
        has_b = key in base_scale
        has_c = key in cur_scale
        if not has_b and not has_c:
            continue
        if base_scale.get(key) != cur_scale.get(key):
            mismatches.append(
                f"{key}: baseline={base_scale.get(key)!r} current={cur_scale.get(key)!r}"
            )
    return mismatches


def check_hard_limits(
    report: dict[str, Any],
    thresholds: dict[str, Any],
) -> list[dict[str, Any]]:
    failures: list[dict[str, Any]] = []
    hard_limits = thresholds.get("hard_limits") or {}
    if not isinstance(hard_limits, dict):
        return failures
    for sample in report["hard_limit_samples"]:
        dim = sample["dimension"]
        metric = sample["metric"]
        dim_limits = hard_limits.get(dim)
        if not isinstance(dim_limits, dict) or metric not in dim_limits:
            continue
        limit = finite_float(dim_limits[metric])
        if limit is None:
            continue
        val = sample["value"]
        if val is None and not sample.get("require_present", True):
            continue
        if val is None or val > limit + EPS:
            failures.append(
                {
                    "dimension": dim,
                    "metric": metric,
                    "value": val if val is not None else str(sample["raw_value"]),
                    "limit": limit,
                    "unit": sample["unit"],
                }
            )
    return failures


def evaluate_suite(
    schema: str,
    base: dict[str, Any] | None,
    cur: dict[str, Any],
    thresholds: dict[str, Any],
    allow_missing: bool,
    ignore_competitor_regression: bool = False,
) -> tuple[dict[str, Any], list[str], list[str]]:
    policy = suite_policy(thresholds, schema)
    errors: list[str] = []
    warnings: list[str] = []
    scale_mismatches: list[str] = []
    checks_failed: list[dict[str, Any]] = []
    hard_limit_failures: list[dict[str, Any]] = []
    regressions: list[dict[str, Any]] = []
    missing_items: list[str] = []
    score_result: dict[str, Any] | None = None

    if policy["require_checks_pass"]:
        for chk in cur["checks"]:
            if not chk["passed"]:
                checks_failed.append(chk)

    hard_limit_failures = check_hard_limits(cur, thresholds)

    if base is None:
        msg = f"missing baseline report for schema '{schema}' (current='{cur['path']}')"
        if allow_missing:
            warnings.append(msg)
        else:
            errors.append(msg)
    else:
        scale_mismatches = compare_scale(base, cur)
        if scale_mismatches:
            errors.append(
                f"scale mismatch for '{schema}': " + "; ".join(scale_mismatches)
            )
        else:
            # Score comparison (higher is better).
            base_score = finite_float(base["score"])
            cur_score = finite_float(cur["score"])
            max_score_drop = policy["max_score_drop_pct"]
            if not ignore_competitor_regression and base_score is not None and base_score > 0.0 and cur_score is not None:
                drop_pct = (base_score - cur_score) / base_score * 100.0
                score_failed = (
                    max_score_drop is not None and drop_pct > max_score_drop + EPS
                )
                score_result = {
                    "baseline": base_score,
                    "current": cur_score,
                    "drop_pct": drop_pct,
                    "threshold_pct": max_score_drop,
                    "passed": not score_failed,
                }
                if score_failed:
                    regressions.append(
                        {
                            "item": "summary",
                            "metric": "score_vs_tidb",
                            "direction": "higher",
                            "baseline": base_score,
                            "current": cur_score,
                            "delta_pct": -drop_pct,
                            "threshold_pct": max_score_drop,
                            "unit": "x",
                        }
                    )

            # Per-item comparisons.
            base_items = base["items"]
            cur_items = cur["items"]
            noise_floor = policy["noise_floor"]
            max_drop = policy["max_throughput_drop_pct"]
            max_rise = policy["max_latency_rise_pct"]

            for item_key in sorted(base_items):
                if item_key not in cur_items:
                    missing_items.append(item_key)
                    continue
                b_metrics = base_items[item_key]
                c_metrics = cur_items[item_key]
                for metric, b_entry in sorted(b_metrics.items()):
                    if metric not in c_metrics:
                        missing_items.append(f"{item_key}.{metric}")
                        continue
                    c_entry = c_metrics[metric]
                    b_val = finite_float(b_entry["value"])
                    c_val = finite_float(c_entry["value"])
                    if b_val is None or c_val is None:
                        missing_items.append(f"{item_key}.{metric}")
                        continue
                    direction = b_entry["direction"]
                    unit = b_entry["unit"]
                    floor_key = noise_unit_key(direction, unit)
                    floor = finite_float(noise_floor.get(floor_key, 0.0)) or 0.0
                    is_real_time_or_tput = (direction == "higher") or (
                        unit.lower() in ("us", "ms", "ns")
                    )
                    if is_real_time_or_tput and (b_val <= 0.0 or c_val <= 0.0):
                        if direction == "higher":
                            drop_pct = (
                                (b_val - c_val) / b_val * 100.0
                                if b_val > 0.0
                                else 100.0
                            )
                            regressions.append(
                                {
                                    "item": item_key,
                                    "metric": metric,
                                    "direction": direction,
                                    "baseline": b_val,
                                    "current": c_val,
                                    "delta_pct": -drop_pct,
                                    "threshold_pct": max_drop if max_drop is not None else 0.0,
                                    "unit": unit,
                                    "reason": "non_positive_throughput",
                                }
                            )
                        else:
                            rise_pct = (
                                (c_val - b_val) / b_val * 100.0
                                if b_val > 0.0
                                else 100.0
                            )
                            regressions.append(
                                {
                                    "item": item_key,
                                    "metric": metric,
                                    "direction": direction,
                                    "baseline": b_val,
                                    "current": c_val,
                                    "delta_pct": rise_pct,
                                    "threshold_pct": max_rise if max_rise is not None else 0.0,
                                    "unit": unit,
                                    "reason": "non_positive_latency",
                                }
                            )
                        continue
                    if unit.lower() in ("byte", "count") and direction == "lower":
                        if b_val < 0.0 or c_val < 0.0:
                            regressions.append(
                                {
                                    "item": item_key,
                                    "metric": metric,
                                    "direction": direction,
                                    "baseline": b_val,
                                    "current": c_val,
                                    "delta_pct": 100.0,
                                    "threshold_pct": max_rise if max_rise is not None else 0.0,
                                    "unit": unit,
                                    "reason": "negative_metric",
                                }
                            )
                        elif b_val > 0.0:
                            abs_rise = c_val - b_val
                            rise_pct = abs_rise / b_val * 100.0
                            if (
                                max_rise is not None
                                and rise_pct > max_rise + EPS
                                and abs_rise > floor + EPS
                            ):
                                regressions.append(
                                    {
                                        "item": item_key,
                                        "metric": metric,
                                        "direction": direction,
                                        "baseline": b_val,
                                        "current": c_val,
                                        "delta_pct": rise_pct,
                                        "threshold_pct": max_rise,
                                        "unit": unit,
                                    }
                                )
                        continue
                    if not is_real_time_or_tput and (b_val <= 0.0 or c_val < 0.0):
                        if b_val < 0.0 or c_val < 0.0:
                            regressions.append(
                                {
                                    "item": item_key,
                                    "metric": metric,
                                    "direction": direction,
                                    "baseline": b_val,
                                    "current": c_val,
                                    "delta_pct": 100.0,
                                    "threshold_pct": max_rise if max_rise is not None else 0.0,
                                    "unit": unit,
                                    "reason": "negative_metric",
                                }
                            )
                        elif (
                            c_val > 0.0
                            and max_rise is not None
                            and c_val > max_rise + EPS
                            and c_val > floor + EPS
                        ):
                            regressions.append(
                                {
                                    "item": item_key,
                                    "metric": metric,
                                    "direction": direction,
                                    "baseline": b_val,
                                    "current": c_val,
                                    "delta_pct": c_val,
                                    "threshold_pct": max_rise,
                                    "unit": unit,
                                }
                            )
                        continue
                    if direction == "higher":
                        abs_drop = b_val - c_val
                        drop_pct = abs_drop / b_val * 100.0
                        if (
                            max_drop is not None
                            and drop_pct > max_drop + EPS
                            and abs_drop > floor + EPS
                        ):
                            regressions.append(
                                {
                                    "item": item_key,
                                    "metric": metric,
                                    "direction": direction,
                                    "baseline": b_val,
                                    "current": c_val,
                                    "delta_pct": -drop_pct,
                                    "threshold_pct": max_drop,
                                    "unit": unit,
                                }
                            )
                    elif direction == "lower":
                        abs_rise = c_val - b_val
                        rise_pct = abs_rise / b_val * 100.0
                        if (
                            max_rise is not None
                            and rise_pct > max_rise + EPS
                            and abs_rise > floor + EPS
                        ):
                            regressions.append(
                                {
                                    "item": item_key,
                                    "metric": metric,
                                    "direction": direction,
                                    "baseline": b_val,
                                    "current": c_val,
                                    "delta_pct": rise_pct,
                                    "threshold_pct": max_rise,
                                    "unit": unit,
                                }
                            )

            if missing_items:
                msg = f"missing {len(missing_items)} baseline item(s) in '{schema}': " + ", ".join(
                    missing_items[:10]
                )
                if allow_missing:
                    warnings.append(msg)
                else:
                    errors.append(msg)

    suite_result = {
        "schema": schema,
        "baseline_path": base["path"] if base is not None else None,
        "current_path": cur["path"],
        "score": score_result,
        "checks_failed": checks_failed,
        "hard_limit_failures": hard_limit_failures,
        "regressions": regressions,
        "missing_items": missing_items,
        "scale_mismatches": scale_mismatches,
        "passed": (
            not errors
            and not checks_failed
            and not hard_limit_failures
            and not regressions
        ),
    }
    return suite_result, errors, warnings


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="gate.py",
        description="Offline benchmark regression gate (PF2_04).",
    )
    parser.add_argument(
        "--baseline",
        action="append",
        default=[],
        help="Comma-separated baseline JSON report paths",
    )
    parser.add_argument(
        "--current",
        action="append",
        default=[],
        help="Comma-separated current JSON report paths",
    )
    parser.add_argument(
        "--thresholds",
        default=str(DEFAULT_THRESHOLDS_PATH),
        help="Path to thresholds JSON file",
    )
    parser.add_argument(
        "--allow-missing",
        action="store_true",
        help="Downgrade missing baseline suites/items from exit 2 to warning",
    )
    parser.add_argument(
        "--ignore-competitor-regression",
        action="store_true",
        help="Ignore competitor-only regressions (score_vs_tidb and worker_cross external_tcp_competitor)",
    )
    parser.add_argument(
        "--json",
        action="store_true",
        dest="json_out",
        help="Emit machine-readable JSON output",
    )
    return parser


def render_text(result: dict[str, Any]) -> str:
    lines: list[str] = []
    status = "PASS" if result["exit_code"] == 0 else "FAIL"
    lines.append(f"gate: {status} (exit={result['exit_code']})")
    for suite in result["suites"]:
        s_status = "PASS" if suite["passed"] else "FAIL"
        lines.append(f"  [{s_status}] {suite['schema']} ({Path(suite['current_path']).name})")
        if suite["score"] is not None:
            sc = suite["score"]
            lines.append(
                f"    score_vs_tidb: {sc['baseline']:.3f}x -> {sc['current']:.3f}x "
                f"(drop {sc['drop_pct']:+.2f}%, limit {sc['threshold_pct']:.2f}%)"
            )
        for chk in suite["checks_failed"]:
            lines.append(f"    check FAIL: {chk['name']} ({chk['detail']})")
        for hl in suite["hard_limit_failures"]:
            lines.append(
                f"    hard limit FAIL: {hl['dimension']}:{hl['metric']} "
                f"value={hl['value']} {hl['unit']} > limit={hl['limit']}"
            )
        for reg in suite["regressions"]:
            lines.append(
                f"    regression FAIL: {reg['item']}.{reg['metric']} "
                f"{reg['baseline']:.3f} -> {reg['current']:.3f} {reg['unit']} "
                f"({reg['delta_pct']:+.2f}%, limit {reg['threshold_pct']:.2f}%)"
            )
    for warn in result["warnings"]:
        lines.append(f"  WARN: {warn}")
    for err in result["errors"]:
        lines.append(f"  ERROR: {err}")
    return "\n".join(lines)


def emit(result: dict[str, Any], json_out: bool) -> int:
    if json_out:
        print(json.dumps(result, ensure_ascii=False, indent=2))
    else:
        print(render_text(result))
    return int(result["exit_code"])


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    baseline_paths = split_paths(args.baseline)
    current_paths = split_paths(args.current)

    errors: list[str] = []
    warnings: list[str] = []
    suite_results: list[dict[str, Any]] = []

    if not baseline_paths:
        errors.append("--baseline requires at least one JSON report path")
    if not current_paths:
        errors.append("--current requires at least one JSON report path")

    if errors:
        return emit(
            {
                "passed": False,
                "exit_code": 2,
                "suites": [],
                "errors": errors,
                "warnings": [],
                "summary": {
                    "total_suites": 0,
                    "failed_checks": 0,
                    "failed_hard_limits": 0,
                    "regressions": 0,
                    "missing_items": 0,
                    "errors": len(errors),
                },
            },
            args.json_out,
        )

    try:
        thresholds = load_thresholds(args.thresholds)
        base_map = load_report_map(
            baseline_paths,
            "baseline",
            ignore_competitor_regression=args.ignore_competitor_regression,
        )
        cur_map = load_report_map(
            current_paths,
            "current",
            ignore_competitor_regression=args.ignore_competitor_regression,
        )
    except GateInputError as exc:
        errors.append(str(exc))
        return emit(
            {
                "passed": False,
                "exit_code": 2,
                "suites": [],
                "errors": errors,
                "warnings": [],
                "summary": {
                    "total_suites": 0,
                    "failed_checks": 0,
                    "failed_hard_limits": 0,
                    "regressions": 0,
                    "missing_items": 0,
                    "errors": len(errors),
                },
            },
            args.json_out,
        )

    all_schemas = sorted(set(base_map) | set(cur_map))
    for schema in all_schemas:
        if schema not in cur_map:
            msg = f"missing current report for baseline schema '{schema}' (baseline='{base_map[schema]['path']}')"
            if args.allow_missing:
                warnings.append(msg)
            else:
                errors.append(msg)
            continue
        suite_res, s_errs, s_warns = evaluate_suite(
            schema,
            base_map.get(schema),
            cur_map[schema],
            thresholds,
            args.allow_missing,
            ignore_competitor_regression=args.ignore_competitor_regression,
        )
        suite_results.append(suite_res)
        errors.extend(s_errs)
        warnings.extend(s_warns)

    failed_checks = sum(len(s["checks_failed"]) for s in suite_results)
    failed_hard_limits = sum(len(s["hard_limit_failures"]) for s in suite_results)
    total_regressions = sum(len(s["regressions"]) for s in suite_results)
    total_missing = sum(len(s["missing_items"]) for s in suite_results)

    if errors:
        exit_code = 2
    elif failed_checks or failed_hard_limits or total_regressions:
        exit_code = 1
    else:
        exit_code = 0

    return emit(
        {
            "passed": exit_code == 0,
            "exit_code": exit_code,
            "suites": suite_results,
            "errors": errors,
            "warnings": warnings,
            "summary": {
                "total_suites": len(suite_results),
                "failed_checks": failed_checks,
                "failed_hard_limits": failed_hard_limits,
                "regressions": total_regressions,
                "missing_items": total_missing,
                "errors": len(errors),
            },
        },
        args.json_out,
    )


if __name__ == "__main__":
    raise SystemExit(main())
