#!/usr/bin/env bash
# 5-dimensional resource probe for AnyDB cluster (c1,c2,c3,n1) and single-host/Docker
# competitor runs (pj): CPU, Memory RSS (+post-load settle), Disk IO write-amp &
# data-dir bytes, and Network RX/TX deltas.
#
# Usage:
#   5dim_probe.sh snapshot [--target local|ssh:<host>] [--proc <name> | --pid <pid>]
#                          [--compactor-proc <name>] [--data-dir <path>] [--iface <name>]
#                          [--proc-root <dir>] [--sys-net-root <dir>] [--out <file.json>]
#   5dim_probe.sh measure  [--hosts c1,c2,c3,n1 | --local] [--host-alias <alias>]
#                          [--proc <name> | --pid <pid>] [--compactor-proc <name>]
#                          [--data-dir <path>] [--iface <name>]
#                          [--idle-sec 30] [--settle-sec 60] [--sample-ms 1000]
#                          [--proc-root <dir>] [--sys-net-root <dir>] [--out <report.json>]
#                          -- <cmd...>
#
# Notes:
#   - Uses only bash + python3 stdlib + procfs/sysfs (zero extra dependencies).
#   - Redacts raw IPs, user@ prefixes, passwords, tokens, AK/SK, and emails; reports
#     logical host aliases (c1, c2, c3, n1, pj, local) only.
#   - When --out is omitted in `measure`, wrapped command stdout goes to stderr so
#     stdout remains valid JSON.

set -euo pipefail

if ! command -v python3 >/dev/null 2>&1; then
  echo "5dim_probe.sh: python3 is required" >&2
  exit 127
fi

PROBE_PY=$(cat <<'PY'
from __future__ import annotations
import argparse, json, os, re, shlex, subprocess, sys, threading, time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone

# Self-contained collector executed locally or streamed via `ssh <host> python3 -`.
COLLECTOR_CODE = r"""
import argparse, json, os, subprocess, time

def read_text(path):
    try:
        with open(path, "r", encoding="utf-8", errors="replace") as fh:
            return fh.read()
    except OSError:
        return None

def parse_host_cpu(proc_root, clk_tck):
    raw = read_text(os.path.join(proc_root, "stat"))
    if not raw:
        return {"cpu_count": os.cpu_count() or 1, "total_ticks": 0, "busy_ticks": 0, "idle_ticks": 0, "clk_tck": clk_tck}
    total, idle, cpu_count = 0, 0, 0
    for line in raw.splitlines():
        if line.startswith("cpu "):
            vals = []
            for p in line.split()[1:9]:
                try: vals.append(int(p))
                except ValueError: vals.append(0)
            total = sum(vals)
            idle = (vals[3] if len(vals) > 3 else 0) + (vals[4] if len(vals) > 4 else 0)
        elif len(line) > 3 and line.startswith("cpu") and line[3].isdigit():
            cpu_count += 1
    return {
        "cpu_count": cpu_count if cpu_count > 0 else (os.cpu_count() or 1),
        "total_ticks": total,
        "busy_ticks": max(0, total - idle),
        "idle_ticks": idle,
        "clk_tck": clk_tck,
    }

def match_pids(proc_root, proc_name, target_pid):
    if target_pid is not None:
        return [target_pid] if os.path.isdir(os.path.join(proc_root, str(target_pid))) else []
    if not proc_name:
        return []
    matched, self_pid = [], os.getpid()
    try:
        entries = os.listdir(proc_root)
    except OSError:
        return []
    for entry in entries:
        if not entry.isdigit():
            continue
        pid = int(entry)
        if pid == self_pid and proc_root == "/proc":
            continue
        pdir = os.path.join(proc_root, entry)
        comm = read_text(os.path.join(pdir, "comm"))
        if comm is not None and comm.strip() == proc_name:
            matched.append(pid); continue
        stat_raw = read_text(os.path.join(pdir, "stat"))
        if stat_raw:
            lp, rp = stat_raw.find("("), stat_raw.rfind(")")
            if lp != -1 and rp > lp and stat_raw[lp + 1 : rp] == proc_name:
                matched.append(pid); continue
        cmdline_raw = read_text(os.path.join(pdir, "cmdline"))
        if cmdline_raw:
            argv0 = cmdline_raw.split("\x00", 1)[0]
            if argv0 and os.path.basename(argv0) == proc_name:
                matched.append(pid)
    matched.sort()
    return matched

def parse_pid_stat(pdir):
    raw = read_text(os.path.join(pdir, "stat"))
    if not raw:
        return None
    rp = raw.rfind(")")
    if rp == -1:
        return None
    fields = raw[rp + 2 :].split()
    if len(fields) <= 12:
        return None
    try:
        utime, stime = int(fields[11]), int(fields[12])
        return {"utime_ticks": utime, "stime_ticks": stime, "cpu_ticks": utime + stime}
    except ValueError:
        return None

def parse_pid_status(pdir):
    raw = read_text(os.path.join(pdir, "status"))
    out = {"vm_rss_kb": 0, "vm_size_kb": 0, "vm_hwm_kb": None}
    if not raw:
        return out
    for line in raw.splitlines():
        if ":" not in line:
            continue
        key, val = line.split(":", 1)
        key = key.strip()
        if key in ("VmRSS", "VmSize", "VmHWM"):
            toks = val.strip().split()
            if toks:
                try: num = int(toks[0])
                except ValueError: continue
                if key == "VmRSS": out["vm_rss_kb"] = num
                elif key == "VmSize": out["vm_size_kb"] = num
                elif key == "VmHWM": out["vm_hwm_kb"] = num
    return out

def parse_pid_io(pdir):
    raw = read_text(os.path.join(pdir, "io"))
    if raw is None:
        return None
    io_map = {"rchar": 0, "wchar": 0, "read_bytes": 0, "write_bytes": 0, "cancelled_write_bytes": 0}
    for line in raw.splitlines():
        if ":" not in line:
            continue
        k, v = line.split(":", 1)
        k = k.strip()
        if k in io_map:
            try: io_map[k] = int(v.strip())
            except ValueError: pass
    return io_map

def collect_proc_group(proc_root, proc_name, target_pid, light=False):
    if not proc_name and target_pid is None:
        return None
    pids = match_pids(proc_root, proc_name, target_pid)
    zero_io = {"rchar": 0, "wchar": 0, "read_bytes": 0, "write_bytes": 0, "cancelled_write_bytes": 0}
    if not pids:
        return {
            "query": {"proc": proc_name, "pid": target_pid}, "found": False, "pid_count": 0,
            "pids": [], "utime_ticks": 0, "stime_ticks": 0, "cpu_ticks": 0,
            "vm_rss_kb": None, "vm_size_kb": None, "vm_hwm_kb": None,
            "io": None, "per_pid": {},
        }
    tot_u, tot_s, tot_rss, tot_vs, tot_hwm, has_hwm = 0, 0, 0, 0, 0, False
    io_tot, io_avail, per_pid = dict(zero_io), False, {}
    for pid in pids:
        pdir = os.path.join(proc_root, str(pid))
        st = parse_pid_stat(pdir) or {"utime_ticks": 0, "stime_ticks": 0, "cpu_ticks": 0}
        mem = parse_pid_status(pdir)
        tot_u += st["utime_ticks"]; tot_s += st["stime_ticks"]
        tot_rss += mem["vm_rss_kb"]; tot_vs += mem["vm_size_kb"]
        if mem["vm_hwm_kb"] is not None:
            has_hwm = True; tot_hwm += mem["vm_hwm_kb"]
        rec = {
            "utime_ticks": st["utime_ticks"], "stime_ticks": st["stime_ticks"],
            "cpu_ticks": st["cpu_ticks"], "vm_rss_kb": mem["vm_rss_kb"], "vm_size_kb": mem["vm_size_kb"],
        }
        if not light:
            pio = parse_pid_io(pdir)
            if pio is not None:
                io_avail = True
                for k in io_tot: io_tot[k] += pio[k]
                rec["io"] = pio
        per_pid[str(pid)] = rec
    return {
        "query": {"proc": proc_name, "pid": target_pid}, "found": True, "pid_count": len(pids),
        "pids": pids, "utime_ticks": tot_u, "stime_ticks": tot_s, "cpu_ticks": tot_u + tot_s,
        "vm_rss_kb": tot_rss, "vm_size_kb": tot_vs, "vm_hwm_kb": tot_hwm if has_hwm else None,
        "io": (io_tot if io_avail else None) if not light else None, "per_pid": per_pid,
    }

def collect_disk(data_dir):
    if not data_dir:
        return None
    if not os.path.exists(data_dir):
        return {"data_dir": data_dir, "exists": False, "bytes": 0}
    try:
        res = subprocess.run(["du", "-sb", data_dir], capture_output=True, text=True, check=True)
        return {"data_dir": data_dir, "exists": True, "bytes": int(res.stdout.strip().split()[0])}
    except Exception:
        total = 0
        for root, _, files in os.walk(data_dir):
            for name in files:
                try: total += os.lstat(os.path.join(root, name)).st_size
                except OSError: pass
        return {"data_dir": data_dir, "exists": True, "bytes": total}

def read_int_file(path):
    raw = read_text(path)
    if raw is None: return None
    try: return int(raw.strip())
    except ValueError: return None

def collect_network(sys_net_root, iface_filter):
    if not os.path.isdir(sys_net_root):
        return {"iface_filter": iface_filter, "rx_bytes": 0, "tx_bytes": 0, "loopback_rx_bytes": 0, "loopback_tx_bytes": 0, "interfaces": {}}
    wanted = [x.strip() for x in iface_filter.split(",") if x.strip()] if iface_filter else None
    interfaces = {}
    try: names = sorted(os.listdir(sys_net_root))
    except OSError: names = []
    for name in names:
        if wanted is not None and name not in wanted:
            continue
        sdir = os.path.join(sys_net_root, name, "statistics")
        rx, tx = read_int_file(os.path.join(sdir, "rx_bytes")), read_int_file(os.path.join(sdir, "tx_bytes"))
        if rx is None and tx is None:
            continue
        interfaces[name] = {"rx_bytes": rx or 0, "tx_bytes": tx or 0}
    lo = interfaces.get("lo", {})
    if wanted is not None:
        tot_rx = sum(v["rx_bytes"] for v in interfaces.values())
        tot_tx = sum(v["tx_bytes"] for v in interfaces.values())
    else:
        tot_rx = sum(v["rx_bytes"] for k, v in interfaces.items() if k != "lo")
        tot_tx = sum(v["tx_bytes"] for k, v in interfaces.items() if k != "lo")
    return {
        "iface_filter": iface_filter, "rx_bytes": tot_rx, "tx_bytes": tot_tx,
        "loopback_rx_bytes": lo.get("rx_bytes", 0), "loopback_tx_bytes": lo.get("tx_bytes", 0),
        "interfaces": interfaces,
    }

def collect_snapshot(proc=None, pid=None, compactor_proc=None, data_dir=None, iface=None,
                     proc_root="/proc", sys_net_root="/sys/class/net", clk_tck=None, light=False):
    if clk_tck is None:
        try: clk_tck = int(os.environ.get("PROBE_CLK_TCK") or os.sysconf("SC_CLK_TCK"))
        except Exception: clk_tck = 100
    snap = {
        "timestamp_unix_ms": int(time.time() * 1000),
        "monotonic_s": time.monotonic(),
        "clk_tck": clk_tck,
        "host_cpu": parse_host_cpu(proc_root, clk_tck),
        "process": collect_proc_group(proc_root, proc, pid, light=light),
        "compactor": collect_proc_group(proc_root, compactor_proc, None, light=light) if compactor_proc else None,
    }
    if not light:
        snap["disk"] = collect_disk(data_dir)
        snap["network"] = collect_network(sys_net_root, iface)
    return snap

if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--proc", default=None); ap.add_argument("--pid", type=int, default=None)
    ap.add_argument("--compactor-proc", default=None); ap.add_argument("--data-dir", default=None)
    ap.add_argument("--iface", default=None); ap.add_argument("--proc-root", default="/proc")
    ap.add_argument("--sys-net-root", default="/sys/class/net"); ap.add_argument("--clk-tck", type=int, default=None)
    ap.add_argument("--light", action="store_true")
    ns = ap.parse_args()
    print(json.dumps(collect_snapshot(
        proc=ns.proc, pid=ns.pid, compactor_proc=ns.compactor_proc, data_dir=ns.data_dir,
        iface=ns.iface, proc_root=ns.proc_root, sys_net_root=ns.sys_net_root, clk_tck=ns.clk_tck, light=ns.light,
    )))
"""

_COLLECTOR_NS: dict = {}
exec(COLLECTOR_CODE, _COLLECTOR_NS)
_local_collect = _COLLECTOR_NS["collect_snapshot"]

_IPV4_RE = re.compile(r"\b(?:(?:25[0-5]|2[0-4]\d|1\d\d|[1-9]?\d)\.){3}(?:25[0-5]|2[0-4]\d|1\d\d|[1-9]?\d)\b")
_IPV6_RE = re.compile(
    r"(?<![:\w])(?:(?:[0-9a-fA-F]{1,4}:){4,}[0-9a-fA-F]{0,4}|"
    r"(?:[0-9a-fA-F]{1,4}:)*::(?:[0-9a-fA-F]{1,4}:)*[0-9a-fA-F]{0,4})(?![:\w])"
)
_EMAIL_RE = re.compile(r"\b[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}\b")
_CLOUD_KEY_RE = re.compile(r"\b(?:AKIA|ASIA|LTAI)[0-9A-Za-z]{12,}\b")
_KV_SECRET_RE = re.compile(
    r"(?i)\b(password|passwd|pwd|token|secret|api_key|apikey|access_key|secret_key|ak|sk)"
    r"(\s*[=:]\s*)([^\s'\",;]+)"
)
_BEARER_RE = re.compile(r"(?i)\b(Bearer|Basic)\s+[A-Za-z0-9._~+/=-]{8,}")
_URL_CRED_RE = re.compile(r"((?:https?|postgres(?:ql)?|mysql|redis)://)[^:/@\s]+:[^/@\s]+@")


def redact_str(text: str) -> str:
    text = _URL_CRED_RE.sub(r"\1[REDACTED]@", text)
    text = _KV_SECRET_RE.sub(r"\1\2[REDACTED]", text)
    text = _BEARER_RE.sub(r"\1 [REDACTED]", text)
    text = _CLOUD_KEY_RE.sub("[REDACTED_KEY]", text)
    text = _EMAIL_RE.sub("[REDACTED_EMAIL]", text)
    text = _IPV4_RE.sub("[REDACTED_IP]", text)
    return _IPV6_RE.sub("[REDACTED_IP]", text)


def redact_obj(obj):
    if isinstance(obj, str): return redact_str(obj)
    if isinstance(obj, list): return [redact_obj(x) for x in obj]
    if isinstance(obj, dict): return {redact_str(str(k)): redact_obj(v) for k, v in obj.items()}
    return obj

def sanitize_target_alias(target: str) -> str:
    if target == "local": return "local"
    raw = target[4:] if target.startswith("ssh:") else target
    if "@" in raw: raw = raw.split("@", 1)[1]
    if _IPV4_RE.fullmatch(raw) or _IPV6_RE.fullmatch(raw): return "[REDACTED_HOST]"
    return redact_str(raw)

def utc_iso(ts_ms: int | None = None) -> str:
    sec = (ts_ms / 1000.0) if ts_ms is not None else time.time()
    return datetime.fromtimestamp(sec, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def fetch_snapshot(target: str, light: bool = False, **kw) -> dict:
    if target == "local":
        return _local_collect(light=light, **kw)
    if not target.startswith("ssh:"):
        raise ValueError(f"unsupported target: {sanitize_target_alias(target)}")
    ssh_host = target[4:]
    remote_args = ["--proc-root", kw["proc_root"], "--sys-net-root", kw["sys_net_root"]]
    if kw.get("proc"): remote_args.extend(["--proc", kw["proc"]])
    if kw.get("pid") is not None: remote_args.extend(["--pid", str(kw["pid"])])
    if kw.get("compactor_proc"): remote_args.extend(["--compactor-proc", kw["compactor_proc"]])
    if kw.get("data_dir") and not light: remote_args.extend(["--data-dir", kw["data_dir"]])
    if kw.get("iface") and not light: remote_args.extend(["--iface", kw["iface"]])
    if kw.get("clk_tck") is not None: remote_args.extend(["--clk-tck", str(kw["clk_tck"])])
    if light: remote_args.append("--light")
    remote_cmd = "python3 - " + " ".join(shlex.quote(a) for a in remote_args)
    res = subprocess.run(
        ["ssh", "-o", "BatchMode=yes", "-o", "ConnectTimeout=5", ssh_host, remote_cmd],
        input=COLLECTOR_CODE, capture_output=True, text=True, timeout=20, check=False,
    )
    if res.returncode != 0:
        raise RuntimeError(redact_str(res.stderr.strip() or f"ssh exit {res.returncode}"))
    return json.loads(res.stdout)


def calc_proc_tick_delta(start_pg: dict | None, end_pg: dict | None) -> int:
    if not start_pg or not end_pg:
        return 0
    s_pids, e_pids = start_pg.get("per_pid") or {}, end_pg.get("per_pid") or {}
    if not s_pids and not e_pids:
        return max(0, int(end_pg.get("cpu_ticks", 0)) - int(start_pg.get("cpu_ticks", 0)))
    delta = 0
    for pid_s, e_rec in e_pids.items():
        base = int(s_pids[pid_s].get("cpu_ticks", 0)) if pid_s in s_pids else 0
        delta += max(0, int(e_rec.get("cpu_ticks", 0)) - base)
    return delta


def calc_io_delta(start_pg: dict | None, end_pg: dict | None) -> dict | None:
    if not start_pg or not end_pg:
        return None
    s_io, e_io = start_pg.get("io"), end_pg.get("io")
    if s_io is None or e_io is None:
        return None
    keys = ("rchar", "wchar", "read_bytes", "write_bytes", "cancelled_write_bytes")
    s_pids, e_pids = start_pg.get("per_pid") or {}, end_pg.get("per_pid") or {}
    if s_pids and e_pids and any("io" in v for v in e_pids.values()):
        out = {k: 0 for k in keys}
        for pid_s, e_rec in e_pids.items():
            ep_io = e_rec.get("io")
            if not ep_io:
                continue
            sp_io = s_pids.get(pid_s, {}).get("io")
            for k in keys:
                base = int(sp_io.get(k, 0)) if sp_io is not None else 0
                out[k] += max(0, int(ep_io.get(k, 0)) - base)
        return out
    return {k: max(0, int(e_io.get(k, 0)) - int(s_io.get(k, 0))) for k in keys}


def calc_cpu_pct(start_snap: dict, end_snap: dict, group_key: str = "process") -> tuple[float | None, float | None]:
    wall_s = float(end_snap["monotonic_s"]) - float(start_snap["monotonic_s"])
    sh, eh = start_snap["host_cpu"], end_snap["host_cpu"]
    d_total = int(eh["total_ticks"]) - int(sh["total_ticks"])
    d_busy = int(eh["busy_ticks"]) - int(sh["busy_ticks"])
    host_pct = round((d_busy / d_total) * 100.0, 2) if d_total > 0 else 0.0
    sp, ep = start_snap.get(group_key), end_snap.get(group_key)
    if sp is None or ep is None:
        return host_pct, None
    if not sp.get("found") and not ep.get("found"):
        return host_pct, None
    if wall_s <= 0:
        return host_pct, 0.0
    clk_tck = int(end_snap.get("clk_tck") or 100)
    return host_pct, round((calc_proc_tick_delta(sp, ep) / clk_tck) / wall_s * 100.0, 2)


def calc_net_delta(start_net: dict | None, end_net: dict | None) -> dict | None:
    if not start_net or not end_net:
        return None
    rx_d = max(0, int(end_net["rx_bytes"]) - int(start_net["rx_bytes"]))
    tx_d = max(0, int(end_net["tx_bytes"]) - int(start_net["tx_bytes"]))
    lo_rx_d = max(0, int(end_net.get("loopback_rx_bytes", 0)) - int(start_net.get("loopback_rx_bytes", 0)))
    lo_tx_d = max(0, int(end_net.get("loopback_tx_bytes", 0)) - int(start_net.get("loopback_tx_bytes", 0)))
    s_ifs, e_ifs = start_net.get("interfaces") or {}, end_net.get("interfaces") or {}
    ifs_delta = {
        name: {
            "rx_bytes": max(0, int(ev.get("rx_bytes", 0)) - int(s_ifs.get(name, {}).get("rx_bytes", 0))),
            "tx_bytes": max(0, int(ev.get("tx_bytes", 0)) - int(s_ifs.get(name, {}).get("tx_bytes", 0))),
        }
        for name, ev in e_ifs.items()
    }
    return {
        "rx_bytes": rx_d, "tx_bytes": tx_d, "total_bytes": rx_d + tx_d,
        "loopback_rx_bytes": lo_rx_d, "loopback_tx_bytes": lo_tx_d, "interfaces": ifs_delta,
    }


def write_json_output(data: dict, out_path: str | None) -> None:
    text = json.dumps(redact_obj(data), indent=2, sort_keys=False) + "\n"
    if out_path:
        parent = os.path.dirname(os.path.abspath(out_path))
        if parent:
            os.makedirs(parent, exist_ok=True)
        with open(out_path, "w", encoding="utf-8") as fh:
            fh.write(text)
    else:
        sys.stdout.write(text)


def cmd_snapshot(args) -> int:
    alias = sanitize_target_alias(args.target)
    try:
        snap = fetch_snapshot(
            target=args.target, light=False, proc=args.proc, pid=args.pid,
            compactor_proc=args.compactor_proc, data_dir=args.data_dir, iface=args.iface,
            proc_root=args.proc_root, sys_net_root=args.sys_net_root, clk_tck=args.clk_tck,
        )
    except Exception as exc:
        sys.stderr.write(f"5dim_probe.sh: snapshot failed on {alias}: {redact_str(str(exc))}\n")
        return 1
    payload = {
        "schema_version": 1, "mode": "snapshot",
        "timestamp_unix_ms": snap["timestamp_unix_ms"], "timestamp_iso": utc_iso(snap["timestamp_unix_ms"]),
        "target": alias, "clk_tck": snap["clk_tck"], "host_cpu": snap["host_cpu"],
        "process": snap["process"], "compactor": snap["compactor"],
        "disk": snap.get("disk"), "network": snap.get("network"),
    }
    write_json_output(payload, args.out)
    return 0


def poll_targets(targets, common_kw, light=True):
    results, errors = {}, {}
    def _one(item):
        alias, raw_target = item
        try: return alias, fetch_snapshot(target=raw_target, light=light, **common_kw), None
        except Exception as exc: return alias, None, redact_str(str(exc))
    if len(targets) == 1:
        alias, snap, err = _one(targets[0])
        if err is not None: errors[alias] = err
        else: results[alias] = snap
        return results, errors
    with ThreadPoolExecutor(max_workers=len(targets)) as pool:
        for alias, snap, err in pool.map(_one, targets):
            if err is not None: errors[alias] = err
            else: results[alias] = snap
    return results, errors


def _max_opt(a, b):
    if a is None: return b
    if b is None: return a
    return max(a, b)


def build_node_report(
    alias: str, node_errors: list[str], idle_start: dict | None, idle_end: dict | None,
    load_start: dict | None, load_end: dict | None, peak_state: dict,
    settle_win_start: dict | None, settle_end: dict | None,
) -> dict:
    if not load_start or not load_end:
        return {"target": alias, "errors": node_errors}

    idle_host_cpu, idle_proc_cpu, idle_comp_cpu, idle_dur = None, None, None, 0.0
    if idle_start and idle_end and idle_end["monotonic_s"] > idle_start["monotonic_s"]:
        idle_dur = round(idle_end["monotonic_s"] - idle_start["monotonic_s"], 3)
        idle_host_cpu, idle_proc_cpu = calc_cpu_pct(idle_start, idle_end, "process")
        _, idle_comp_cpu = calc_cpu_pct(idle_start, idle_end, "compactor")

    idle_proc = (idle_end or load_start).get("process")
    idle_comp = (idle_end or load_start).get("compactor")
    idle_rss = idle_proc["vm_rss_kb"] if idle_proc else None
    idle_vsize = idle_proc["vm_size_kb"] if idle_proc else None

    load_dur = round(max(0.0, load_end["monotonic_s"] - load_start["monotonic_s"]), 3)
    load_host_cpu, load_proc_cpu = calc_cpu_pct(load_start, load_end, "process")
    _, load_comp_cpu = calc_cpu_pct(load_start, load_end, "compactor")

    end_proc = load_end.get("process")
    end_rss = end_proc["vm_rss_kb"] if end_proc else None
    start_rss = load_start["process"]["vm_rss_kb"] if load_start.get("process") else None
    peak_rss = _max_opt(_max_opt(peak_state.get("peak_vm_rss_kb"), end_rss), start_rss)
    rss_growth = (end_rss - idle_rss) if (end_rss is not None and idle_rss is not None) else None
    peak_growth = (peak_rss - idle_rss) if (peak_rss is not None and idle_rss is not None) else None

    io_delta = calc_io_delta(load_start.get("process"), end_proc)
    s_disk, e_disk = load_start.get("disk"), load_end.get("disk")
    d_start = s_disk["bytes"] if s_disk else None
    d_end = e_disk["bytes"] if e_disk else None
    d_delta = (d_end - d_start) if (d_start is not None and d_end is not None) else None

    wa_wchar, wa_data = None, None
    if io_delta is not None:
        if io_delta["wchar"] > 0: wa_wchar = round(io_delta["write_bytes"] / io_delta["wchar"], 4)
        if d_delta is not None and d_delta > 0: wa_data = round(io_delta["write_bytes"] / d_delta, 4)

    comp_load = None
    if load_end.get("compactor") is not None:
        c_end, c_start = load_end["compactor"], load_start.get("compactor")
        c_peak = _max_opt(_max_opt(peak_state.get("peak_compactor_vm_rss_kb"), c_end["vm_rss_kb"]),
                          c_start["vm_rss_kb"] if c_start else None)
        comp_load = {
            "cpu_pct": load_comp_cpu, "peak_cpu_pct": peak_state.get("peak_compactor_cpu_pct"),
            "peak_vm_rss_kb": c_peak, "end_vm_rss_kb": c_end["vm_rss_kb"],
            "io_delta": calc_io_delta(c_start, c_end),
        }

    settle_obj = None
    if settle_end:
        settle_dur = round(max(0.0, settle_end["monotonic_s"] - load_end["monotonic_s"]), 3)
        s_proc = settle_end.get("process")
        s_rss = s_proc["vm_rss_kb"] if s_proc else None
        drop_kb = (peak_rss - s_rss) if (peak_rss is not None and s_rss is not None) else None
        drop_pct = round((drop_kb / peak_rss) * 100.0, 2) if (drop_kb is not None and peak_rss and peak_rss > 0) else None
        retained = (s_rss - idle_rss) if (s_rss is not None and idle_rss is not None) else None
        post_host_cpu, post_proc_cpu, post_comp_cpu = None, None, None
        if settle_win_start and settle_end["monotonic_s"] > settle_win_start["monotonic_s"]:
            post_host_cpu, post_proc_cpu = calc_cpu_pct(settle_win_start, settle_end, "process")
            _, post_comp_cpu = calc_cpu_pct(settle_win_start, settle_end, "compactor")
        s_comp = settle_end.get("compactor")
        settle_obj = {
            "duration_s": settle_dur, "settled_vm_rss_kb": s_rss,
            "settled_vm_size_kb": s_proc["vm_size_kb"] if s_proc else None,
            "rss_drop_from_peak_kb": drop_kb, "rss_drop_from_peak_pct": drop_pct,
            "rss_retained_above_idle_kb": retained,
            "post_idle_proc_cpu_pct": post_proc_cpu, "post_idle_host_cpu_pct": post_host_cpu,
            "compactor_settled_vm_rss_kb": s_comp["vm_rss_kb"] if s_comp else None,
            "compactor_post_idle_cpu_pct": post_comp_cpu,
        }

    return {
        "target": alias, "errors": node_errors,
        "idle": {
            "duration_s": idle_dur, "host_cpu_pct": idle_host_cpu, "proc_cpu_pct": idle_proc_cpu,
            "vm_rss_kb": idle_rss, "vm_size_kb": idle_vsize,
            "compactor_cpu_pct": idle_comp_cpu, "compactor_vm_rss_kb": idle_comp["vm_rss_kb"] if idle_comp else None,
        },
        "load": {
            "duration_s": load_dur, "sample_count": peak_state.get("sample_count", 0),
            "host_cpu_pct": load_host_cpu, "peak_host_cpu_pct": peak_state.get("peak_host_cpu_pct"),
            "proc_cpu_pct": load_proc_cpu, "peak_proc_cpu_pct": peak_state.get("peak_proc_cpu_pct"),
            "start_vm_rss_kb": start_rss, "peak_vm_rss_kb": peak_rss, "end_vm_rss_kb": end_rss,
            "rss_growth_kb": rss_growth, "peak_rss_growth_kb": peak_growth, "io_delta": io_delta,
            "data_dir_bytes_start": d_start, "data_dir_bytes_end": d_end, "data_dir_bytes_delta": d_delta,
            "write_amp_vs_wchar": wa_wchar, "write_amp_vs_data_delta": wa_data,
            "net_delta": calc_net_delta(load_start.get("network"), load_end.get("network")),
            "compactor": comp_load,
        },
        "settle": settle_obj,
    }


def build_cluster_summary(nodes_map: dict) -> dict:
    valid = [n for n in nodes_map.values() if "load" in n]
    _vals = lambda fn: [v for v in (fn(n) for n in valid) if v is not None]
    _sum = lambda fn: (lambda xs: sum(xs) if xs else None)(_vals(fn))
    _avg = lambda fn: (lambda xs: round(sum(xs) / len(xs), 2) if xs else None)(_vals(fn))
    _max = lambda fn: (lambda xs: max(xs) if xs else None)(_vals(fn))
    return {
        "node_count": len(valid), "nodes": list(nodes_map.keys()),
        "idle_vm_rss_kb_sum": _sum(lambda n: n["idle"]["vm_rss_kb"]),
        "peak_vm_rss_kb_sum": _sum(lambda n: n["load"]["peak_vm_rss_kb"]),
        "settled_vm_rss_kb_sum": _sum(lambda n: (n.get("settle") or {}).get("settled_vm_rss_kb")),
        "io_read_bytes_delta_sum": _sum(lambda n: (n["load"].get("io_delta") or {}).get("read_bytes")),
        "io_write_bytes_delta_sum": _sum(lambda n: (n["load"].get("io_delta") or {}).get("write_bytes")),
        "io_wchar_delta_sum": _sum(lambda n: (n["load"].get("io_delta") or {}).get("wchar")),
        "io_rchar_delta_sum": _sum(lambda n: (n["load"].get("io_delta") or {}).get("rchar")),
        "data_dir_bytes_delta_sum": _sum(lambda n: n["load"]["data_dir_bytes_delta"]),
        "net_rx_bytes_delta_sum": _sum(lambda n: (n["load"].get("net_delta") or {}).get("rx_bytes")),
        "net_tx_bytes_delta_sum": _sum(lambda n: (n["load"].get("net_delta") or {}).get("tx_bytes")),
        "avg_load_proc_cpu_pct": _avg(lambda n: n["load"]["proc_cpu_pct"]),
        "max_peak_proc_cpu_pct": _max(lambda n: n["load"]["peak_proc_cpu_pct"]),
        "avg_load_host_cpu_pct": _avg(lambda n: n["load"]["host_cpu_pct"]),
    }

def cmd_measure(args, cmd_override: list[str] | None) -> int:
    cmd_argv = list(cmd_override) if cmd_override is not None else list(args.cmd)
    if cmd_argv and cmd_argv[0] == "--":
        cmd_argv = cmd_argv[1:]
    if not cmd_argv:
        sys.stderr.write("5dim_probe.sh: measure requires a command after --\n")
        return 2

    targets: list[tuple[str, str]] = []
    if args.local or not args.hosts:
        targets.append((sanitize_target_alias(args.host_alias or "local"), "local"))
    else:
        for h in (x.strip() for x in args.hosts.split(",") if x.strip()):
            if h == "local":
                targets.append((sanitize_target_alias(args.host_alias or "local"), "local"))
            else:
                raw_t = h if h.startswith("ssh:") else f"ssh:{h}"
                targets.append((sanitize_target_alias(raw_t), raw_t))
    if not targets:
        sys.stderr.write("5dim_probe.sh: no valid targets specified\n")
        return 2

    common_kw = {
        "proc": args.proc, "pid": args.pid, "compactor_proc": args.compactor_proc,
        "data_dir": args.data_dir, "iface": args.iface,
        "proc_root": args.proc_root, "sys_net_root": args.sys_net_root, "clk_tck": args.clk_tck,
    }
    started_iso = utc_iso()
    all_errors: dict[str, list[str]] = {a: [] for a, _ in targets}

    # Phase 1: Idle baseline
    idle_start, errs = poll_targets(targets, common_kw, light=False)
    for a, e in errs.items(): all_errors[a].append(f"idle_start: {e}")
    if args.idle_sec > 0:
        time.sleep(args.idle_sec)
        idle_end, errs = poll_targets(targets, common_kw, light=False)
        for a, e in errs.items(): all_errors[a].append(f"idle_end: {e}")
    else:
        idle_end = idle_start
    load_start = idle_end

    # Phase 2: Load + background peak sampler
    peak_state: dict[str, dict] = {}
    prev_snaps: dict[str, dict] = {}
    for alias, snap in load_start.items():
        prev_snaps[alias] = snap
        p, c = snap.get("process"), snap.get("compactor")
        peak_state[alias] = {
            "sample_count": 0,
            "peak_vm_rss_kb": p["vm_rss_kb"] if p else None,
            "peak_proc_cpu_pct": None, "peak_host_cpu_pct": None,
            "peak_compactor_vm_rss_kb": c["vm_rss_kb"] if c else None,
            "peak_compactor_cpu_pct": None,
        }

    def _fold_sample(alias: str, snap: dict) -> None:
        st = peak_state.setdefault(alias, {"sample_count": 0})
        st["sample_count"] = st.get("sample_count", 0) + 1
        if snap.get("process") is not None:
            st["peak_vm_rss_kb"] = _max_opt(st.get("peak_vm_rss_kb"), snap["process"]["vm_rss_kb"])
        if snap.get("compactor") is not None:
            st["peak_compactor_vm_rss_kb"] = _max_opt(st.get("peak_compactor_vm_rss_kb"), snap["compactor"]["vm_rss_kb"])
        prev = prev_snaps.get(alias)
        if prev is not None and snap["monotonic_s"] > prev["monotonic_s"]:
            h_cpu, p_cpu = calc_cpu_pct(prev, snap, "process")
            _, c_cpu = calc_cpu_pct(prev, snap, "compactor")
            st["peak_host_cpu_pct"] = _max_opt(st.get("peak_host_cpu_pct"), h_cpu)
            st["peak_proc_cpu_pct"] = _max_opt(st.get("peak_proc_cpu_pct"), p_cpu)
            st["peak_compactor_cpu_pct"] = _max_opt(st.get("peak_compactor_cpu_pct"), c_cpu)
        prev_snaps[alias] = snap

    stop_event = threading.Event()
    interval_s = max(0.05, args.sample_ms / 1000.0)
    def _sampler_loop() -> None:
        while not stop_event.wait(interval_s):
            snaps, _ = poll_targets(targets, common_kw, light=True)
            for a, s in snaps.items():
                _fold_sample(a, s)

    sampler_thread = threading.Thread(target=_sampler_loop, daemon=True)
    sampler_thread.start()
    cmd_t0, cmd_rc = time.monotonic(), 1
    try:
        stdout_dest = None if args.out else sys.stderr
        cmd_rc = int(subprocess.run(cmd_argv, stdout=stdout_dest, check=False).returncode)
    finally:
        stop_event.set()
        sampler_thread.join(timeout=5.0)
    cmd_dur = round(max(0.0, time.monotonic() - cmd_t0), 3)

    load_end, errs = poll_targets(targets, common_kw, light=False)
    for a, e in errs.items(): all_errors[a].append(f"load_end: {e}")
    for a, s in load_end.items(): _fold_sample(a, s)

    # Phase 3: Post-load settle
    settle_win_start = load_end
    if args.settle_sec > 0:
        if args.settle_sec >= 10.0:
            time.sleep(args.settle_sec - 5.0)
            settle_win_start, errs = poll_targets(targets, common_kw, light=True)
            for a, e in errs.items(): all_errors[a].append(f"settle_win: {e}")
            time.sleep(5.0)
        else:
            time.sleep(args.settle_sec)
        settle_end, errs = poll_targets(targets, common_kw, light=False)
        for a, e in errs.items(): all_errors[a].append(f"settle_end: {e}")
    else:
        settle_end = load_end

    nodes_map = {
        alias: build_node_report(
            alias=alias, node_errors=all_errors[alias],
            idle_start=idle_start.get(alias), idle_end=idle_end.get(alias),
            load_start=load_start.get(alias), load_end=load_end.get(alias),
            peak_state=peak_state.get(alias, {}),
            settle_win_start=settle_win_start.get(alias), settle_end=settle_end.get(alias),
        )
        for alias, _ in targets
    }
    report = {
        "schema_version": 1, "mode": "measure",
        "started_iso": started_iso, "finished_iso": utc_iso(),
        "config": {
            "hosts": [a for a, _ in targets], "proc": args.proc, "pid": args.pid,
            "compactor_proc": args.compactor_proc, "data_dir": args.data_dir, "iface": args.iface,
            "idle_sec": args.idle_sec, "settle_sec": args.settle_sec, "sample_ms": args.sample_ms,
        },
        "command": {"argv": cmd_argv, "cmd_rc": cmd_rc, "duration_s": cmd_dur},
        "nodes": nodes_map,
        "cluster_summary": build_cluster_summary(nodes_map),
    }
    write_json_output(report, args.out)
    if cmd_rc != 0:
        return cmd_rc
    return 1 if all("load" not in n for n in nodes_map.values()) else 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="5dim_probe.sh",
        description="5-dimensional resource probe (CPU, Memory RSS/settle, Disk IO/size, Network).",
    )
    sub = parser.add_subparsers(dest="subcmd", required=True)
    def add_common(p: argparse.ArgumentParser) -> None:
        p.add_argument("--proc", default=None, help="Process name to probe")
        p.add_argument("--pid", type=int, default=None, help="Explicit PID to probe")
        p.add_argument("--compactor-proc", default=None, help="Optional compactor process name")
        p.add_argument("--data-dir", default=None, help="Data directory for du -sb measurement")
        p.add_argument("--iface", default=None, help="Network interface name (or comma-separated)")
        p.add_argument("--proc-root", default="/proc", help="Procfs root directory (default /proc)")
        p.add_argument("--sys-net-root", "--net-root", dest="sys_net_root", default="/sys/class/net",
                       help="Sysfs net directory (default /sys/class/net)")
        p.add_argument("--clk-tck", type=int, default=None, help="Override CLK_TCK for testing")
        p.add_argument("--out", default=None, help="Output JSON file path (default stdout)")
    p_snap = sub.add_parser("snapshot", help="Capture an instant 5-dim snapshot JSON")
    p_snap.add_argument("--target", default="local", help="Target: local or ssh:<host>")
    add_common(p_snap)
    p_meas = sub.add_parser("measure", help="Run idle/load/settle probe around a command")
    p_meas.add_argument("--hosts", default=None, help="Comma-separated hosts (e.g. c1,c2,c3,n1)")
    p_meas.add_argument("--local", action="store_true", help="Probe localhost only")
    p_meas.add_argument("--host-alias", default=None, help="Logical alias for local host (e.g. pj)")
    p_meas.add_argument("--idle-sec", type=float, default=30.0, help="Phase 1 idle seconds (default 30)")
    p_meas.add_argument("--settle-sec", type=float, default=60.0, help="Phase 3 settle seconds (default 60)")
    p_meas.add_argument("--sample-ms", type=int, default=1000, help="Load polling interval ms (default 1000)")
    add_common(p_meas)
    p_meas.add_argument("cmd", nargs=argparse.REMAINDER, help="Command after --")
    return parser


def main() -> int:
    raw_argv = sys.argv[1:]
    cmd_override = None
    if raw_argv and raw_argv[0] == "measure" and "--" in raw_argv:
        idx = raw_argv.index("--")
        cmd_override, raw_argv = raw_argv[idx + 1 :], raw_argv[:idx]
    parser = build_parser()
    args = parser.parse_args(raw_argv)
    if args.subcmd == "snapshot": return cmd_snapshot(args)
    if args.subcmd == "measure": return cmd_measure(args, cmd_override)
    parser.print_help(); return 2


if __name__ == "__main__":
    sys.exit(main())
PY
)

exec python3 -c "$PROBE_PY" "$@"
