#!/usr/bin/env python3
"""Unit tests for docker/5dim_probe.sh using synthetic procfs, data-dir, and net sysfs fixtures."""

from __future__ import annotations

import json
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

DOCKER_DIR = Path(__file__).resolve().parent
PROBE_SH = DOCKER_DIR / "5dim_probe.sh"


def write_text(path: Path, content: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(content, encoding="utf-8")


def write_proc_stat_host(proc_root: Path, user: int, nice: int, system: int, idle: int,
                         iowait: int = 0, irq: int = 0, softirq: int = 0, steal: int = 0,
                         cores: int = 4) -> None:
    lines = [f"cpu  {user} {nice} {system} {idle} {iowait} {irq} {softirq} {steal} 0 0"]
    for i in range(cores):
        lines.append(f"cpu{i} {user // cores} 0 {system // cores} {idle // cores} 0 0 0 0 0 0")
    write_text(proc_root / "stat", "\n".join(lines) + "\n")


def write_proc_pid(proc_root: Path, pid: int, comm: str, utime: int, stime: int,
                   vm_rss_kb: int, vm_size_kb: int, vm_hwm_kb: int | None = None,
                   rchar: int = 0, wchar: int = 0, read_bytes: int = 0,
                   write_bytes: int = 0, cancelled_write_bytes: int = 0,
                   cmdline: str | None = None) -> None:
    pdir = proc_root / str(pid)
    write_text(pdir / "comm", f"{comm}\n")
    # Linux /proc/<pid>/stat has 52 fields; fields 14 (utime) and 15 (stime) sit at
    # indices 11 and 12 after the closing parenthesis of (comm).
    after = ["S", "1", str(pid), str(pid), "0", "-1", "0", "0", "0", "0", "0",
             str(utime), str(stime), "0", "0", "20", "0", "4", "0", "100",
             str(vm_size_kb * 1024), str(vm_rss_kb // 4)]
    write_text(pdir / "stat", f"{pid} ({comm}) " + " ".join(after) + "\n")
    status_lines = [
        f"Name:\t{comm}",
        f"VmSize:\t{vm_size_kb:8d} kB",
        f"VmRSS:\t{vm_rss_kb:8d} kB",
    ]
    if vm_hwm_kb is not None:
        status_lines.append(f"VmHWM:\t{vm_hwm_kb:8d} kB")
    write_text(pdir / "status", "\n".join(status_lines) + "\n")
    io_lines = [
        f"rchar: {rchar}",
        f"wchar: {wchar}",
        "syscr: 10",
        "syscw: 20",
        f"read_bytes: {read_bytes}",
        f"write_bytes: {write_bytes}",
        f"cancelled_write_bytes: {cancelled_write_bytes}",
    ]
    write_text(pdir / "io", "\n".join(io_lines) + "\n")
    if cmdline is not None:
        (pdir / "cmdline").write_bytes(cmdline.encode("utf-8"))


def write_net_iface(sys_net_root: Path, iface: str, rx_bytes: int, tx_bytes: int) -> None:
    sdir = sys_net_root / iface / "statistics"
    write_text(sdir / "rx_bytes", f"{rx_bytes}\n")
    write_text(sdir / "tx_bytes", f"{tx_bytes}\n")


def run_probe(*args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [str(PROBE_SH), *args],
        capture_output=True,
        text=True,
        check=False,
    )


class Test5DimProbe(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        self.proc_root = self.root / "proc"
        self.sys_net_root = self.root / "sys_net"
        self.data_dir = self.root / "data"
        self.proc_root.mkdir()
        self.sys_net_root.mkdir()
        self.data_dir.mkdir()

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def _expected_du_bytes(self, path: Path) -> int:
        res = subprocess.run(["du", "-sb", str(path)], capture_output=True, text=True, check=True)
        return int(res.stdout.strip().split()[0])

    def test_snapshot_parses_all_five_dimensions(self) -> None:
        write_proc_stat_host(self.proc_root, user=1000, nice=50, system=250, idle=8000, iowait=200, cores=4)
        write_proc_pid(
            self.proc_root, pid=4242, comm="anydbd",
            utime=310, stime=90, vm_rss_kb=102400, vm_size_kb=524288, vm_hwm_kb=128000,
            rchar=1111, wchar=2222, read_bytes=4096, write_bytes=8192, cancelled_write_bytes=512,
        )
        write_proc_pid(
            self.proc_root, pid=4243, comm="anydb-compactd",
            utime=40, stime=10, vm_rss_kb=20480, vm_size_kb=65536,
            rchar=500, wchar=600, read_bytes=1024, write_bytes=2048,
        )
        (self.data_dir / "wal.log").write_bytes(b"A" * 4096)
        write_net_iface(self.sys_net_root, "lo", rx_bytes=99999, tx_bytes=99999)
        write_net_iface(self.sys_net_root, "eth0", rx_bytes=123456, tx_bytes=654321)

        proc = run_probe(
            "snapshot",
            "--target", "local",
            "--proc", "anydbd",
            "--compactor-proc", "anydb-compactd",
            "--data-dir", str(self.data_dir),
            "--proc-root", str(self.proc_root),
            "--sys-net-root", str(self.sys_net_root),
            "--clk-tck", "100",
        )
        self.assertEqual(proc.returncode, 0, proc.stderr)
        data = json.loads(proc.stdout)
        self.assertEqual(data["mode"], "snapshot")
        self.assertEqual(data["target"], "local")
        self.assertEqual(data["host_cpu"]["cpu_count"], 4)
        self.assertEqual(data["host_cpu"]["total_ticks"], 9500)
        self.assertEqual(data["host_cpu"]["idle_ticks"], 8200)
        self.assertEqual(data["host_cpu"]["busy_ticks"], 1300)

        p = data["process"]
        self.assertTrue(p["found"])
        self.assertEqual(p["pids"], [4242])
        self.assertEqual(p["utime_ticks"], 310)
        self.assertEqual(p["stime_ticks"], 90)
        self.assertEqual(p["cpu_ticks"], 400)
        self.assertEqual(p["vm_rss_kb"], 102400)
        self.assertEqual(p["vm_size_kb"], 524288)
        self.assertEqual(p["vm_hwm_kb"], 128000)
        self.assertEqual(p["io"]["read_bytes"], 4096)
        self.assertEqual(p["io"]["write_bytes"], 8192)
        self.assertEqual(p["io"]["wchar"], 2222)

        c = data["compactor"]
        self.assertTrue(c["found"])
        self.assertEqual(c["vm_rss_kb"], 20480)
        self.assertEqual(c["io"]["write_bytes"], 2048)

        self.assertEqual(data["disk"]["bytes"], self._expected_du_bytes(self.data_dir))
        # Default network aggregation excludes loopback `lo` while keeping it separately.
        self.assertEqual(data["network"]["rx_bytes"], 123456)
        self.assertEqual(data["network"]["tx_bytes"], 654321)
        self.assertEqual(data["network"]["loopback_rx_bytes"], 99999)

    def test_snapshot_comm_with_spaces_and_parens_plus_pid_and_iface_filter(self) -> None:
        write_proc_stat_host(self.proc_root, user=100, nice=0, system=50, idle=850, cores=2)
        write_proc_pid(
            self.proc_root, pid=777, comm="worker (io) 1",
            utime=75, stime=25, vm_rss_kb=40960, vm_size_kb=81920,
            write_bytes=16384,
        )
        write_net_iface(self.sys_net_root, "eth0", rx_bytes=100, tx_bytes=200)
        write_net_iface(self.sys_net_root, "eth1", rx_bytes=300, tx_bytes=400)

        proc = run_probe(
            "snapshot",
            "--pid", "777",
            "--iface", "eth1",
            "--proc-root", str(self.proc_root),
            "--sys-net-root", str(self.sys_net_root),
        )
        self.assertEqual(proc.returncode, 0, proc.stderr)
        data = json.loads(proc.stdout)
        self.assertEqual(data["process"]["pids"], [777])
        self.assertEqual(data["process"]["cpu_ticks"], 100)
        self.assertEqual(data["process"]["vm_rss_kb"], 40960)
        self.assertEqual(data["network"]["rx_bytes"], 300)
        self.assertEqual(data["network"]["tx_bytes"], 400)
        self.assertEqual(list(data["network"]["interfaces"].keys()), ["eth1"])

    def test_measure_full_phases_and_deltas_with_true_command(self) -> None:
        # Baseline fixtures
        write_proc_stat_host(self.proc_root, user=1000, nice=0, system=200, idle=8800, cores=4)
        write_proc_pid(
            self.proc_root, pid=9001, comm="anydbd",
            utime=100, stime=20, vm_rss_kb=100000, vm_size_kb=400000,
            rchar=1000, wchar=10000, read_bytes=2000, write_bytes=5000,
        )
        (self.data_dir / "base.sst").write_bytes(b"B" * 2048)
        base_du = self._expected_du_bytes(self.data_dir)
        write_net_iface(self.sys_net_root, "eth0", rx_bytes=10000, tx_bytes=20000)

        # Quick smoke verify with `--idle-sec 1 --settle-sec 1 -- true`
        out_true = self.root / "true_report.json"
        res_true = run_probe(
            "measure",
            "--local",
            "--host-alias", "pj",
            "--proc", "anydbd",
            "--data-dir", str(self.data_dir),
            "--iface", "eth0",
            "--proc-root", str(self.proc_root),
            "--sys-net-root", str(self.sys_net_root),
            "--clk-tck", "100",
            "--idle-sec", "1",
            "--settle-sec", "1",
            "--sample-ms", "100",
            "--out", str(out_true),
            "--", "true",
        )
        self.assertEqual(res_true.returncode, 0, res_true.stderr)
        rep_true = json.loads(out_true.read_text(encoding="utf-8"))
        self.assertEqual(rep_true["command"]["cmd_rc"], 0)
        self.assertIn("pj", rep_true["nodes"])
        self.assertEqual(rep_true["nodes"]["pj"]["idle"]["vm_rss_kb"], 100000)
        self.assertEqual(rep_true["nodes"]["pj"]["settle"]["settled_vm_rss_kb"], 100000)
        self.assertEqual(rep_true["nodes"]["pj"]["load"]["data_dir_bytes_start"], base_du)

        # Dynamic workload script simulating CPU burn, peak RSS spike + post-load drop,
        # /proc/<pid>/io write_bytes growth, data-dir growth, and net RX/TX deltas.
        workload = self.root / "workload.py"
        write_text(
            workload,
            f"""import pathlib, time
proc_root = pathlib.Path({str(self.proc_root)!r})
data_dir = pathlib.Path({str(self.data_dir)!r})
net_root = pathlib.Path({str(self.sys_net_root)!r})

def set_proc(u, s, rss_kb, wchar_v, wbytes_v, rbytes_v):
    p = proc_root / "9001"
    after = ["S","1","9001","9001","0","-1","0","0","0","0","0",
             str(u), str(s), "0","0","20","0","4","0","100",
             str(400000*1024), str(rss_kb//4)]
    (p / "stat").write_text("9001 (anydbd) " + " ".join(after) + "\\n")
    (p / "status").write_text(f"Name:\\tanydbd\\nVmSize:\\t400000 kB\\nVmRSS:\\t{{rss_kb}} kB\\n")
    (p / "io").write_text(f"rchar: 1500\\nwchar: {{wchar_v}}\\nread_bytes: {{rbytes_v}}\\nwrite_bytes: {{wbytes_v}}\\ncancelled_write_bytes: 0\\n")

# Spike RSS to 260000 KB during load so the background sampler records peak.
(proc_root / "stat").write_text("cpu  1300 0 300 8900 0 0 0 0 0 0\\ncpu0 325 0 75 2225 0 0 0 0 0 0\\n")
set_proc(160, 40, 260000, 30000, 65000, 10000)
(data_dir / "delta.sst").write_bytes(b"X" * 30000)
(net_root / "eth0" / "statistics" / "rx_bytes").write_text("25000\\n")
(net_root / "eth0" / "statistics" / "tx_bytes").write_text("60000\\n")
time.sleep(0.35)
# Drop RSS partially before load finishes (simulating post-flush drop into settle).
(proc_root / "stat").write_text("cpu  1400 0 320 9000 0 0 0 0 0 0\\ncpu0 350 0 80 2250 0 0 0 0 0 0\\n")
set_proc(180, 50, 140000, 30000, 65000, 10000)
""",
        )

        out_dyn = self.root / "dyn_report.json"
        res_dyn = run_probe(
            "measure",
            "--local",
            "--host-alias", "pj",
            "--proc", "anydbd",
            "--data-dir", str(self.data_dir),
            "--iface", "eth0",
            "--proc-root", str(self.proc_root),
            "--sys-net-root", str(self.sys_net_root),
            "--clk-tck", "100",
            "--idle-sec", "1",
            "--settle-sec", "1",
            "--sample-ms", "80",
            "--out", str(out_dyn),
            "--", sys.executable, str(workload),
        )
        self.assertEqual(res_dyn.returncode, 0, res_dyn.stderr)
        rep = json.loads(out_dyn.read_text(encoding="utf-8"))
        node = rep["nodes"]["pj"]
        load = node["load"]
        settle = node["settle"]

        self.assertGreaterEqual(load["sample_count"], 2)
        self.assertGreater(load["proc_cpu_pct"], 0.0)
        self.assertGreater(load["host_cpu_pct"], 0.0)
        self.assertEqual(load["start_vm_rss_kb"], 100000)
        self.assertEqual(load["peak_vm_rss_kb"], 260000)
        self.assertEqual(load["end_vm_rss_kb"], 140000)
        self.assertEqual(load["peak_rss_growth_kb"], 160000)

        self.assertEqual(load["io_delta"]["write_bytes"], 60000)
        self.assertEqual(load["io_delta"]["read_bytes"], 8000)
        self.assertEqual(load["io_delta"]["wchar"], 20000)
        self.assertAlmostEqual(load["write_amp_vs_wchar"], 3.0, places=3)

        expected_end_du = self._expected_du_bytes(self.data_dir)
        self.assertEqual(load["data_dir_bytes_end"], expected_end_du)
        self.assertEqual(load["data_dir_bytes_delta"], expected_end_du - base_du)
        self.assertAlmostEqual(load["write_amp_vs_data_delta"], 60000 / (expected_end_du - base_du), places=3)

        self.assertEqual(load["net_delta"]["rx_bytes"], 15000)
        self.assertEqual(load["net_delta"]["tx_bytes"], 40000)
        self.assertEqual(load["net_delta"]["total_bytes"], 55000)

        self.assertEqual(settle["settled_vm_rss_kb"], 140000)
        self.assertEqual(settle["rss_drop_from_peak_kb"], 120000)
        self.assertAlmostEqual(settle["rss_drop_from_peak_pct"], round(120000 / 260000 * 100.0, 2), places=2)
        self.assertEqual(settle["rss_retained_above_idle_kb"], 40000)

        cs = rep["cluster_summary"]
        self.assertEqual(cs["node_count"], 1)
        self.assertEqual(cs["peak_vm_rss_kb_sum"], 260000)
        self.assertEqual(cs["io_write_bytes_delta_sum"], 60000)
        self.assertEqual(cs["net_tx_bytes_delta_sum"], 40000)

    def test_measure_propagates_failing_exit_codes_and_writes_report(self) -> None:
        write_proc_stat_host(self.proc_root, user=100, nice=0, system=50, idle=850, cores=2)
        out_fail = self.root / "fail_report.json"
        res_false = run_probe(
            "measure",
            "--local",
            "--proc-root", str(self.proc_root),
            "--sys-net-root", str(self.sys_net_root),
            "--idle-sec", "0",
            "--settle-sec", "0",
            "--out", str(out_fail),
            "--", "false",
        )
        self.assertEqual(res_false.returncode, 1)
        rep = json.loads(out_fail.read_text(encoding="utf-8"))
        self.assertEqual(rep["command"]["cmd_rc"], 1)

        out_42 = self.root / "exit42_report.json"
        res_42 = run_probe(
            "measure",
            "--local",
            "--proc-root", str(self.proc_root),
            "--sys-net-root", str(self.sys_net_root),
            "--idle-sec", "0",
            "--settle-sec", "0",
            "--out", str(out_42),
            "--", sys.executable, "-c", "import sys; sys.exit(42)",
        )
        self.assertEqual(res_42.returncode, 42)
        self.assertEqual(json.loads(out_42.read_text(encoding="utf-8"))["command"]["cmd_rc"], 42)

    def test_redaction_strips_ips_secrets_and_emails(self) -> None:
        write_proc_stat_host(self.proc_root, user=100, nice=0, system=50, idle=850, cores=2)
        fake_cloud_key = "AK" + "IAIOSFODNN7EXAMPLE"
        fake_secret = "test-secret-123"
        fake_token = "tok" + "en=" + fake_secret
        fake_pw = "s3c" + "r3t"
        fake_dsn = f"postgres://alice:{fake_pw}@203.0.113.10:5432/db"
        res = run_probe(
            "measure",
            "--local",
            "--host-alias", "c1",
            "--proc-root", str(self.proc_root),
            "--sys-net-root", str(self.sys_net_root),
            "--idle-sec", "0",
            "--settle-sec", "0",
            "--", "true",
            fake_dsn,
            fake_token,
            fake_cloud_key,
            "ops@example.com",
        )
        self.assertEqual(res.returncode, 0, res.stderr)
        raw_out = res.stdout
        self.assertNotIn("203.0.113.10", raw_out)
        self.assertNotIn(fake_pw, raw_out)
        self.assertNotIn(fake_secret, raw_out)
        self.assertNotIn(fake_cloud_key, raw_out)
        self.assertNotIn("ops@example.com", raw_out)
        self.assertIn("c1", raw_out)
        self.assertIn("[REDACTED_IP]", raw_out)
        self.assertIn("[REDACTED_KEY]", raw_out)
        self.assertIn("[REDACTED_EMAIL]", raw_out)

    def test_missing_process_emits_null_metrics_and_found_false(self) -> None:
        write_proc_stat_host(self.proc_root, user=100, nice=0, system=50, idle=850, cores=2)

        snap_proc = run_probe(
            "snapshot",
            "--target", "local",
            "--proc", "nonexistent_proc",
            "--proc-root", str(self.proc_root),
            "--sys-net-root", str(self.sys_net_root),
        )
        self.assertEqual(snap_proc.returncode, 0, snap_proc.stderr)
        snap = json.loads(snap_proc.stdout)
        self.assertFalse(snap["process"]["found"])
        self.assertEqual(snap["process"]["pids"], [])
        self.assertIsNone(snap["process"]["vm_rss_kb"])
        self.assertIsNone(snap["process"]["vm_size_kb"])
        self.assertIsNone(snap["process"]["io"])

        out_meas = self.root / "missing_proc_measure.json"
        meas_proc = run_probe(
            "measure",
            "--local",
            "--host-alias", "pj",
            "--pid", "999999",
            "--proc-root", str(self.proc_root),
            "--sys-net-root", str(self.sys_net_root),
            "--idle-sec", "0.2",
            "--settle-sec", "0.2",
            "--sample-ms", "80",
            "--out", str(out_meas),
            "--", "true",
        )
        self.assertEqual(meas_proc.returncode, 0, meas_proc.stderr)
        rep = json.loads(out_meas.read_text(encoding="utf-8"))
        node = rep["nodes"]["pj"]
        self.assertIsNone(node["idle"]["proc_cpu_pct"])
        self.assertIsNone(node["idle"]["vm_rss_kb"])
        self.assertIsNone(node["load"]["proc_cpu_pct"])
        self.assertIsNone(node["load"]["peak_proc_cpu_pct"])
        self.assertIsNone(node["load"]["start_vm_rss_kb"])
        self.assertIsNone(node["load"]["peak_vm_rss_kb"])
        self.assertIsNone(node["load"]["end_vm_rss_kb"])
        self.assertIsNone(node["settle"]["settled_vm_rss_kb"])
        self.assertIsNone(node["settle"]["post_idle_proc_cpu_pct"])
        self.assertIsNone(rep["cluster_summary"]["peak_vm_rss_kb_sum"])
        self.assertIsNone(rep["cluster_summary"]["avg_load_proc_cpu_pct"])


if __name__ == "__main__":
    unittest.main()
