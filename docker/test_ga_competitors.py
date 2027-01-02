#!/usr/bin/env python3
"""Unit tests for GA competitor Compose templates, ga_competitor_ctl.sh, and sanitize_baseline.py."""

from __future__ import annotations

import json
import os
import re
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

DOCKER_DIR = Path(__file__).resolve().parent
BENCH_DIR = DOCKER_DIR.parent
COMPOSE_GA = DOCKER_DIR / "docker-compose.ga.yml"
COMPOSE_VALKEY = DOCKER_DIR / "docker-compose.valkey.yml"
COMPOSE_VALKEY_LINUX = DOCKER_DIR / "docker-compose.valkey.linux.yml"
TIKV_TOML = DOCKER_DIR / "conf" / "ga" / "tikv.toml"
CTL_SH = DOCKER_DIR / "ga_competitor_ctl.sh"
SANITIZE_PY = DOCKER_DIR / "sanitize_baseline.py"
LEGACY_COMPETITOR_DIR = BENCH_DIR / "baseline" / "competitors" / "pg18_tidb"


def _strip_yaml_comment(line: str) -> str:
    in_sq = False
    in_dq = False
    for idx, ch in enumerate(line):
        if ch == "'" and not in_dq:
            in_sq = not in_sq
        elif ch == '"' and not in_sq:
            in_dq = not in_dq
        elif ch == "#" and not in_sq and not in_dq:
            if idx == 0 or line[idx - 1].isspace():
                return line[:idx].rstrip()
    return line.rstrip()


def _parse_yaml_scalar(raw: str):
    val = raw.strip()
    if val in ("[]", "!reset []"):
        return []
    if val == "{}":
        return {}
    if val.startswith("!reset "):
        val = val[len("!reset "):].strip()
    if len(val) >= 2 and ((val[0] == "'" and val[-1] == "'") or (val[0] == '"' and val[-1] == '"')):
        return val[1:-1]
    if val.startswith("[") and val.endswith("]"):
        inner = val[1:-1].strip()
        if not inner:
            return []
        return [_parse_yaml_scalar(part) for part in inner.split(",")]
    return val


def parse_simple_yaml(text: str) -> dict:
    """Parse a clean indentation-based Docker Compose YAML subset using stdlib only."""
    tokens: list[tuple[int, str]] = []
    for raw_line in text.splitlines():
        cleaned = _strip_yaml_comment(raw_line)
        if not cleaned.strip():
            continue
        indent = len(cleaned) - len(cleaned.lstrip(" "))
        tokens.append((indent, cleaned.strip()))

    def parse_block(idx: int, min_indent: int):
        if idx >= len(tokens):
            return {}, idx
        if tokens[idx][1].startswith("- "):
            items = []
            list_indent = tokens[idx][0]
            while idx < len(tokens) and tokens[idx][0] == list_indent and tokens[idx][1].startswith("- "):
                body = tokens[idx][1][2:].strip()
                idx += 1
                if body:
                    items.append(_parse_yaml_scalar(body))
                else:
                    sub, idx = parse_block(idx, list_indent + 1)
                    items.append(sub)
            return items, idx

        mapping = {}
        map_indent = tokens[idx][0]
        while idx < len(tokens) and tokens[idx][0] == map_indent and not tokens[idx][1].startswith("- "):
            line = tokens[idx][1]
            if ":" not in line:
                raise ValueError(f"unexpected YAML line: {line}")
            key, rest = line.split(":", 1)
            key = key.strip()
            rest = rest.strip()
            idx += 1
            if rest:
                mapping[key] = _parse_yaml_scalar(rest)
            elif idx < len(tokens) and tokens[idx][0] > map_indent:
                sub, idx = parse_block(idx, map_indent + 1)
                mapping[key] = sub
            else:
                mapping[key] = {}
        return mapping, idx

    parsed, _ = parse_block(0, 0)
    return parsed


class TestComposeTemplates(unittest.TestCase):
    def test_valkey_and_linux_compose_include_symmetric_redis(self) -> None:
        base = parse_simple_yaml(COMPOSE_VALKEY.read_text(encoding="utf-8"))
        linux = parse_simple_yaml(COMPOSE_VALKEY_LINUX.read_text(encoding="utf-8"))

        services = base["services"]
        self.assertIn("valkey", services)
        self.assertIn("kvrocks", services)
        self.assertIn("redis", services)

        redis_svc = services["redis"]
        self.assertEqual(redis_svc["image"], "${REDIS_IMAGE:-redis:8.8.6}")
        self.assertEqual(redis_svc["cpus"], "${BENCH_CPUS:-8.0}")
        self.assertIn("127.0.0.1:${REDIS_SERVER_PORT:-16380}:${REDIS_SERVER_PORT:-16380}", redis_svc["ports"])
        cmd = redis_svc["command"]
        self.assertIn("--appendonly", cmd)
        self.assertEqual(cmd[cmd.index("--appendonly") + 1], "yes")
        self.assertIn("--appendfsync", cmd)
        self.assertEqual(cmd[cmd.index("--appendfsync") + 1], "${VALKEY_APPENDFSYNC:-always}")

        linux_services = linux["services"]
        for svc_name in ("valkey", "kvrocks", "redis"):
            self.assertIn(svc_name, linux_services)
            self.assertEqual(linux_services[svc_name]["network_mode"], "host")
            self.assertEqual(linux_services[svc_name]["ports"], [])

        linux_redis_cmd = linux_services["redis"]["command"]
        self.assertIn("--appendonly", linux_redis_cmd)
        self.assertEqual(linux_redis_cmd[linux_redis_cmd.index("--appendonly") + 1], "yes")
        self.assertIn("--appendfsync", linux_redis_cmd)
        self.assertEqual(linux_redis_cmd[linux_redis_cmd.index("--appendfsync") + 1], "${VALKEY_APPENDFSYNC:-always}")

    def test_ga_compose_profiles_versions_durability_and_safety(self) -> None:
        raw_ga = COMPOSE_GA.read_text(encoding="utf-8")
        ga = parse_simple_yaml(raw_ga)
        services = ga["services"]

        expected_profiles = {"pg19", "tidb85", "redis88", "valkey92", "rustfs11"}
        seen_profiles = set()
        for svc in services.values():
            seen_profiles.update(svc.get("profiles", []))
            self.assertEqual(svc.get("cpus"), "${BENCH_CPUS:-8.0}")
            self.assertIn("healthcheck", svc)
            for port_map in svc.get("ports", []):
                self.assertTrue(
                    str(port_map).startswith("127.0.0.1:"),
                    f"port mapping must bind loopback only: {port_map}",
                )
        self.assertEqual(seen_profiles, expected_profiles)

        # PostgreSQL 19 strong durability.
        pg19 = services["pg19"]
        self.assertEqual(pg19["profiles"], ["pg19"])
        self.assertIn("postgres:19-alpine", pg19["image"])
        pg_cmd = " ".join(pg19["command"])
        for flag in ("synchronous_commit=on", "fsync=on", "full_page_writes=on", "wal_sync_method=fdatasync"):
            self.assertIn(flag, pg_cmd)
        self.assertEqual(pg19["environment"]["POSTGRES_PASSWORD"], "${PG19_PASSWORD:-anydb-bench-local}")

        # TiDB v8.5.8 classic cluster + TiKV strong durability config.
        for comp, tag in (("pd", "pingcap/pd:v8.5.8"), ("tikv", "pingcap/tikv:v8.5.8"), ("tidb", "pingcap/tidb:v8.5.8")):
            self.assertEqual(services[comp]["profiles"], ["tidb85"])
            self.assertIn(tag, services[comp]["image"])
        self.assertIn("--store=tikv", services["tidb"]["command"])
        self.assertIn("--path=pd:2379", services["tidb"]["command"])
        self.assertIn("--pd-endpoints=pd:2379", services["tikv"]["command"])
        self.assertIn("--config=/etc/tikv/tikv.toml", services["tikv"]["command"])
        tikv_toml = TIKV_TOML.read_text(encoding="utf-8")
        self.assertIn("sync-log = true", tikv_toml)
        self.assertIn("wal-recovery-mode = 2", tikv_toml)

        # Redis 8.8.6 & Valkey 9.2.2 strong durability.
        for svc_name, profile, default_img in (
            ("redis88", "redis88", "redis:8.8.6"),
            ("valkey92", "valkey92", "valkey/valkey:9.2.2"),
        ):
            svc = services[svc_name]
            self.assertEqual(svc["profiles"], [profile])
            self.assertIn(default_img, svc["image"])
            cmd = svc["command"]
            self.assertEqual(cmd[cmd.index("--appendonly") + 1], "yes")
            self.assertEqual(cmd[cmd.index("--appendfsync") + 1], "always")
            self.assertEqual(cmd[cmd.index("--save") + 1], "")

        # RustFS 1.1.0 parameterized image and safe placeholder credentials.
        rustfs = services["rustfs11"]
        self.assertEqual(rustfs["profiles"], ["rustfs11"])
        self.assertEqual(rustfs["image"], "${RUSTFS_IMAGE:-rustfs/rustfs:1.1.0}")
        self.assertEqual(rustfs["environment"]["RUSTFS_ACCESS_KEY"], "${RUSTFS_ACCESS_KEY:-anydb-bench-local}")
        self.assertEqual(rustfs["environment"]["RUSTFS_SECRET_KEY"], "${RUSTFS_SECRET_KEY:-anydb-bench-local}")

        # Compose file itself must never embed real emails, cloud keys, or non-loopback IPs.
        self.assertIsNone(re.search(r"\b(?:AKIA|ASIA|LTAI)[0-9A-Za-z]{12,}\b", raw_ga))
        self.assertIsNone(re.search(r"\b[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}\b", raw_ga))
        self.assertIsNone(re.search(r"\badb1\.[A-Za-z0-9._~+/=-]+", raw_ga))


class TestGaCompetitorCtl(unittest.TestCase):
    def _run_ctl(self, *args: str) -> subprocess.CompletedProcess[str]:
        return subprocess.run([str(CTL_SH), *args], capture_output=True, text=True, check=False)

    def test_script_is_executable_and_valid_bash(self) -> None:
        self.assertTrue(os.access(CTL_SH, os.X_OK), f"{CTL_SH} must be executable")
        res = subprocess.run(["bash", "-n", str(CTL_SH)], capture_output=True, text=True, check=False)
        self.assertEqual(res.returncode, 0, res.stderr)

    def test_up_dry_run_all_targets(self) -> None:
        targets = {
            "pg19": "postgres --version",
            "tidb85": "/tidb-server -V",
            "redis88": "redis-server --version",
            "valkey92": "valkey-server --version",
            "rustfs11": "rustfs --version",
        }
        for target, ver_cmd in targets.items():
            with self.subTest(target=target):
                res = self._run_ctl("up", target, "--dry-run")
                self.assertEqual(res.returncode, 0, res.stderr)
                self.assertIn("docker-compose.ga.yml", res.stdout)
                self.assertIn(f"--profile {target}", res.stdout)
                self.assertIn("up -d --wait", res.stdout)
                self.assertIn(ver_cmd, res.stdout)

        res_all = self._run_ctl("--dry-run", "up", "all")
        self.assertEqual(res_all.returncode, 0, res_all.stderr)
        for target in targets:
            self.assertIn(f"--profile {target}", res_all.stdout)
        self.assertIn("rustfs --version", res_all.stdout)

    def test_down_and_verify_clean_dry_run(self) -> None:
        for safe_dir in (
            "/tmp/anydb-bench-ga-test-tidb85",
            "/var/tmp/anydb-bench-ga-test-pg19",
            "/tmp/ev1-results/pj_competitors/pg19",
        ):
            with self.subTest(safe_dir=safe_dir):
                res_down = self._run_ctl("down", "tidb85", "--dry-run", "--data-dir", safe_dir)
                self.assertEqual(res_down.returncode, 0, res_down.stderr)
                self.assertIn("down -v --remove-orphans", res_down.stdout)
                self.assertIn(f"rm -rf {safe_dir}", res_down.stdout)
                self.assertIn("df -h", res_down.stdout)

        res_clean = self._run_ctl("verify-clean", "--dry-run")
        self.assertEqual(res_clean.returncode, 0, res_clean.stderr)
        self.assertIn("docker ps -a", res_clean.stdout)
        self.assertIn("docker volume ls", res_clean.stdout)
        self.assertIn("ev1-*", res_clean.stdout)
        self.assertIn("anydb-bench-*", res_clean.stdout)

        res_ver = self._run_ctl("version", "rustfs11", "--dry-run")
        self.assertEqual(res_ver.returncode, 0, res_ver.stderr)
        self.assertIn("rustfs --version", res_ver.stdout)

    def test_rejects_invalid_target_command_and_unsafe_data_dir(self) -> None:
        self.assertNotEqual(self._run_ctl("up", "unknown-db", "--dry-run").returncode, 0)
        self.assertNotEqual(self._run_ctl("bogus-cmd", "--dry-run").returncode, 0)
        unsafe_paths = [
            "/",
            "/tmp",
            "/tmp/",
            "/usr/local",
            "~/.cache/bazel",
            os.path.expanduser("~/.cache/bazel"),
            "/tmp/../etc",
            "/tmp/anydb-bench-ga-",
            "/tmp/anydb-bench-ga-foo/../etc",
            "relative/anydb-bench-ga-foo",
        ]
        for bad_dir in unsafe_paths:
            with self.subTest(bad_dir=bad_dir):
                res = self._run_ctl("down", "pg19", "--dry-run", "--data-dir", bad_dir)
                self.assertNotEqual(res.returncode, 0, f"expected rejection for {bad_dir}")

        with tempfile.TemporaryDirectory() as target_dir:
            link_path = Path(f"/tmp/anydb-bench-ga-symlink-test-{os.getpid()}")
            if link_path.exists() or link_path.is_symlink():
                link_path.unlink()
            link_path.symlink_to(target_dir)
            try:
                for variant in (str(link_path), f"{link_path}/"):
                    with self.subTest(symlink=variant):
                        res = self._run_ctl("down", "pg19", "--dry-run", "--data-dir", variant)
                        self.assertNotEqual(res.returncode, 0, f"expected symlink rejection for {variant}")
            finally:
                if link_path.is_symlink():
                    link_path.unlink()

    def test_version_fails_closed_without_writing_compose_error_to_version_log(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            tmp = Path(tmpdir)
            mock_docker = tmp / "docker"
            mock_docker.write_text(
                "#!/usr/bin/env bash\n"
                "if [ \"$1\" = \"compose\" ]; then\n"
                "  echo 'compose error: service pg19 is not running' >&2\n"
                "  exit 1\n"
                "fi\n"
                "exit 0\n",
                encoding="utf-8",
            )
            mock_docker.chmod(0o755)
            ver_out = tmp / "versions.log"
            env = dict(os.environ)
            env["PATH"] = f"{tmp}:{env.get('PATH', '')}"
            res = subprocess.run(
                [str(CTL_SH), "version", "pg19", "--version-out", str(ver_out)],
                capture_output=True,
                text=True,
                env=env,
                check=False,
            )
            self.assertNotEqual(res.returncode, 0)
            self.assertIn("compose error: service pg19 is not running", res.stderr)
            self.assertFalse(ver_out.exists(), "version log must not be written when compose exec fails")


class TestSanitizeBaseline(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.tmp = Path(self._tmp.name)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def _run_sanitize(self, *args: str) -> tuple[subprocess.CompletedProcess[str], dict | None]:
        res = subprocess.run([sys.executable, str(SANITIZE_PY), *args], capture_output=True, text=True, check=False)
        parsed = json.loads(res.stdout) if "--json" in args else None
        return res, parsed

    def test_existing_pg18_tidb_baseline_passes(self) -> None:
        res, data = self._run_sanitize(str(LEGACY_COMPETITOR_DIR), "--json")
        self.assertEqual(res.returncode, 0, res.stderr + res.stdout)
        assert data is not None
        self.assertTrue(data["passed"])
        self.assertEqual(data["violation_count"], 0)

    def test_positive_clean_json_and_chinese_markdown(self) -> None:
        good_json = self.tmp / "good.json"
        good_json.write_text(
            json.dumps(
                {
                    "host": "127.0.0.1:15432",
                    "doc_ipv4": ["192.0.2.10", "198.51.100.20", "203.0.113.30"],
                    "doc_ipv6": ["::1", "2001:db8::1"],
                    "dsn": "postgres://[REDACTED]@127.0.0.1:15432/bench",
                    "dsn_both": "postgres://[REDACTED]:[REDACTED]@127.0.0.1:15432/bench",
                    "token": "[REDACTED]",
                }
            ),
            encoding="utf-8",
        )
        good_md = self.tmp / "good.md"
        good_md.write_text(
            "\n".join(
                [
                    "# 竞品基线采集报告 (pg19)",
                    "",
                    "本报告仅包含回环地址 `127.0.0.1:15432` 与脱敏占位符 `[REDACTED]`。",
                    "",
                    "## 持久化配置与五维指标",
                    "",
                    "- 代码标识符 `__init__` 不应触发加粗误报。",
                    "",
                    "```markdown",
                    "**代码块内的示例不视为正文加粗**",
                    "```",
                ]
            ),
            encoding="utf-8",
        )
        res, data = self._run_sanitize(str(good_json), str(good_md), "--json")
        self.assertEqual(res.returncode, 0, res.stderr + res.stdout)
        assert data is not None
        self.assertTrue(data["passed"])

    def test_negative_cases_rejected_with_expected_rules(self) -> None:
        ak_sample = "AK" + "IAIOSFODNN7EXAMPLE"
        sk_sample = "sk-proj-" + "1234567890abcdef1234"
        adb_sample = "adb" + "1." + "eyJhbGciOiJIUzI1NiJ9.payload"
        public_ip_sample = ".".join(["8", "8", "8", "8"])
        email_sample = "alice@" + "company.example"
        pw_key = "pass" + "word"
        pw_val = "test-pw-" + "sample123"
        cases = [
            ("real_ipv4.json", json.dumps({"endpoint": "10.24.8.15:5432"}), "real_ipv4"),
            ("public_ipv4.json", json.dumps({"dns": public_ip_sample}), "real_ipv4"),
            ("real_ipv6.json", json.dumps({"host": "fe80::1ff:fe23:4567:890a"}), "real_ipv6"),
            ("public_ipv6.json", json.dumps({"host": "2001:4860:4860::8888"}), "real_ipv6"),
            ("email.md", f"# 报告\n\n联系人: {email_sample}\n", "private_email"),
            ("internal_tok.json", json.dumps({"auth": adb_sample}), "adb1_token"),
            ("ak.json", json.dumps({"aws_key": ak_sample}), "cloud_key"),
            ("sk.json", json.dumps({"api": sk_sample}), "secret_token"),
            ("kv_pw.json", json.dumps({pw_key: pw_val}), "kv_secret"),
            ("url_cred.json", json.dumps({"dsn": "postgres://alice:s3cr3t@127.0.0.1:5432/db"}), "url_credential"),
            ("url_pass_only.json", json.dumps({"dsn": "postgres://[REDACTED]:real_pass@127.0.0.1:5432/db"}), "url_credential"),
            ("bold_ast.md", "# 中文报告\n\n这里有 **加粗** 文本。\n", "md_bold"),
            ("bold_und.md", "# 中文报告\n\n这里有 __加粗__ 文本。\n", "md_bold"),
            ("en_sub_paren.md", "# 报告\n\n## 测试环境 (Test Environment)\n\n正文。\n", "cn_md_english_subtitle"),
            ("en_sub_slash.md", "# 报告\n\n## 性能总结 / Performance Summary\n\n正文。\n", "cn_md_english_subtitle"),
            ("en_sub_heading.md", "# 中文标题\n\n## Overview\n\n正文。\n", "cn_md_english_subtitle"),
            ("en_sub_nextline.md", "# 中文标题\n*System Overview*\n\n正文。\n", "cn_md_english_subtitle"),
        ]
        for fname, content, expected_rule in cases:
            with self.subTest(case=fname):
                p = self.tmp / fname
                p.write_text(content, encoding="utf-8")
                res, data = self._run_sanitize(str(p), "--json")
                self.assertEqual(res.returncode, 1, f"expected violation for {fname}: {res.stdout}")
                assert data is not None
                rules = {v["rule"] for v in data["violations"]}
                self.assertIn(expected_rule, rules, f"expected {expected_rule} in {rules} for {fname}")

    def test_sanitize_mode_redacts_secrets_and_ips(self) -> None:
        leaky = self.tmp / "leaky.json"
        ak_sample = "AK" + "IAIOSFODNN7EXAMPLE"
        adb_sample = "adb" + "1." + "secrettoken12345"
        email_sample = "ops@" + "example.org"
        leaky.write_text(
            json.dumps(
                {
                    "ip": "192.168.10.20",
                    "loopback": "127.0.0.1",
                    "email": email_sample,
                    "ak": ak_sample,
                    "adb": adb_sample,
                    "dsn": "postgres://bob:hunter2@198.51.100.5:5432/app",
                    "dsn_pass_only": "postgres://[REDACTED]:real_pass@127.0.0.1:5432/app",
                }
            ),
            encoding="utf-8",
        )
        res, data = self._run_sanitize(str(leaky), "--sanitize", "--in-place", "--json")
        self.assertEqual(res.returncode, 0, res.stderr + res.stdout)
        assert data is not None
        self.assertTrue(data["passed"])
        cleaned = leaky.read_text(encoding="utf-8")
        self.assertIn("127.0.0.1", cleaned)
        self.assertIn("198.51.100.5", cleaned)
        self.assertNotIn("192.168.10.20", cleaned)
        self.assertNotIn(email_sample, cleaned)
        self.assertNotIn(ak_sample, cleaned)
        self.assertNotIn(adb_sample, cleaned)
        self.assertNotIn("hunter2", cleaned)
        self.assertNotIn("real_pass", cleaned)


if __name__ == "__main__":
    unittest.main()
