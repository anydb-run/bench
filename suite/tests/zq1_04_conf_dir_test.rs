//! Regression tests for `--conf-dir` resolution, running container
//! verification, compose parity, and `docker/lib.sh` conf-dir validation.

use std::{
  cell::Cell,
  env::temp_dir,
  fs::{canonicalize, create_dir_all, read_dir, read_to_string, remove_dir_all, write},
  path::{Path, PathBuf},
  process::id,
};

use anydb_bench::{
  Error,
  env_check::{
    ConfDirOutcome, ProbeInput, parse_probe_output, resolve_conf_dir_request,
    validate_explicit_conf_dir,
  },
  proc_util::run_capture,
  sysbench::SysReport,
  tpcc::TpccReport,
};
use hio::{Runtime, RuntimeBuilder};
use sonic_rs::{JsonValueTrait, Value, from_str};

struct TempDir(PathBuf);

impl TempDir {
  fn new(prefix: &str) -> Self {
    let path = temp_dir().join(format!("zq1-04-{prefix}-{}", id()));
    let _ = remove_dir_all(&path);
    create_dir_all(&path).expect("create temp dir");
    Self(path)
  }

  fn write(&self, name: &str, body: &str) -> PathBuf {
    let path = self.0.join(name);
    write(&path, body).expect("write temp file");
    path
  }

  fn path(&self) -> &Path {
    &self.0
  }
}

impl Drop for TempDir {
  fn drop(&mut self) {
    let _ = remove_dir_all(&self.0);
  }
}

fn canon(path: &Path) -> String {
  canonicalize(path)
    .expect("canonicalize temp path")
    .to_string_lossy()
    .into_owned()
}

fn docker_dir() -> PathBuf {
  Path::new(env!("CARGO_MANIFEST_DIR"))
    .join("../docker")
    .canonicalize()
    .expect("docker dir")
}

/// Reads every file of a multi-file `.nt` configuration directory, sorted by name.
fn read_conf_dir(dir: &Path) -> Vec<(String, String)> {
  let mut entries = read_dir(dir)
    .unwrap_or_else(|err| panic!("read conf dir {}: {err}", dir.display()))
    .map(|entry| entry.expect("conf dir entry").path())
    .collect::<Vec<_>>();
  entries.sort();
  entries
    .into_iter()
    .map(|path| {
      let name = path
        .file_name()
        .expect("conf file name")
        .to_string_lossy()
        .into_owned();
      let body = read_to_string(&path)
        .unwrap_or_else(|err| panic!("read conf file {}: {err}", path.display()));
      (name, body)
    })
    .collect()
}

/// Looks up the body of one named `.nt` file inside a conf dir listing.
fn conf_body<'a>(files: &'a [(String, String)], name: &str) -> &'a str {
  files
    .iter()
    .find(|(file, _)| file == name)
    .map(|(_, body)| body.as_str())
    .unwrap_or_else(|| panic!("conf dir must contain {name}"))
}

/// Asserts a conf dir exposes exactly `expected_li` and none of `forbidden_li`.
fn assert_conf_dir_files(files: &[(String, String)], expected_li: &[&str], forbidden_li: &[&str]) {
  let name_li = files
    .iter()
    .map(|(name, _)| name.as_str())
    .collect::<Vec<_>>();
  for forbidden in forbidden_li {
    assert!(
      !name_li.contains(forbidden),
      "protocol file {forbidden} must stay absent so its listener stays disabled"
    );
  }
  assert_eq!(name_li, expected_li);
  for (name, body) in files {
    assert!(
      !body.contains("-c "),
      "{name} must not advertise the legacy single-file `-c` invocation"
    );
  }
}

#[test]
fn probe_records_conf_dir_and_worker_core_cnt() {
  let sample = "\
DOCKER=1
CONTAINER=anydb-bench-anydb|arm64|arm64|arm64|0|anydb/anydb:latest
ANYDB_CONTAINER=anydb-bench-anydb|bind|1|/srv/anydb/conf/pg|1|1|4|4
";
  let input = ProbeInput::new("release", "macos", "aarch64", 10, 1);
  let info = parse_probe_output(sample, &input);
  assert!(info.passed);
  assert_eq!(info.conf_valid, Some(true));
  assert_eq!(info.anydb_conf_dir.as_deref(), Some("/srv/anydb/conf/pg"));
  assert_eq!(info.worker_core_cnt, Some(4));
  assert!(info.conf_detail.contains("conf_dir=/srv/anydb/conf/pg"));
  assert!(info.conf_detail.contains("worker_core_cnt=4"));
  info.ensure_ready().expect("valid conf dir must pass");

  let json = info.to_value();
  assert_eq!(json["anydb_conf_dir"].as_str(), Some("/srv/anydb/conf/pg"));
  assert_eq!(json["worker_core_cnt"].as_u64(), Some(4));
  assert_eq!(json["conf_valid"].as_bool(), Some(true));
  assert!(
    json["conf_detail"]
      .as_str()
      .is_some_and(|text| text.contains("worker_core_cnt=4"))
  );

  let mut md = String::new();
  info.write_markdown(&mut md);
  assert!(md.contains("- anydb_conf_dir: `/srv/anydb/conf/pg`"));
  assert!(md.contains("- worker_core_cnt: `4`"));
  assert!(md.contains("- conf_valid: `clean`"));
  assert!(md.contains("- conf_detail: conf_dir=/srv/anydb/conf/pg"));
  assert!(!md.contains("**"));

  let summary = info.summary_line();
  assert!(summary.contains("conf=clean"));
  assert!(summary.contains("conf_dir=/srv/anydb/conf/pg"));
  assert!(summary.contains("worker_core_cnt=4"));
}

#[test]
fn probe_records_worker_core_cnt_eight() {
  let sample = "\
DOCKER=1
ANYDB_CONTAINER=anydb-bench-anydb|bind|1|/srv/anydb/conf/pg|1|1|8|8
";
  let input = ProbeInput::new("release", "linux", "x86_64", 16, 1);
  let info = parse_probe_output(sample, &input);
  assert!(info.passed);
  assert_eq!(info.conf_valid, Some(true));
  assert_eq!(info.worker_core_cnt, Some(8));
  info.ensure_ready().expect("worker_core_cnt=8 must pass");
}

#[test]
fn probe_rejects_invalid_conf_dir_before_sampling() {
  let cases = [
    (
      "ANYDB_CONTAINER=anydb-bench-anydb|bind|1|/srv/conf|1|0||4",
      "node.nt",
    ),
    (
      "ANYDB_CONTAINER=anydb-bench-anydb|bind|1|/srv/conf|1|1|0|0",
      "worker_core_cnt",
    ),
    (
      "ANYDB_CONTAINER=anydb-bench-anydb|bind|1|/srv/conf|1|1|eight|8",
      "worker_core_cnt",
    ),
    (
      "ANYDB_CONTAINER=anydb-bench-anydb|bind|0|/srv/conf/anydb.nt|1|0||",
      "bind directory",
    ),
    (
      "ANYDB_CONTAINER=anydb-bench-anydb|file|0||1|0||",
      "bind directory",
    ),
    (
      "ANYDB_CONTAINER=anydb-bench-anydb|bind|1|/srv/conf|0|1|8|8",
      "--conf-dir /etc/anydb",
    ),
    (
      "ANYDB_CONTAINER=anydb-bench-anydb|bind|1|/srv/conf|1|1|8|4",
      "differs from node.nt",
    ),
    (
      "ANYDB_CONTAINER=anydb-bench-anydb|bind|1|/srv/conf|1|1|8|",
      "did not report",
    ),
  ];

  for (line, needle) in cases {
    let sample = format!("DOCKER=1\n{line}\n");
    let input = ProbeInput::new("release", "linux", "x86_64", 16, 1);
    let info = parse_probe_output(&sample, &input);
    assert!(!info.passed, "case '{line}' must fail preflight");
    assert_eq!(info.conf_valid, Some(false), "case '{line}'");
    assert!(
      info.conf_detail.contains(needle),
      "case '{line}' detail: {}",
      info.conf_detail
    );
    assert!(
      matches!(info.ensure_ready(), Err(Error::Input(ref msg)) if msg.contains(needle)),
      "case '{line}' must be rejected before sampling"
    );
  }
}

#[test]
fn probe_rejects_stale_container_mount_for_explicit_conf_dir() {
  let dir = TempDir::new("stale");
  dir.write(
    "node.nt",
    "worker_core_cnt: 8\nadmin_listen: 0.0.0.0:9187\n",
  );
  let explicit = ConfDirOutcome::Valid {
    dir: canon(dir.path()),
    worker_core_cnt: 8,
  };
  let sample = "\
DOCKER=1
ANYDB_CONTAINER=anydb-bench-anydb|bind|1|/srv/other/conf|1|1|8|8
";
  let input = ProbeInput::new("release", "linux", "x86_64", 16, 1).with_conf_dir_request(explicit);
  let info = parse_probe_output(sample, &input);
  assert!(!info.passed);
  assert_eq!(info.conf_valid, Some(false));
  assert!(
    info.conf_detail.contains("instead of expected"),
    "unexpected detail: {}",
    info.conf_detail
  );
  assert!(matches!(
    info.ensure_ready(),
    Err(Error::Input(ref msg)) if msg.contains("instead of expected")
  ));
}

#[test]
fn server_cmd_hint_parses_and_validates_conf_dir() {
  let dir4 = TempDir::new("hint4");
  dir4.write(
    "node.nt",
    "worker_core_cnt: 4\nadmin_listen: 0.0.0.0:9187\n",
  );
  let dir8 = TempDir::new("hint8");
  dir8.write(
    "node.nt",
    "worker_core_cnt: 8\nadmin_listen: 0.0.0.0:9187\n",
  );

  let hint4 = format!(
    "../anydb/target/release/anydbd --conf-dir {}",
    dir4.path().display()
  );
  assert_eq!(
    resolve_conf_dir_request(Some(&hint4), None),
    ConfDirOutcome::Valid {
      dir: canon(dir4.path()),
      worker_core_cnt: 4,
    }
  );
  assert_eq!(
    validate_explicit_conf_dir(Some(&hint4)),
    ConfDirOutcome::Valid {
      dir: canon(dir4.path()),
      worker_core_cnt: 4,
    }
  );

  let hint8 = format!("anydbd --config-dir {}", dir8.path().display());
  assert_eq!(
    resolve_conf_dir_request(Some(&hint8), None),
    ConfDirOutcome::Valid {
      dir: canon(dir8.path()),
      worker_core_cnt: 8,
    }
  );
  let hint_eq = format!("anydbd --conf-dir={}", dir8.path().display());
  assert_eq!(
    resolve_conf_dir_request(Some(&hint_eq), None),
    ConfDirOutcome::Valid {
      dir: canon(dir8.path()),
      worker_core_cnt: 8,
    }
  );

  let missing_node = TempDir::new("hint-missing");
  let hint_missing = format!("anydbd --conf-dir {}", missing_node.path().display());
  assert!(matches!(
    resolve_conf_dir_request(Some(&hint_missing), None),
    ConfDirOutcome::Invalid(ref msg) if msg.contains("node.nt")
  ));

  let empty_node = TempDir::new("hint-empty");
  empty_node.write("node.nt", "  \n");
  let hint_empty = format!("anydbd --conf-dir {}", empty_node.path().display());
  assert!(matches!(
    resolve_conf_dir_request(Some(&hint_empty), None),
    ConfDirOutcome::Invalid(ref msg) if msg.contains("node.nt")
  ));

  let zero_workers = TempDir::new("hint-zero");
  zero_workers.write("node.nt", "worker_core_cnt: 0\n");
  let hint_zero = format!("anydbd --conf-dir {}", zero_workers.path().display());
  assert!(matches!(
    resolve_conf_dir_request(Some(&hint_zero), None),
    ConfDirOutcome::Invalid(ref msg) if msg.contains("worker_core_cnt")
  ));

  let env4 = dir4.path().to_string_lossy().into_owned();
  let legacy = resolve_conf_dir_request(Some("anydbd -c docker/anydb.nt"), Some(&env4));
  assert!(matches!(
    legacy,
    ConfDirOutcome::Invalid(ref msg) if msg.contains("legacy") && msg.contains("-c")
  ));
  let legacy_config = resolve_conf_dir_request(Some("anydbd --config docker/anydb.nt"), None);
  assert!(matches!(
    legacy_config,
    ConfDirOutcome::Invalid(ref msg) if msg.contains("--config")
  ));

  assert_eq!(
    resolve_conf_dir_request(None, Some(&env4)),
    ConfDirOutcome::Valid {
      dir: canon(dir4.path()),
      worker_core_cnt: 4,
    }
  );
  let env8 = dir8.path().to_string_lossy().into_owned();
  let hint_env = resolve_conf_dir_request(Some("../anydb/target/release/anydbd"), Some(&env8));
  assert_eq!(
    hint_env,
    ConfDirOutcome::Valid {
      dir: canon(dir8.path()),
      worker_core_cnt: 8,
    }
  );
  let hint_no_conf = resolve_conf_dir_request(Some("../anydb/target/release/anydbd"), None);
  assert!(matches!(
    hint_no_conf,
    ConfDirOutcome::Invalid(ref msg) if msg.contains("--conf-dir")
  ));
  assert_eq!(resolve_conf_dir_request(None, None), ConfDirOutcome::Absent);
}

#[test]
fn compose_files_share_conf_dir_contract_and_drop_legacy_template() {
  let dir = docker_dir();
  let compose = read_to_string(dir.join("docker-compose.yml")).expect("read compose");
  assert!(compose.contains("name: ${COMPOSE_PROJECT_NAME:-anydb-bench}"));
  assert!(compose.contains(
    "container_name: ${ANYDB_CONTAINER_NAME:-${COMPOSE_PROJECT_NAME:-anydb-bench}-anydb}"
  ));
  assert!(compose.contains("- --conf-dir"));
  assert!(compose.contains("- /etc/anydb"));
  assert!(compose.contains("${ANYDB_CONF_DIR:-./conf/pg}:/etc/anydb:ro"));
  assert!(!compose.contains("./anydb.nt"));

  let linux = read_to_string(dir.join("docker-compose.linux.yml")).expect("read linux override");
  assert!(linux.contains("services:"));
  assert!(linux.contains("  anydb:"));
  assert!(linux.contains("network_mode: host"));
  assert!(linux.contains("ports: !reset []"));
  assert!(
    linux
      .lines()
      .filter(|line| !line.trim_start().starts_with('#'))
      .all(|line| !line.contains("--conf-dir")),
    "linux override must inherit --conf-dir from base compose"
  );

  assert!(
    !dir.join("anydb.nt").exists(),
    "legacy docker/anydb.nt must be removed"
  );
  assert!(
    !dir.join("anydb-mariadb.nt").exists(),
    "legacy monolithic docker/anydb-mariadb.nt must be removed in favor of conf/mariadb"
  );
  assert!(
    !dir.join("anydb-valkey.nt").exists(),
    "legacy monolithic docker/anydb-valkey.nt must be removed in favor of conf/valkey"
  );

  let mariadb_files = read_conf_dir(&dir.join("conf").join("mariadb"));
  assert_conf_dir_files(
    &mariadb_files,
    &["mariadb.nt", "node.nt", "obj.nt"],
    &["pg.nt", "valkey.nt", "oracle.nt"],
  );
  let mariadb_node = conf_body(&mariadb_files, "node.nt");
  assert!(mariadb_node.contains("node_id: 1"));
  assert!(mariadb_node.contains("worker_core_cnt: 8"));
  assert!(mariadb_node.contains("keyspace_prefix: anydb"));
  assert!(mariadb_node.contains("admin_listen: 127.0.0.1:9187"));
  assert!(conf_body(&mariadb_files, "obj.nt").contains("enabled: true"));
  let mariadb_proto = conf_body(&mariadb_files, "mariadb.nt");
  assert!(mariadb_proto.contains("enabled: true"));
  assert!(mariadb_proto.contains("plain_listen: 127.0.0.1:3306"));
  assert!(!mariadb_proto.contains("inline_value_max_byte"));

  let valkey_files = read_conf_dir(&dir.join("conf").join("valkey"));
  assert_conf_dir_files(
    &valkey_files,
    &["node.nt", "obj.nt", "valkey.nt"],
    &["pg.nt", "mariadb.nt", "oracle.nt"],
  );
  let valkey_node = conf_body(&valkey_files, "node.nt");
  assert!(valkey_node.contains("node_id: 1"));
  assert!(valkey_node.contains("worker_core_cnt: 8"));
  assert!(valkey_node.contains("keyspace_prefix: anydb"));
  assert!(valkey_node.contains("admin_listen: 127.0.0.1:9187"));
  assert!(conf_body(&valkey_files, "obj.nt").contains("enabled: true"));
  let valkey_proto = conf_body(&valkey_files, "valkey.nt");
  assert!(valkey_proto.contains("enabled: true"));
  assert!(valkey_proto.contains("plain_listen: 127.0.0.1:6379"));
  assert!(valkey_proto.contains("inline_value_max_byte: 1024"));

  let wait_ready = read_to_string(dir.join("wait_ready.sh")).expect("read wait_ready.sh");
  assert!(
    wait_ready.contains("${ANYDB_CONTAINER_NAME:-${COMPOSE_PROJECT_NAME:-anydb-bench}-anydb}")
  );
  assert!(!wait_ready.contains("anydb-bench-anydb"));
}

struct ShellRunner {
  rt: Runtime,
  seq: Cell<usize>,
  out_dir: TempDir,
  lib_sh: PathBuf,
}

impl ShellRunner {
  fn new(prefix: &str) -> Self {
    Self {
      rt: RuntimeBuilder::new().build().expect("runtime"),
      seq: Cell::new(0),
      out_dir: TempDir::new(prefix),
      lib_sh: docker_dir().join("lib.sh"),
    }
  }

  fn validate_pg_conf_dir(
    &self,
    conf_dir: &Path,
    host_os: &str,
    env_li: &[(&str, &str)],
  ) -> (bool, String) {
    let seq = self.seq.get();
    self.seq.set(seq + 1);
    let out_path = self.out_dir.path().join(format!("validate-{seq}.log"));
    let mut script = format!(
      "unset ADMIN_PORT PG_PORT ANYDB_CONF_DIR; source '{}'; ANYDB_HOST_OS='{host_os}'; ",
      self.lib_sh.display()
    );
    for (key, value) in env_li {
      script.push_str(&format!("{key}='{value}'; "));
    }
    script.push_str(&format!("validate_pg_conf_dir '{}'", conf_dir.display()));
    let arg_li = [String::from("-c"), script];
    let outcome = self
      .rt
      .block_on(Box::pin(run_capture(
        &self.rt,
        Path::new("bash"),
        &arg_li,
        &out_path,
        &[],
        true,
      )))
      .expect("run bash validate_pg_conf_dir");
    (outcome.clean(), outcome.text)
  }
}

fn write_conf(dir: &TempDir, node_nt: &str, pg_nt: &str) {
  dir.write("node.nt", node_nt);
  dir.write("pg.nt", pg_nt);
}

#[test]
fn validate_pg_conf_dir_accepts_repo_conf_in_bridge_and_host_mode() {
  let runner = ShellRunner::new("validate-ok");
  let conf_pg = docker_dir().join("conf").join("pg");

  let (ok, text) = runner.validate_pg_conf_dir(&conf_pg, "darwin", &[]);
  assert!(ok, "docker/conf/pg must validate in bridge mode: {text}");
  assert!(text.contains("worker_core_cnt=8"));
  assert!(text.contains("network_mode=bridge"));

  let (ok, text) = runner.validate_pg_conf_dir(&conf_pg, "linux", &[]);
  assert!(
    ok,
    "docker/conf/pg must validate in Linux host mode: {text}"
  );
  assert!(text.contains("network_mode=host"));
}

#[test]
fn validate_pg_conf_dir_rejects_missing_node_and_bad_worker_count() {
  let runner = ShellRunner::new("validate-node");

  let missing_node = TempDir::new("missing-node");
  missing_node.write("pg.nt", "enabled: true\nplain_listen: 0.0.0.0:5432\n");
  let (ok, text) = runner.validate_pg_conf_dir(missing_node.path(), "darwin", &[]);
  assert!(!ok, "missing node.nt must fail: {text}");
  assert!(text.contains("node.nt"));

  let zero_worker = TempDir::new("zero-worker");
  write_conf(
    &zero_worker,
    "worker_core_cnt: 0\nadmin_listen: 0.0.0.0:9187\n",
    "enabled: true\nplain_listen: 0.0.0.0:5432\n",
  );
  let (ok, text) = runner.validate_pg_conf_dir(zero_worker.path(), "darwin", &[]);
  assert!(!ok, "worker_core_cnt=0 must fail: {text}");
  assert!(text.contains("worker_core_cnt"));

  let text_worker = TempDir::new("text-worker");
  write_conf(
    &text_worker,
    "worker_core_cnt: eight\nadmin_listen: 0.0.0.0:9187\n",
    "enabled: true\nplain_listen: 0.0.0.0:5432\n",
  );
  let (ok, text) = runner.validate_pg_conf_dir(text_worker.path(), "darwin", &[]);
  assert!(!ok, "non-numeric worker_core_cnt must fail: {text}");
  assert!(text.contains("worker_core_cnt"));
}

#[test]
fn validate_pg_conf_dir_requires_explicit_admin_listen_and_non_loopback() {
  let runner = ShellRunner::new("validate-admin");

  let no_admin = TempDir::new("no-admin");
  write_conf(
    &no_admin,
    "worker_core_cnt: 8\n",
    "enabled: true\nplain_listen: 0.0.0.0:5432\n",
  );
  let (ok, text) = runner.validate_pg_conf_dir(no_admin.path(), "darwin", &[]);
  assert!(!ok, "missing admin_listen must fail: {text}");
  assert!(text.contains("admin_listen"));
  assert!(text.contains("DEFAULT_ADMIN_LISTEN"));

  let loopback_admin = TempDir::new("loopback-admin");
  write_conf(
    &loopback_admin,
    "worker_core_cnt: 8\nadmin_listen: 127.0.0.1:9187\n",
    "enabled: true\nplain_listen: 0.0.0.0:5432\n",
  );
  let (ok, text) = runner.validate_pg_conf_dir(loopback_admin.path(), "darwin", &[]);
  assert!(
    !ok,
    "loopback admin_listen must fail in bridge mode: {text}"
  );
  assert!(text.contains("unreachable in bridge mode"));

  let wrong_port = TempDir::new("wrong-admin-port");
  write_conf(
    &wrong_port,
    "worker_core_cnt: 8\nadmin_listen: 0.0.0.0:9100\n",
    "enabled: true\nplain_listen: 0.0.0.0:5432\n",
  );
  let (ok, text) = runner.validate_pg_conf_dir(wrong_port.path(), "darwin", &[]);
  assert!(!ok, "admin port 9100 must fail in bridge mode: {text}");
  assert!(text.contains("9187"));
}

#[test]
fn validate_pg_conf_dir_checks_pg_enabled_and_plain_listen() {
  let runner = ShellRunner::new("validate-pg");

  let plain_missing = TempDir::new("plain-missing");
  write_conf(
    &plain_missing,
    "worker_core_cnt: 8\nadmin_listen: 0.0.0.0:9187\n",
    "enabled: true\n",
  );
  let (ok, text) = runner.validate_pg_conf_dir(plain_missing.path(), "darwin", &[]);
  assert!(!ok, "missing plain_listen must fail in bridge mode: {text}");
  assert!(text.contains("plain_listen"));

  let loopback_pg = TempDir::new("loopback-pg");
  write_conf(
    &loopback_pg,
    "worker_core_cnt: 8\nadmin_listen: 0.0.0.0:9187\n",
    "enabled: true\nplain_listen: 127.0.0.1:5432\n",
  );
  let (ok, text) = runner.validate_pg_conf_dir(loopback_pg.path(), "darwin", &[]);
  assert!(
    !ok,
    "loopback plain_listen must fail in bridge mode: {text}"
  );
  assert!(text.contains("unreachable in bridge mode"));

  let disabled = TempDir::new("disabled");
  write_conf(
    &disabled,
    "worker_core_cnt: 8\nadmin_listen: 0.0.0.0:9187\n",
    "enabled: false\nplain_listen: 0.0.0.0:5432\n",
  );
  let (ok, text) = runner.validate_pg_conf_dir(disabled.path(), "darwin", &[]);
  assert!(!ok, "enabled=false must fail: {text}");
  assert!(text.contains("enabled=false"));

  let unknown = TempDir::new("unknown-enabled");
  write_conf(
    &unknown,
    "worker_core_cnt: 8\nadmin_listen: 0.0.0.0:9187\n",
    "enabled: maybe\nplain_listen: 0.0.0.0:5432\n",
  );
  let (ok, text) = runner.validate_pg_conf_dir(unknown.path(), "darwin", &[]);
  assert!(!ok, "unrecognized enabled value must fail: {text}");
  assert!(text.contains("enabled='maybe'"));

  let empty_enabled = TempDir::new("empty-enabled");
  write_conf(
    &empty_enabled,
    "worker_core_cnt: 8\nadmin_listen: 0.0.0.0:9187\n",
    "plain_listen: 0.0.0.0:5432\n",
  );
  let (ok, text) = runner.validate_pg_conf_dir(empty_enabled.path(), "darwin", &[]);
  assert!(ok, "empty enabled must be accepted: {text}");
}

#[test]
fn validate_pg_conf_dir_checks_linux_host_mode_ports() {
  let runner = ShellRunner::new("validate-host");

  let host_ports = TempDir::new("host-ports");
  write_conf(
    &host_ports,
    "worker_core_cnt: 8\nadmin_listen: 0.0.0.0:9999\n",
    "enabled: true\nplain_listen: 0.0.0.0:6543\n",
  );
  let (ok, text) = runner.validate_pg_conf_dir(
    host_ports.path(),
    "linux",
    &[("ADMIN_PORT", "9999"), ("PG_PORT", "6543")],
  );
  assert!(ok, "matching host mode ports must validate: {text}");

  let (ok, text) = runner.validate_pg_conf_dir(host_ports.path(), "linux", &[]);
  assert!(
    !ok,
    "default ADMIN_PORT must reject admin port 9999: {text}"
  );
  assert!(text.contains("ADMIN_PORT=9187"));

  let host_admin_ok = TempDir::new("host-admin-ok");
  write_conf(
    &host_admin_ok,
    "worker_core_cnt: 8\nadmin_listen: 0.0.0.0:9187\n",
    "enabled: true\nplain_listen: 0.0.0.0:6543\n",
  );
  let (ok, text) = runner.validate_pg_conf_dir(host_admin_ok.path(), "linux", &[]);
  assert!(!ok, "default PG_PORT must reject pg port 6543: {text}");
  assert!(text.contains("PG_PORT=5432"));

  let (ok, text) =
    runner.validate_pg_conf_dir(host_admin_ok.path(), "linux", &[("ADMIN_PORT", "9999")]);
  assert!(!ok, "ADMIN_PORT=9999 must reject admin port 9187: {text}");
  assert!(text.contains("ADMIN_PORT=9999"));
}

#[test]
fn probe_rejects_mismatched_worker_cnt_across_containers_and_explicit_dir() {
  let dir = TempDir::new("worker-drift");
  dir.write(
    "node.nt",
    "worker_core_cnt: 4\nadmin_listen: 0.0.0.0:9187\n",
  );
  let explicit = ConfDirOutcome::Valid {
    dir: canon(dir.path()),
    worker_core_cnt: 4,
  };
  let sample = format!(
    "DOCKER=1\nANYDB_CONTAINER=anydb-bench-anydb|bind|1|{}|1|1|8|8\n",
    dir.path().display()
  );
  let input = ProbeInput::new("release", "linux", "x86_64", 16, 1).with_conf_dir_request(explicit);
  let info = parse_probe_output(&sample, &input);
  assert!(!info.passed);
  assert_eq!(info.conf_valid, Some(false));
  assert!(
    info.conf_detail.contains("differs from expected 4"),
    "unexpected detail: {}",
    info.conf_detail
  );

  let multi_sample = "\
DOCKER=1
ANYDB_CONTAINER=anydb-a|bind|1|/srv/conf-a|1|1|4|4
ANYDB_CONTAINER=anydb-b|bind|1|/srv/conf-b|1|1|8|8
";
  let multi_input = ProbeInput::new("release", "linux", "x86_64", 16, 1);
  let multi_info = parse_probe_output(multi_sample, &multi_input);
  assert!(!multi_info.passed);
  assert_eq!(multi_info.conf_valid, Some(false));
  assert!(
    multi_info.conf_detail.contains("differs from expected 4"),
    "unexpected detail: {}",
    multi_info.conf_detail
  );
}

#[test]
fn tpcc_and_sysbench_reports_record_conf_dir_and_worker_core_cnt() {
  let sample = "\
DOCKER=1
CONTAINER=anydb-bench-anydb|arm64|arm64|arm64|0|anydb/anydb:latest
ANYDB_CONTAINER=anydb-bench-anydb|bind|1|/srv/anydb/conf/pg|1|1|4|4
";
  let input = ProbeInput::new("release", "macos", "aarch64", 10, 1);
  let env_info = parse_probe_output(sample, &input);

  let tpcc = TpccReport::new(vec![1], 1, 5).with_env(env_info.clone());
  let tpcc_json: Value = from_str(&tpcc.to_json().expect("tpcc json")).expect("parse tpcc json");
  assert_eq!(
    tpcc_json["env"]["anydb_conf_dir"].as_str(),
    Some("/srv/anydb/conf/pg")
  );
  assert_eq!(tpcc_json["env"]["worker_core_cnt"].as_u64(), Some(4));
  let tpcc_md = tpcc.to_markdown();
  assert!(tpcc_md.contains("- anydb_conf_dir: `/srv/anydb/conf/pg`"));
  assert!(tpcc_md.contains("- worker_core_cnt: `4`"));
  assert!(!tpcc_md.contains("**"));

  let sys = SysReport::new(1, 10_000, 1, 5).with_env(env_info);
  let sys_json: Value = from_str(&sys.to_json().expect("sys json")).expect("parse sys json");
  assert_eq!(
    sys_json["env"]["anydb_conf_dir"].as_str(),
    Some("/srv/anydb/conf/pg")
  );
  assert_eq!(sys_json["env"]["worker_core_cnt"].as_u64(), Some(4));
  let sys_md = sys.to_markdown();
  assert!(sys_md.contains("- anydb_conf_dir: `/srv/anydb/conf/pg`"));
  assert!(sys_md.contains("- worker_core_cnt: `4`"));
  assert!(!sys_md.contains("**"));
}

#[test]
fn docker_lib_discovers_project_label_and_mapped_admin_port() {
  let lib_sh = read_to_string(docker_dir().join("lib.sh")).expect("read lib.sh");
  assert!(lib_sh.contains("label=com.docker.compose.project=${project}"));
  assert!(lib_sh.contains("docker port \"$cid\" 9187/tcp"));
}
