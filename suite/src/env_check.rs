//! Pre-benchmark environment check, QEMU guard, and report metadata.
//!
//! Runs read-only host and container checks before live `analytic`, `ycsb`, and
//! `tpcc_sysbench` runs so benchmark reports capture the exact build profile,
//! host architecture, core count, effective `--conf-dir` configuration, and
//! interference warnings. Host processes (such as external emulators) are only
//! reported and never terminated; containers running under QEMU emulation or
//! whose `/etc/anydb` configuration disagrees with `--conf-dir`, `node.nt`, or
//! `/metrics` cause the benchmark to refuse to start.

mod conf_dir;

use std::{env, fmt::Write, fs, path::Path, process, result, thread};

use hio::{
  Runtime,
  proc::{ProcSpawnDriver, SpawnOpt, StdioMode},
  watch::{ProcExitStatus, wait_proc_exit},
};
use hio_trait::PathView;
use sonic_rs::{Array, Object, Value};

pub use self::conf_dir::{ConfDirOutcome, resolve_conf_dir_request, validate_explicit_conf_dir};
use self::conf_dir::{evaluate_conf, parse_anydb_container_line};

use crate::{
  error::{Error, Result},
  work_dir::WorkDir,
};

/// Minimum free disk space in GiB before warning.
const MIN_FREE_DISK_GIB: u64 = 10;
/// Minimum `ulimit -n` before warning.
const MIN_NOFILE_LIMIT: u64 = 16_384;
/// CPU percentage threshold for flagging external interference processes.
const HIGH_CPU_PCT: f64 = 25.0;

/// Probe script executed once through `sh` via `hio`'s process driver.
/// Emits tagged lines that [`parse_probe_output`] parses deterministically.
const PROBE_SCRIPT: &str = r#"
printf 'NOFILE=%s\n' "$(ulimit -n 2>/dev/null || echo unknown)"
df_k=$(df -Pk . 2>/dev/null | awk 'NR==2 { print $4 }')
printf 'DISK_KB=%s\n' "${df_k:-unknown}"
if [ -r /sys/devices/system/cpu/cpu0/cpufreq/scaling_governor ]; then
  printf 'GOVERNOR=%s\n' "$(cat /sys/devices/system/cpu/cpu0/cpufreq/scaling_governor 2>/dev/null || echo unknown)"
fi
if [ "$(uname -s)" = "Linux" ]; then
  ps -eo pid,pcpu,comm,args --no-headers 2>/dev/null | sed 's/^/PS=/'
else
  ps -eo pid,pcpu,comm,args 2>/dev/null | sed '1d; s/^/PS=/'
fi
if command -v docker >/dev/null 2>&1; then
  printf 'DOCKER=1\n'
  expected=""
  case "$(uname -m)" in
    x86_64|amd64) expected=amd64 ;;
    aarch64|arm64) expected=arm64 ;;
  esac
  project=${COMPOSE_PROJECT_NAME:-anydb-bench}
  admin_port=${ADMIN_PORT:-9187}
  {
    docker ps --filter "label=com.docker.compose.project=${project}" --format '{{.ID}} {{.Names}}' 2>/dev/null || true
    docker ps --filter "name=^${project}" --format '{{.ID}} {{.Names}}' 2>/dev/null || true
  } | awk 'NF && !seen[$1]++' | while read -r cid name; do
    [ -n "$cid" ] || continue
    img=$(docker inspect -f '{{.Config.Image}}' "$cid" 2>/dev/null || true)
    img_arch=$(docker image inspect -f '{{.Architecture}}' "$img" 2>/dev/null || true)
    pid=$(docker inspect -f '{{.State.Pid}}' "$cid" 2>/dev/null || echo 0)
    qemu=0
    cmdline=""
    if [ "$pid" -gt 0 ] 2>/dev/null && [ -r "/proc/$pid/cmdline" ]; then
      cmdline=$(tr '\0' ' ' < "/proc/$pid/cmdline" 2>/dev/null || true)
    else
      cmdline=$(docker exec "$cid" sh -c 'tr "\0" " " < /proc/1/cmdline' 2>/dev/null || true)
    fi
    if [ -n "$cmdline" ] && printf '%s\n' "$cmdline" | grep -q 'qemu-'; then
      qemu=1
    fi
    elf_arch=""
    ep=$(docker inspect -f '{{if .Config.Entrypoint}}{{index .Config.Entrypoint 0}}{{end}}' "$cid" 2>/dev/null || true)
    case "$ep" in
      /*)
        hdr=$( { docker cp "$cid:$ep" - 2>/dev/null || true; } | { tar -xO 2>/dev/null || true; } | head -c 20 | od -An -tx1 2>/dev/null | tr -d ' \n' || true )
        case "$hdr" in
          7f454c46*3e00) elf_arch=amd64 ;;
          7f454c46*b700) elf_arch=arm64 ;;
        esac
        ;;
    esac
    printf 'CONTAINER=%s|%s|%s|%s|%s|%s\n' "$name" "$expected" "$img_arch" "$elf_arch" "$qemu" "$img"
    svc=$(docker inspect -f '{{index .Config.Labels "com.docker.compose.service"}}' "$cid" 2>/dev/null || true)
    [ "$svc" = anydb ] || continue
    mount_type=$(docker inspect -f '{{range .Mounts}}{{if eq .Destination "/etc/anydb"}}{{.Type}}{{end}}{{end}}' "$cid" 2>/dev/null || true)
    mount_src=$(docker inspect -f '{{range .Mounts}}{{if eq .Destination "/etc/anydb"}}{{.Source}}{{end}}{{end}}' "$cid" 2>/dev/null || true)
    mount_dir=0
    if [ -n "$mount_src" ] && [ -d "$mount_src" ]; then
      mount_dir=1
    fi
    cmd_line=$(docker inspect -f '{{.Path}} {{join .Args " "}}' "$cid" 2>/dev/null || true)
    conf_arg=0
    case " $cmd_line " in
      *" --conf-dir /etc/anydb "*|*" --conf-dir=/etc/anydb "*) conf_arg=1 ;;
    esac
    node_nt_ok=0
    worker_raw=""
    if [ "$mount_dir" = 1 ] && [ -f "$mount_src/node.nt" ] && [ -s "$mount_src/node.nt" ]; then
      node_nt_ok=1
      worker_raw=$(awk -v k=worker_core_cnt '
        /^[[:space:]]*#/ || /^[[:space:]]*$/ { next }
        $0 ~ "^" k ":[[:space:]]*" {
          sub("^" k ":[[:space:]]*", "", $0)
          sub(/[[:space:]]*#.*$/, "", $0)
          gsub(/^[[:space:]]+|[[:space:]]+$/, "", $0)
          if ((substr($0, 1, 1) == "\"" && substr($0, length($0), 1) == "\"") ||
              (substr($0, 1, 1) == "'"'"'" && substr($0, length($0), 1) == "'"'"'")) {
            $0 = substr($0, 2, length($0) - 2)
          }
          print $0
          exit
        }
      ' "$mount_src/node.nt" 2>/dev/null || true)
    fi
    mapped_admin=$(docker port "$cid" 9187/tcp 2>/dev/null | awk -F: 'NR==1 { print $NF }' || true)
    eff_admin_port=${mapped_admin:-$admin_port}
    observed=$(curl -fsS --max-time 2 "http://127.0.0.1:${eff_admin_port}/metrics" 2>/dev/null | awk '/^anydb_core_cnt\{role="worker"\}[[:space:]]+/ { print $2; exit }' || true)
    printf 'ANYDB_CONTAINER=%s|%s|%s|%s|%s|%s|%s|%s\n' "$name" "$mount_type" "$mount_dir" "$mount_src" "$conf_arg" "$node_nt_ok" "$worker_raw" "$observed"
  done
else
  printf 'DOCKER=0\n'
fi
"#;

/// Inputs resolved before [`PROBE_SCRIPT`] executes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProbeInput {
  /// Build profile (`perf`, `release`, or `debug`).
  pub build_profile: String,
  /// Host operating system (`linux`, `macos`, etc.).
  pub host_os: String,
  /// Host CPU architecture (`x86_64`, `aarch64`, etc.).
  pub host_arch: String,
  /// Logical CPU cores detected on the host.
  pub cpu_cores: usize,
  /// Current process id excluded from interference scanning.
  pub self_pid: u32,
  /// Explicit `--conf-dir` request resolved from the command line or env.
  pub conf_dir_request: ConfDirOutcome,
}

impl ProbeInput {
  /// Builds probe inputs without an explicit `--conf-dir` request.
  #[must_use]
  pub fn new(
    build_profile: &str,
    host_os: &str,
    host_arch: &str,
    cpu_cores: usize,
    self_pid: u32,
  ) -> Self {
    Self {
      build_profile: build_profile.to_owned(),
      host_os: host_os.to_owned(),
      host_arch: host_arch.to_owned(),
      cpu_cores,
      self_pid,
      conf_dir_request: ConfDirOutcome::Absent,
    }
  }

  /// Attaches the resolved explicit `--conf-dir` request.
  #[must_use]
  pub fn with_conf_dir_request(mut self, conf_dir_request: ConfDirOutcome) -> Self {
    self.conf_dir_request = conf_dir_request;
    self
  }
}

/// Captured environment metadata and pre-benchmark interference check summary.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EnvInfo {
  /// Build profile (`perf`, `release`, or `debug`).
  pub build_profile: String,
  /// Host operating system (`linux`, `macos`, etc.).
  pub host_os: String,
  /// Host CPU architecture (`x86_64`, `aarch64`, etc.).
  pub host_arch: String,
  /// Logical CPU cores detected on the host.
  pub cpu_cores: usize,
  /// `Some(true)` when containers verified native without QEMU, `Some(false)`
  /// when QEMU or arch mismatch was detected, `None` when no containers checked.
  pub qemu_container_clean: Option<bool>,
  /// Human-readable container architecture and QEMU check summary.
  pub qemu_detail: String,
  /// `Some(true)` when the `--conf-dir`, `node.nt`, and `/metrics` worker count
  /// verified, `Some(false)` when validation failed, `None` when unchecked.
  pub conf_valid: Option<bool>,
  /// Effective canonical `--conf-dir` directory when resolved.
  pub anydb_conf_dir: Option<String>,
  /// Effective `worker_core_cnt` declared by `node.nt`.
  pub worker_core_cnt: Option<usize>,
  /// Human-readable conf-dir and worker count validation summary.
  pub conf_detail: String,
  /// Linux CPU scaling governor when readable.
  pub cpu_governor: Option<String>,
  /// Open file descriptor soft limit (`ulimit -n`).
  pub ulimit_nofile: Option<u64>,
  /// Available disk space in GiB for the current working directory.
  pub disk_free_gib: Option<u64>,
  /// Running host `anydbd` processes reported as warnings.
  pub stale_anydbd_li: Vec<String>,
  /// High-CPU external processes or emulators reported as warnings (never killed).
  pub high_cpu_proc_li: Vec<String>,
  /// Flattened warning messages emitted during preflight checks.
  pub warning_li: Vec<String>,
  /// `false` when a container failed the native/no-QEMU or conf-dir check.
  pub passed: bool,
}

impl EnvInfo {
  /// Collects environment metadata and runs read-only interference checks.
  pub async fn run_preflight(
    rt: &Runtime,
    explicit_profile: Option<&str>,
    server_cmd_hint: Option<&str>,
  ) -> Self {
    let build_profile = detect_build_profile(explicit_profile, server_cmd_hint);
    let host_os = env::consts::OS.to_owned();
    let host_arch = env::consts::ARCH.to_owned();
    let cpu_cores = thread::available_parallelism()
      .map(usize::from)
      .unwrap_or(1);
    let conf_dir_request = validate_explicit_conf_dir(server_cmd_hint);

    let probe_text = match run_probe(rt).await {
      Ok(text) => text,
      Err(err) => {
        let conf = evaluate_conf(conf_dir_request, &[], &[]);
        return Self {
          build_profile,
          host_os,
          host_arch,
          cpu_cores,
          qemu_container_clean: None,
          qemu_detail: format!("preflight probe unavailable: {err}"),
          conf_valid: conf.valid,
          anydb_conf_dir: conf.anydb_conf_dir,
          worker_core_cnt: conf.worker_core_cnt,
          conf_detail: conf.detail,
          cpu_governor: None,
          ulimit_nofile: None,
          disk_free_gib: None,
          stale_anydbd_li: Vec::new(),
          high_cpu_proc_li: Vec::new(),
          warning_li: vec![format!("preflight probe unavailable: {err}")],
          passed: conf.valid != Some(false),
        };
      }
    };

    let input = ProbeInput::new(
      &build_profile,
      &host_os,
      &host_arch,
      cpu_cores,
      process::id(),
    )
    .with_conf_dir_request(conf_dir_request);
    parse_probe_output(&probe_text, &input)
  }

  /// Refuses to run when any `anydb-bench-*` container is under QEMU or wrong arch.
  ///
  /// # Errors
  ///
  /// Returns an input error explaining which container failed validation.
  pub fn ensure_no_qemu(&self) -> Result<()> {
    if self.qemu_container_clean == Some(false) {
      return Err(Error::Input(format!(
        "container native/no-QEMU check failed: {}",
        self.qemu_detail
      )));
    }
    Ok(())
  }

  /// Refuses to run when the native/no-QEMU or conf-dir preflight checks fail.
  ///
  /// # Errors
  ///
  /// Returns an input error explaining which preflight check failed.
  pub fn ensure_ready(&self) -> Result<()> {
    self.ensure_no_qemu()?;
    if self.conf_valid == Some(false) {
      return Err(Error::Input(format!(
        "conf-dir/worker_core_cnt check failed: {}",
        self.conf_detail
      )));
    }
    Ok(())
  }

  /// Compact one-line summary suitable for progress logs.
  #[must_use]
  pub fn summary_line(&self) -> String {
    let qemu_state = match self.qemu_container_clean {
      Some(true) => "clean",
      Some(false) => "FAIL",
      None => "unchecked",
    };
    let conf_state = match self.conf_valid {
      Some(true) => "clean",
      Some(false) => "FAIL",
      None => "unchecked",
    };
    let worker_state = self
      .worker_core_cnt
      .map_or_else(|| String::from("-"), |count| count.to_string());
    format!(
      "env: profile={} os={} arch={} cores={} qemu={} conf={} conf_dir={} worker_core_cnt={} warnings={}",
      self.build_profile,
      self.host_os,
      self.host_arch,
      self.cpu_cores,
      qemu_state,
      conf_state,
      self.anydb_conf_dir.as_deref().unwrap_or("-"),
      worker_state,
      self.warning_li.len()
    )
  }

  /// Encodes this environment summary as a JSON object.
  #[must_use]
  pub fn to_value(&self) -> Value {
    let mut obj = Object::new();
    obj.insert("build_profile", self.build_profile.as_str());
    obj.insert("host_os", self.host_os.as_str());
    obj.insert("host_arch", self.host_arch.as_str());
    obj.insert("cpu_cores", u64::try_from(self.cpu_cores).unwrap_or(0));
    match self.qemu_container_clean {
      Some(flag) => {
        obj.insert("qemu_container_clean", flag);
      }
      None => {
        obj.insert("qemu_container_clean", Value::new_null());
      }
    }
    obj.insert("qemu_detail", self.qemu_detail.as_str());
    match self.conf_valid {
      Some(flag) => {
        obj.insert("conf_valid", flag);
      }
      None => {
        obj.insert("conf_valid", Value::new_null());
      }
    }
    match &self.anydb_conf_dir {
      Some(dir) => {
        obj.insert("anydb_conf_dir", dir.as_str());
      }
      None => {
        obj.insert("anydb_conf_dir", Value::new_null());
      }
    }
    match self.worker_core_cnt {
      Some(count) => {
        obj.insert("worker_core_cnt", u64::try_from(count).unwrap_or(0));
      }
      None => {
        obj.insert("worker_core_cnt", Value::new_null());
      }
    }
    obj.insert("conf_detail", self.conf_detail.as_str());
    match &self.cpu_governor {
      Some(gov) => {
        obj.insert("cpu_governor", gov.as_str());
      }
      None => {
        obj.insert("cpu_governor", Value::new_null());
      }
    }
    match self.ulimit_nofile {
      Some(limit) => {
        obj.insert("ulimit_nofile", limit);
      }
      None => {
        obj.insert("ulimit_nofile", Value::new_null());
      }
    }
    match self.disk_free_gib {
      Some(gib) => {
        obj.insert("disk_free_gib", gib);
      }
      None => {
        obj.insert("disk_free_gib", Value::new_null());
      }
    }
    let mut stale = Array::new();
    for item in &self.stale_anydbd_li {
      stale.push(item.as_str());
    }
    obj.insert("stale_anydbd_li", stale);
    let mut high_cpu = Array::new();
    for item in &self.high_cpu_proc_li {
      high_cpu.push(item.as_str());
    }
    obj.insert("high_cpu_proc_li", high_cpu);
    let mut warnings = Array::new();
    for item in &self.warning_li {
      warnings.push(item.as_str());
    }
    obj.insert("warning_li", warnings);
    obj.insert("passed", self.passed);
    obj.into_value()
  }

  /// Appends a Markdown metadata section (without bold markup).
  pub fn write_markdown(&self, out: &mut String) {
    let _ = writeln!(out, "## Environment");
    let _ = writeln!(out);
    let qemu_state = match self.qemu_container_clean {
      Some(true) => "clean",
      Some(false) => "FAIL",
      None => "unchecked",
    };
    let conf_state = match self.conf_valid {
      Some(true) => "clean",
      Some(false) => "FAIL",
      None => "unchecked",
    };
    let worker_state = self
      .worker_core_cnt
      .map_or_else(|| String::from("unchecked"), |count| count.to_string());
    let _ = writeln!(
      out,
      "- build_profile: `{}`\n- host_os: `{}`\n- host_arch: `{}`\n- cpu_cores: `{}`\n- container_qemu: `{}` ({})\n- anydb_conf_dir: `{}`\n- worker_core_cnt: `{}`\n- conf_valid: `{}`\n- conf_detail: {}",
      self.build_profile,
      self.host_os,
      self.host_arch,
      self.cpu_cores,
      qemu_state,
      self.qemu_detail,
      self.anydb_conf_dir.as_deref().unwrap_or("unchecked"),
      worker_state,
      conf_state,
      self.conf_detail
    );
    if let Some(gov) = &self.cpu_governor {
      let _ = writeln!(out, "- cpu_governor: `{gov}`");
    }
    if let Some(limit) = self.ulimit_nofile {
      let _ = writeln!(out, "- ulimit_nofile: `{limit}`");
    }
    if let Some(gib) = self.disk_free_gib {
      let _ = writeln!(out, "- disk_free_gib: `{gib}`");
    }
    if !self.warning_li.is_empty() {
      let _ = writeln!(out, "- warnings:");
      for warn in &self.warning_li {
        let _ = writeln!(out, "  - {warn}");
      }
    }
    let _ = writeln!(out);
  }
}

/// Resolves the active build profile (`perf`, `release`, or `debug`).
#[must_use]
pub fn detect_build_profile(explicit: Option<&str>, server_cmd_hint: Option<&str>) -> String {
  if let Some(raw) = explicit.map(str::trim).filter(|val| !val.is_empty()) {
    return raw.to_owned();
  }
  if let Ok(env_profile) = env::var("ANYDB_BUILD_PROFILE") {
    let trimmed = env_profile.trim();
    if !trimmed.is_empty() {
      return trimmed.to_owned();
    }
  }
  if let Some(hint) = server_cmd_hint {
    if hint.contains("/perf/") || hint.contains("target/perf") {
      return String::from("perf");
    }
    if hint.contains("/release/") || hint.contains("target/release") {
      return String::from("release");
    }
    if hint.contains("/debug/") || hint.contains("target/debug") {
      return String::from("debug");
    }
  }
  if cfg!(debug_assertions) {
    String::from("debug")
  } else {
    String::from("release")
  }
}

/// Spawns [`PROBE_SCRIPT`] via `hio`'s process driver and captures stdout.
async fn run_probe(rt: &Runtime) -> Result<String> {
  let work_dir = WorkDir::create(&env::temp_dir(), "anydb-env-check")?;
  let out_path = work_dir.file("probe.txt");
  let script = format!(
    "exec sh -c {} > {} 2>/dev/null",
    shell_quote(PROBE_SCRIPT),
    shell_quote(&out_path.to_string_lossy())
  );
  let arg_li = [PathView::new(b"-c"), PathView::new(script.as_bytes())];
  let opt = SpawnOpt::new()
    .with_arg_li(&arg_li)
    .with_stdin(StdioMode::Null)
    .with_stdout(StdioMode::Null)
    .with_stderr(StdioMode::Null);
  let spawned = rt
    .driver()
    .proc_spawn(PathView::from(Path::new("sh")), &opt, &[])
    .map_err(|err| Error::Input(format!("spawn env probe: {err}")))?;
  match wait_proc_exit(spawned.pid).await {
    Ok(ProcExitStatus::Exited(0)) => {
      fs::read_to_string(&out_path).map_err(|err| Error::Input(format!("read env probe: {err}")))
    }
    Ok(ProcExitStatus::Exited(code)) => Err(Error::Input(format!("env probe exited with {code}"))),
    Ok(ProcExitStatus::Signaled(sig)) => {
      Err(Error::Input(format!("env probe killed by signal {sig}")))
    }
    Err(err) => Err(Error::Input(format!("wait env probe: {err}"))),
  }
}

/// Parses tagged output emitted by [`PROBE_SCRIPT`] into [`EnvInfo`].
#[must_use]
pub fn parse_probe_output(text: &str, input: &ProbeInput) -> EnvInfo {
  let mut ulimit_nofile = None;
  let mut disk_free_gib = None;
  let mut cpu_governor = None;
  let mut docker_available = false;
  let mut ps_line_li = Vec::new();
  let mut container_ok_li = Vec::new();
  let mut container_fail_li = Vec::new();
  let mut anydb_fail_li = Vec::new();
  let mut anydb_container_li = Vec::new();

  for line in text.lines() {
    if let Some(val) = line.strip_prefix("NOFILE=") {
      ulimit_nofile = val.trim().parse::<u64>().ok();
    } else if let Some(val) = line.strip_prefix("DISK_KB=") {
      disk_free_gib = parse_disk_kb_to_gib(val);
    } else if let Some(val) = line.strip_prefix("GOVERNOR=") {
      let trimmed = val.trim();
      if !trimmed.is_empty() && trimmed != "unknown" {
        cpu_governor = Some(trimmed.to_owned());
      }
    } else if let Some(val) = line.strip_prefix("DOCKER=") {
      docker_available = val.trim() == "1";
    } else if let Some(val) = line.strip_prefix("PS=") {
      ps_line_li.push(val);
    } else if let Some(val) = line.strip_prefix("CONTAINER=") {
      match parse_container_line(val) {
        Ok(name) => container_ok_li.push(name),
        Err(reason) => container_fail_li.push(reason),
      }
    } else if let Some(val) = line.strip_prefix("ANYDB_CONTAINER=") {
      match parse_anydb_container_line(val) {
        Ok(container) => anydb_container_li.push(container),
        Err(reason) => anydb_fail_li.push(reason),
      }
    }
  }

  let (stale_anydbd_li, high_cpu_proc_li) = scan_ps_lines(&ps_line_li, input.self_pid);
  let mut warning_li = Vec::new();

  if let Some(limit) = ulimit_nofile
    && limit < MIN_NOFILE_LIMIT
  {
    warning_li.push(format!("ulimit -n ({limit}) < {MIN_NOFILE_LIMIT}"));
  }
  if let Some(gib) = disk_free_gib
    && gib < MIN_FREE_DISK_GIB
  {
    warning_li.push(format!("free disk ({gib} GiB) < {MIN_FREE_DISK_GIB} GiB"));
  }
  if let Some(gov) = &cpu_governor
    && gov != "performance"
  {
    warning_li.push(format!("CPU governor is '{gov}' (prefer 'performance')"));
  }
  if !stale_anydbd_li.is_empty() {
    warning_li.push(format!(
      "running anydbd process(es): {}",
      stale_anydbd_li.join(", ")
    ));
  }
  if !high_cpu_proc_li.is_empty() {
    warning_li.push(format!(
      "external high-CPU/emulator process(es) (not killed): {}",
      high_cpu_proc_li.join(", ")
    ));
  }

  let (qemu_container_clean, qemu_detail, qemu_passed) = if !container_fail_li.is_empty() {
    (Some(false), container_fail_li.join("; "), false)
  } else if !container_ok_li.is_empty() {
    (
      Some(true),
      format!("native clean: {}", container_ok_li.join(", ")),
      true,
    )
  } else if docker_available {
    (
      None,
      String::from("no running anydb-bench containers"),
      true,
    )
  } else {
    (None, String::from("docker unavailable"), true)
  };

  let conf = evaluate_conf(
    input.conf_dir_request.clone(),
    &anydb_fail_li,
    &anydb_container_li,
  );
  let passed = qemu_passed && conf.valid != Some(false);

  EnvInfo {
    build_profile: input.build_profile.clone(),
    host_os: input.host_os.clone(),
    host_arch: input.host_arch.clone(),
    cpu_cores: input.cpu_cores,
    qemu_container_clean,
    qemu_detail,
    conf_valid: conf.valid,
    anydb_conf_dir: conf.anydb_conf_dir,
    worker_core_cnt: conf.worker_core_cnt,
    conf_detail: conf.detail,
    cpu_governor,
    ulimit_nofile,
    disk_free_gib,
    stale_anydbd_li,
    high_cpu_proc_li,
    warning_li,
    passed,
  }
}

/// Converts KiB reported by `df -Pk` into whole GiB.
fn parse_disk_kb_to_gib(raw: &str) -> Option<u64> {
  raw.trim().parse::<u64>().ok().map(|kb| kb / 1_048_576)
}

/// Validates one `CONTAINER=name|expected|img_arch|elf_arch|qemu|img` line.
fn parse_container_line(raw: &str) -> result::Result<String, String> {
  let parts: Vec<&str> = raw.split('|').collect();
  if parts.len() < 6 {
    return Err(format!("malformed container check line: {raw}"));
  }
  let (name, expected, img_arch, elf_arch, qemu, img) =
    (parts[0], parts[1], parts[2], parts[3], parts[4], parts[5]);
  if qemu == "1" {
    return Err(format!("{name} ({img}) is running under QEMU emulation"));
  }
  if !expected.is_empty() && img_arch != expected {
    return Err(format!(
      "{name} ({img}) arch={img_arch} does not match host arch={expected}"
    ));
  }
  if !expected.is_empty() && !elf_arch.is_empty() && elf_arch != expected {
    return Err(format!(
      "{name} ({img}) entrypoint ELF arch={elf_arch} does not match host arch={expected}"
    ));
  }
  Ok(name.to_owned())
}

/// Scans `ps -eo pid,pcpu,comm,args` lines for stale `anydbd` and high-CPU or
/// emulator processes without terminating anything.
fn scan_ps_lines(line_li: &[&str], self_pid: u32) -> (Vec<String>, Vec<String>) {
  let mut stale_anydbd_li = Vec::new();
  let mut high_cpu_proc_li = Vec::new();

  for raw in line_li {
    let mut parts = raw.split_whitespace();
    let (Some(pid_str), Some(cpu_str), Some(comm)) = (parts.next(), parts.next(), parts.next())
    else {
      continue;
    };
    let Ok(pid) = pid_str.parse::<u32>() else {
      continue;
    };
    if pid == self_pid {
      continue;
    }
    let args: Vec<&str> = parts.collect();
    let cmdline_head = args.first().copied().unwrap_or(comm);
    let cpu_pct = cpu_str.parse::<f64>().unwrap_or(0.0);

    let is_anydbd =
      comm == "anydbd" || cmdline_head == "anydbd" || cmdline_head.ends_with("/anydbd");
    if is_anydbd {
      stale_anydbd_li.push(format!("{pid}:{cpu_pct:.1}%:{cmdline_head}"));
    }
    if cpu_pct >= HIGH_CPU_PCT || raw.contains("qemu-system-") {
      high_cpu_proc_li.push(format!("{pid}:{cpu_pct:.1}%:{comm}"));
    }
  }
  (stale_anydbd_li, high_cpu_proc_li)
}

/// Single-quotes a shell argument safely.
fn shell_quote(text: &str) -> String {
  let mut out = String::with_capacity(text.len() + 2);
  out.push('\'');
  for ch in text.chars() {
    if ch == '\'' {
      out.push_str("'\\''");
    } else {
      out.push(ch);
    }
  }
  out.push('\'');
  out
}
