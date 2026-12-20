//! Pre-benchmark environment check, QEMU guard, and report metadata.
//!
//! Runs read-only host and container checks before live `analytic` and `ycsb`
//! comparisons so benchmark reports capture the exact build profile, host
//! architecture, core count, and interference warnings. Host processes (such
//! as external emulators) are only reported and never terminated; containers
//! running under QEMU emulation cause the benchmark to refuse to start.

use std::{env, fmt::Write, fs, path::Path, process, result, thread};

use hio::{
  Runtime,
  proc::{ProcSpawnDriver, SpawnOpt, StdioMode},
  watch::{ProcExitStatus, wait_proc_exit},
};
use hio_trait::PathView;
use sonic_rs::{Array, Object, Value};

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
  docker ps --filter 'name=^anydb-bench' --format '{{.ID}} {{.Names}}' 2>/dev/null | while read -r cid name; do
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
  done
else
  printf 'DOCKER=0\n'
fi
"#;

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
  /// `false` only when a container failed the native/no-QEMU check.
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

    let probe_text = match run_probe(rt).await {
      Ok(text) => text,
      Err(err) => {
        return Self {
          build_profile,
          host_os,
          host_arch,
          cpu_cores,
          qemu_container_clean: None,
          qemu_detail: format!("preflight probe unavailable: {err}"),
          cpu_governor: None,
          ulimit_nofile: None,
          disk_free_gib: None,
          stale_anydbd_li: Vec::new(),
          high_cpu_proc_li: Vec::new(),
          warning_li: vec![format!("preflight probe unavailable: {err}")],
          passed: true,
        };
      }
    };

    parse_probe_output(
      &probe_text,
      build_profile,
      host_os,
      host_arch,
      cpu_cores,
      process::id(),
    )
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

  /// Compact one-line summary suitable for progress logs.
  #[must_use]
  pub fn summary_line(&self) -> String {
    let qemu_state = match self.qemu_container_clean {
      Some(true) => "clean",
      Some(false) => "FAIL",
      None => "unchecked",
    };
    format!(
      "env: profile={} os={} arch={} cores={} qemu={} warnings={}",
      self.build_profile,
      self.host_os,
      self.host_arch,
      self.cpu_cores,
      qemu_state,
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
    let _ = writeln!(
      out,
      "- build_profile: `{}`\n- host_os: `{}`\n- host_arch: `{}`\n- cpu_cores: `{}`\n- container_qemu: `{}` ({})",
      self.build_profile,
      self.host_os,
      self.host_arch,
      self.cpu_cores,
      qemu_state,
      self.qemu_detail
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
pub fn parse_probe_output(
  text: &str,
  build_profile: String,
  host_os: String,
  host_arch: String,
  cpu_cores: usize,
  self_pid: u32,
) -> EnvInfo {
  let mut ulimit_nofile = None;
  let mut disk_free_gib = None;
  let mut cpu_governor = None;
  let mut docker_available = false;
  let mut ps_line_li = Vec::new();
  let mut container_ok_li = Vec::new();
  let mut container_fail_li = Vec::new();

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
    }
  }

  let (stale_anydbd_li, high_cpu_proc_li) = scan_ps_lines(&ps_line_li, self_pid);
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

  let (qemu_container_clean, qemu_detail, passed) = if !container_fail_li.is_empty() {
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

  EnvInfo {
    build_profile,
    host_os,
    host_arch,
    cpu_cores,
    qemu_container_clean,
    qemu_detail,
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

#[cfg(test)]
mod tests {
  use super::*;

  #[test]
  fn build_profile_prefers_explicit_then_hint() {
    assert_eq!(
      detect_build_profile(Some("perf"), Some("/tmp/target/release/anydbd")),
      "perf"
    );
    assert_eq!(
      detect_build_profile(
        None,
        Some("/home/u/anydb/target/x86_64-unknown-linux-gnu/perf/anydbd")
      ),
      "perf"
    );
    assert_eq!(
      detect_build_profile(None, Some("../anydb/target/release/anydbd")),
      "release"
    );
    assert_eq!(
      detect_build_profile(None, Some("../anydb/target/debug/anydbd")),
      "debug"
    );
  }

  #[test]
  fn parse_probe_detects_warnings_and_clean_containers() {
    let sample = "\
NOFILE=8192
DISK_KB=5242880
GOVERNOR=powersave
DOCKER=1
PS=101 0.5 anydbd /tmp/anydbd -c anydb.nt
PS=202 2.0 qemu-system-x86 qemu-system-x86_64-headless -avd test
PS=303 80.0 rustc rustc foo.rs
PS=999 99.0 analytic ./analytic
CONTAINER=anydb-bench-pd|amd64|amd64|amd64|0|anydb/pd:tag
CONTAINER=anydb-bench-tikv|amd64|amd64|amd64|0|anydb/tikv:tag
";
    let info = parse_probe_output(
      sample,
      String::from("perf"),
      String::from("linux"),
      String::from("x86_64"),
      32,
      999,
    );
    assert!(info.passed);
    assert!(info.ensure_no_qemu().is_ok());
    assert_eq!(info.qemu_container_clean, Some(true));
    assert_eq!(info.ulimit_nofile, Some(8192));
    assert_eq!(info.disk_free_gib, Some(5));
    assert_eq!(info.cpu_governor.as_deref(), Some("powersave"));
    assert_eq!(info.stale_anydbd_li.len(), 1);
    assert_eq!(info.high_cpu_proc_li.len(), 2);
    assert!(info.warning_li.iter().any(|w| w.contains("ulimit -n")));
    assert!(info.warning_li.iter().any(|w| w.contains("free disk")));
    assert!(info.warning_li.iter().any(|w| w.contains("powersave")));
    assert!(info.warning_li.iter().any(|w| w.contains("anydbd")));
    assert!(info.warning_li.iter().any(|w| w.contains("high-CPU")));

    let mut md = String::new();
    info.write_markdown(&mut md);
    assert!(md.contains("build_profile: `perf`"));
    assert!(!md.contains("**"));
  }

  #[test]
  fn parse_probe_rejects_qemu_and_arch_mismatch() {
    let sample_qemu = "\
DOCKER=1
CONTAINER=anydb-bench-pd|amd64|amd64|amd64|1|anydb/pd:tag
";
    let info = parse_probe_output(
      sample_qemu,
      String::from("release"),
      String::from("linux"),
      String::from("x86_64"),
      16,
      1,
    );
    assert!(!info.passed);
    assert_eq!(info.qemu_container_clean, Some(false));
    assert!(info.ensure_no_qemu().is_err());

    let sample_mismatch = "\
DOCKER=1
CONTAINER=anydb-bench-tikv|arm64|amd64|amd64|0|anydb/tikv:tag
";
    let info2 = parse_probe_output(
      sample_mismatch,
      String::from("release"),
      String::from("macos"),
      String::from("aarch64"),
      8,
      1,
    );
    assert!(!info2.passed);
    assert!(info2.qemu_detail.contains("does not match"));
  }
}
