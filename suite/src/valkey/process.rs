//! Process, artifact and gate helpers of the Valkey runner.
//!
//! Every child is spawned through the `hio` process contract, so the runner
//! owns its lifetime and can stop it on any exit path. The module also
//! resolves and hashes the measured binary, reads the repository state, and
//! publishes a passing report only after every assertion held.

use core::result::Result as CoreResult;
use std::{
  env, fs,
  io::{self, Write},
  net::{TcpStream, ToSocketAddrs},
  path::{Path, PathBuf},
  time::{Duration, Instant},
};

use hio::{
  Runtime,
  proc::{ProcSignal, ProcSpawnDriver, SpawnOpt, StdioMode},
  time::{sleep, timeout},
  watch::{ProcExitStatus, wait_proc_exit},
};
use hio_trait::PathView;

use super::{
  invocation::{BaselineOption, Plan},
  plan::{
    BuildRecord, DEFAULT_GO_YCSB_SRC, DEFAULT_MEMTIER_SRC, ImageRecord, SERVER_CONFIG_FILE,
    binary_profile, read_inline_value_max_byte, require_release, shell_quote,
  },
  report::ValkeyReport,
  run::{
    BUILD_GO_YCSB, BUILD_MEMTIER, COMPOSE_FILE, COMPOSE_PROJECT, DEFAULT_ANYDB_CMD, ENV_FILE,
    RunOpt, is_baseline_path,
  },
};

/// Poll interval while waiting for a server port.
const SERVER_POLL_INTERVAL: Duration = Duration::from_millis(200);
/// Connect timeout of one readiness probe.
const PROBE_TIMEOUT: Duration = Duration::from_millis(200);

/// Runs one benchmark process and requires a clean exit.
pub(super) async fn run_process(
  rt: &Runtime,
  program: &Path,
  arg_li: &[String],
  label: &str,
) -> CoreResult<(), String> {
  let pid = spawn(
    rt,
    program,
    arg_li,
    StdioMode::Null,
    StdioMode::Inherit,
    &[],
  )?;
  match wait_proc_exit(pid).await {
    Ok(ProcExitStatus::Exited(0)) => Ok(()),
    Ok(ProcExitStatus::Exited(code)) => {
      Err(format!("{label} {} exited with {code}", program.display()))
    }
    Ok(ProcExitStatus::Signaled(signal)) => Err(format!(
      "{label} {} was killed by signal {signal}",
      program.display()
    )),
    Err(err) => Err(format!("{label} wait: {err}")),
  }
}

/// Runs one `sh -c` script and requires a clean exit.
pub(super) async fn run_shell(
  rt: &Runtime,
  script: &str,
  inherit_stdout: bool,
) -> CoreResult<(), String> {
  let stdout = if inherit_stdout {
    StdioMode::Inherit
  } else {
    StdioMode::Null
  };
  let arg_li = [String::from("-c"), String::from(script)];
  let pid = spawn(
    rt,
    Path::new("sh"),
    &arg_li,
    stdout,
    StdioMode::Inherit,
    &[],
  )?;
  match wait_proc_exit(pid).await {
    Ok(ProcExitStatus::Exited(0)) => Ok(()),
    Ok(ProcExitStatus::Exited(code)) => Err(format!("`{script}` exited with {code}")),
    Ok(ProcExitStatus::Signaled(signal)) => {
      Err(format!("`{script}` was killed by signal {signal}"))
    }
    Err(err) => Err(format!("`{script}` wait: {err}")),
  }
}

/// Spawns one child through the `hio` process contract.
pub(super) fn spawn(
  rt: &Runtime,
  program: &Path,
  arg_li: &[String],
  stdout: StdioMode,
  stderr: StdioMode,
  env_li: &[(PathView<'_>, PathView<'_>)],
) -> CoreResult<u32, String> {
  let view_li: Vec<PathView<'_>> = arg_li
    .iter()
    .map(|arg| PathView::new(arg.as_bytes()))
    .collect();
  let opt = SpawnOpt::new()
    .with_arg_li(&view_li)
    .with_env_li(env_li)
    .with_stdin(StdioMode::Null)
    .with_stdout(stdout)
    .with_stderr(stderr);
  rt.driver()
    .proc_spawn(PathView::from(program), &opt, &[])
    .map(|spawned| spawned.pid)
    .map_err(|err| format!("spawn {}: {err}", program.display()))
}

/// Starts a server command as `sh -c "exec ..."`, so the pid is the server.
pub(super) fn spawn_server(
  rt: &Runtime,
  cmd: &str,
  env_li: &[(PathView<'_>, PathView<'_>)],
) -> CoreResult<u32, String> {
  let arg_li = [String::from("-c"), format!("exec {cmd}")];
  spawn(
    rt,
    Path::new("sh"),
    &arg_li,
    StdioMode::Null,
    StdioMode::Inherit,
    env_li,
  )
}

/// Waits until `host:port` accepts a TCP connection.
pub(super) async fn wait_ready(
  host: &str,
  port: u16,
  pid: u32,
  ready_timeout: Duration,
) -> CoreResult<(), String> {
  let started = Instant::now();
  loop {
    if (host, port).to_socket_addrs().is_ok_and(|addr_li| {
      addr_li
        .into_iter()
        .any(|addr| TcpStream::connect_timeout(&addr, PROBE_TIMEOUT).is_ok())
    }) {
      return Ok(());
    }
    if started.elapsed() >= ready_timeout {
      return Err(format!(
        "server {host}:{port} (pid {pid}) did not accept connections"
      ));
    }
    if timeout(Duration::from_millis(1), wait_proc_exit(pid))
      .await
      .is_ok()
    {
      return Err(format!(
        "server {host}:{port} (pid {pid}) exited before accepting connections"
      ));
    }
    sleep(SERVER_POLL_INTERVAL).await;
  }
}

/// Binary facts recorded beside every reported sample.
#[derive(Debug, Clone)]
pub struct BinaryProbe {
  /// Canonical binary path.
  pub path: String,
  /// `release`, `debug` or `custom`.
  pub profile: &'static str,
  /// Lowercase SHA-256 of the binary.
  pub sha256: String,
  /// File size in bytes.
  pub byte: u64,
}

/// Resolves the binary named by the first shell word of `cmd`.
#[must_use]
pub fn command_binary(cmd: &str) -> Option<PathBuf> {
  cmd.split_whitespace().next().map(PathBuf::from)
}

/// Canonicalizes and hashes one anydbd binary.
///
/// # Errors
///
/// Returns a structured error when the path cannot be resolved or read.
pub fn probe_binary(path: &Path) -> CoreResult<BinaryProbe, String> {
  let path = fs::canonicalize(path)
    .map_err(|err| format!("baseline_rejected: anydbd {}: {err}", path.display()))?;
  let data = fs::read(&path)
    .map_err(|err| format!("baseline_rejected: anydbd {}: {err}", path.display()))?;
  Ok(BinaryProbe {
    profile: binary_profile(&path),
    path: path.to_string_lossy().into_owned(),
    sha256: sha256_hex(&data),
    byte: data.len() as u64,
  })
}

/// Returns `HEAD` and whether the working tree is clean.
///
/// # Errors
///
/// Returns a failure when `git` cannot be executed or read.
pub(super) async fn git_evidence(
  rt: &Runtime,
  work_dir: &Path,
) -> CoreResult<(String, bool), String> {
  let head_path = work_dir.join("git-head.txt");
  run_shell(
    rt,
    &format!(
      "git rev-parse HEAD > {}",
      shell_quote(&head_path.to_string_lossy())
    ),
    false,
  )
  .await?;
  let head =
    fs::read_to_string(&head_path).map_err(|err| format!("read {}: {err}", head_path.display()))?;
  let status_path = work_dir.join("git-status.txt");
  run_shell(
    rt,
    &format!(
      "git status --porcelain > {}",
      shell_quote(&status_path.to_string_lossy())
    ),
    false,
  )
  .await?;
  let status = fs::read_to_string(&status_path)
    .map_err(|err| format!("read {}: {err}", status_path.display()))?;
  Ok((head.trim().to_owned(), status.trim().is_empty()))
}

/// Reads `/proc/sys/kernel/perf_event_paranoid`.
///
/// # Errors
///
/// Returns a failure when the kernel setting cannot be read.
pub(super) fn read_perf_event_paranoid() -> CoreResult<i32, String> {
  fs::read_to_string("/proc/sys/kernel/perf_event_paranoid")
    .map_err(|err| format!("read perf_event_paranoid: {err}"))?
    .trim()
    .parse()
    .map_err(|err| format!("parse perf_event_paranoid: {err}"))
}

/// Captures one `perf report --header-only` document.
///
/// # Errors
///
/// Returns a failure when `perf` cannot run or its output cannot be read.
pub(super) async fn perf_header(
  rt: &Runtime,
  data_path: &Path,
  work_dir: &Path,
) -> CoreResult<String, String> {
  let out_path = work_dir.join("perf-header.txt");
  let script = format!(
    "perf report --header-only -i {} > {}",
    shell_quote(&data_path.to_string_lossy()),
    shell_quote(&out_path.to_string_lossy())
  );
  run_shell(rt, &script, false).await?;
  fs::read_to_string(&out_path).map_err(|err| format!("read {}: {err}", out_path.display()))
}

/// Publishes a passing report or writes a failed diagnostic beside the run.
///
/// The published path is touched only after every assertion passed. A failed
/// run leaves `valkey-diagnostic-*` files in `work_dir` and never creates,
/// truncates or overwrites the requested report base.
///
/// # Errors
///
/// Returns a failure for a rejected report or an unreadable artifact.
pub(super) fn publish_report(
  base: &str,
  report: &ValkeyReport,
  work_dir: &Path,
  profile_dir: &Path,
) -> CoreResult<(), String> {
  if !report.passed() {
    let diag = work_dir.join(format!("valkey-diagnostic-{}", report.generated_unix_s));
    write_pair(&diag.to_string_lossy(), report)?;
    return Err(format!(
      "Valkey comparison assertions failed; diagnostic report {} and {}.md",
      diag.display(),
      diag.display()
    ));
  }
  let mut published = report.clone();
  if profile_dir.is_dir() {
    let perf_base = format!("{base}.perf");
    let perf_dir = Path::new(&perf_base);
    let staging = PathBuf::from(format!("{perf_base}.tmp"));
    if staging.exists() {
      fs::remove_dir_all(&staging).map_err(|err| format!("remove {}: {err}", staging.display()))?;
    }
    copy_dir(profile_dir, &staging)?;
    if perf_dir.exists() {
      fs::remove_dir_all(perf_dir)
        .map_err(|err| format!("remove {}: {err}", perf_dir.display()))?;
    }
    fs::rename(&staging, perf_dir).map_err(|err| format!("rename {}: {err}", staging.display()))?;
    for row in &mut published.profile_li {
      let name = Path::new(&row.hotspot_path)
        .file_name()
        .map_or_else(String::new, |name| name.to_string_lossy().into_owned());
      row.hotspot_path = perf_dir.join(name).to_string_lossy().into_owned();
    }
  }
  write_pair(base, &published)
}

/// Writes the JSON and Markdown projections of `report`.
fn write_pair(base: &str, report: &ValkeyReport) -> CoreResult<(), String> {
  let json = report.to_json().map_err(|err| err.to_string())?;
  atomic_write(&format!("{base}.json"), json.as_bytes())?;
  atomic_write(&format!("{base}.md"), report.to_markdown().as_bytes())
}

/// Writes one file through a sibling temporary path.
fn atomic_write(path: &str, data: &[u8]) -> CoreResult<(), String> {
  let target = Path::new(path);
  if let Some(parent) = target.parent()
    && !parent.as_os_str().is_empty()
  {
    fs::create_dir_all(parent).map_err(|err| format!("mkdir {}: {err}", parent.display()))?;
  }
  let tmp = format!("{path}.tmp");
  fs::write(&tmp, data).map_err(|err| format!("write {tmp}: {err}"))?;
  fs::rename(&tmp, target).map_err(|err| format!("rename {tmp}: {err}"))
}

/// Copies the regular files of one flat directory.
fn copy_dir(src: &Path, dst: &Path) -> CoreResult<(), String> {
  fs::create_dir_all(dst).map_err(|err| format!("mkdir {}: {err}", dst.display()))?;
  for entry in fs::read_dir(src).map_err(|err| format!("read {}: {err}", src.display()))? {
    let entry = entry.map_err(|err| format!("read {}: {err}", src.display()))?;
    if entry
      .file_type()
      .map_err(|err| format!("stat {}: {err}", entry.path().display()))?
      .is_file()
    {
      fs::copy(entry.path(), dst.join(entry.file_name()))
        .map_err(|err| format!("copy {}: {err}", entry.path().display()))?;
    }
  }
  Ok(())
}

/// How long an already running server may take to accept connections.
const SERVER_READY_TIMEOUT: Duration = Duration::from_secs(180);
/// How long one owned anydbd attempt may take to accept connections.
const SERVER_START_TIMEOUT: Duration = Duration::from_secs(60);
/// Attempts granted to an owned anydbd before the run fails.
const SERVER_START_ATTEMPT_CNT: u32 = 3;
/// Pause between two anydbd start attempts.
const SERVER_START_RETRY_DELAY: Duration = Duration::from_secs(2);
/// Grace period between `SIGTERM` and `SIGKILL` on a child.
const STOP_TIMEOUT: Duration = Duration::from_secs(10);
/// Fallback PD image tag of the checked-in Compose environment file.
const DEFAULT_PD_TAG: &str = "v9.0.0-beta.1";
/// Fallback TiKV image tag of the checked-in Compose environment file.
const DEFAULT_TIKV_TAG: &str = "v9.0.0-beta.1";

/// Facts that must be fixed before any measurement starts.
pub(super) struct Gate {
  /// Whether the requested output belongs to the published baseline.
  pub(super) is_baseline: bool,
  /// Build facts of the measured daemon.
  pub(super) build: BuildRecord,
  /// Image facts; the digests are filled once the images are present.
  pub(super) image: ImageRecord,
  /// Inline ceiling shared with the daemon configuration.
  pub(super) inline_max_byte: u64,
}

/// Validates every gate before any measurement starts.
pub(super) async fn prepare_gate(
  rt: &Runtime,
  opt: &RunOpt,
  plan: &Plan,
  work_dir: &Path,
) -> CoreResult<Gate, String> {
  let base = report_base(&opt.out);
  let is_baseline = is_baseline_path(&base);
  let inline_max_byte = read_inline_value_max_byte(Path::new(SERVER_CONFIG_FILE))
    .map_err(|err| format!("baseline_rejected: {err}"))?;
  let pd_tag = env::var("PD_TAG").unwrap_or_else(|_| String::from(DEFAULT_PD_TAG));
  let tikv_tag = env::var("TIKV_TAG").unwrap_or_else(|_| String::from(DEFAULT_TIKV_TAG));
  if is_baseline {
    plan
      .baseline_parity(
        &BaselineOption {
          is_smoke: opt.is_smoke,
          skip_memtier: opt.skip_memtier,
          skip_ycsb: opt.skip_ycsb,
          skip_invariant: opt.skip_invariant,
          skip_idle: opt.skip_idle,
          flame_anydb: opt.flame.covers_anydb(),
        },
        &pd_tag,
        &tikv_tag,
      )
      .map_err(|err| format!("baseline_rejected: {err}"))?;
  }
  let probe = probe_binary(&anydbd_binary(opt)?)?;
  if is_baseline {
    require_release(probe.profile)?;
  }
  let (git_head, git_status_clean) = if is_baseline {
    git_evidence(rt, work_dir).await?
  } else {
    (String::new(), true)
  };
  if is_baseline && !git_status_clean {
    return Err(String::from(
      "baseline_rejected: git status --porcelain is not empty",
    ));
  }
  validate_tool_input(opt, plan)?;
  Ok(Gate {
    is_baseline,
    build: BuildRecord {
      build_profile: String::from(probe.profile),
      binary_path: probe.path,
      binary_sha256: probe.sha256,
      binary_byte: probe.byte,
      git_head,
      git_status_clean,
      anydbd_pid: opt.anydbd_pid,
    },
    image: ImageRecord {
      pd_tag,
      tikv_tag,
      valkey_image: String::from(super::plan::VALKEY_IMAGE),
      kvrocks_image: String::from(super::plan::KVROCKS_IMAGE),
      valkey_digest: String::new(),
      kvrocks_digest: String::new(),
      cpu_cnt: super::plan::CPU_CNT,
    },
    inline_max_byte,
  })
}

/// Resolves the measured anydbd binary from the command or the adopted pid.
fn anydbd_binary(opt: &RunOpt) -> CoreResult<PathBuf, String> {
  if let Some(pid) = opt.anydbd_pid {
    return fs::read_link(format!("/proc/{pid}/exe"))
      .map_err(|err| format!("baseline_rejected: anydbd pid {pid}: {err}"));
  }
  opt
    .anydbd_cmd
    .as_deref()
    .and_then(command_binary)
    .ok_or_else(|| String::from("baseline_rejected: no anydbd command"))
}

/// Confirms both tools and every workload file exist before any process starts.
fn validate_tool_input(opt: &RunOpt, plan: &Plan) -> CoreResult<(), String> {
  let config = plan.config();
  if !config.memtier.is_file() && !opt.skip_memtier {
    return Err(format!(
      "memtier_benchmark {} not found; run {} to build {DEFAULT_MEMTIER_SRC} or pass --build-tools",
      config.memtier.display(),
      BUILD_MEMTIER
    ));
  }
  if !config.go_ycsb.is_file() && !opt.skip_ycsb {
    return Err(format!(
      "go-ycsb {} not found; run {} to build {DEFAULT_GO_YCSB_SRC} or pass --build-tools",
      config.go_ycsb.display(),
      BUILD_GO_YCSB
    ));
  }
  if !opt.skip_ycsb {
    for &workload in plan.workload_li() {
      let path = config.workload_path(workload);
      if !path.is_file() {
        return Err(format!("workload file {} not found", path.display()));
      }
    }
  }
  Ok(())
}

/// Reads the repository digest of one present image.
pub(super) async fn image_digest(
  rt: &Runtime,
  image: &str,
  work_dir: &Path,
  tag: &str,
) -> CoreResult<String, String> {
  let path = work_dir.join(format!("digest-{tag}.txt"));
  let script = format!(
    "docker image inspect --format {} {} > {}",
    shell_quote("{{index .RepoDigests 0}}"),
    shell_quote(image),
    shell_quote(&path.to_string_lossy())
  );
  run_shell(rt, &script, false).await?;
  let text = fs::read_to_string(&path).map_err(|err| format!("read {}: {err}", path.display()))?;
  let digest = text.trim();
  if digest.is_empty() {
    return Err(format!(
      "baseline_rejected: {image} has no repository digest"
    ));
  }
  Ok(digest.to_owned())
}

/// One anydbd process owned or observed by this run.
pub(super) struct Server {
  /// Process id reported to `perf` and the RSS sampler.
  pub(super) pid: Option<u32>,
  /// Whether this run must stop the process.
  owned: bool,
}

/// Starts anydbd or adopts the operator-supplied pid.
pub(super) async fn start_anydb(rt: &Runtime, opt: &RunOpt) -> CoreResult<Server, String> {
  if let Some(pid) = opt.anydbd_pid {
    wait_ready(
      &opt.config.host,
      opt.config.anydb_port,
      pid,
      SERVER_READY_TIMEOUT,
    )
    .await?;
    return Ok(Server {
      pid: Some(pid),
      owned: false,
    });
  }
  let cmd = opt
    .anydbd_cmd
    .clone()
    .unwrap_or_else(|| String::from(DEFAULT_ANYDB_CMD));
  let mut env_li: Vec<(PathView<'_>, PathView<'_>)> =
    vec![(PathView::new(b"RUST_MIN_STACK"), PathView::new(b"16777216"))];
  if !opt.config.password.is_empty() {
    env_li.push((
      PathView::new(b"ANYDB_VALKEY_PASSWORD"),
      PathView::new(opt.config.password.as_bytes()),
    ));
  }
  let mut last_err = String::new();
  for attempt in 0..SERVER_START_ATTEMPT_CNT {
    let pid = spawn_server(rt, &cmd, &env_li)?;
    match wait_ready(
      &opt.config.host,
      opt.config.anydb_port,
      pid,
      SERVER_START_TIMEOUT,
    )
    .await
    {
      Ok(()) => {
        return Ok(Server {
          pid: Some(pid),
          owned: true,
        });
      }
      Err(err) => {
        last_err = err;
        progress(&format!(
          "anydbd start attempt {} of {SERVER_START_ATTEMPT_CNT} failed: {last_err}",
          attempt + 1
        ));
        let _ = rt.driver().proc_kill(pid, ProcSignal::Terminate);
        let _ = timeout(Duration::from_secs(5), wait_proc_exit(pid)).await;
        sleep(SERVER_START_RETRY_DELAY).await;
      }
    }
  }
  Err(format!(
    "anydbd did not accept connections after {SERVER_START_ATTEMPT_CNT} attempts: {last_err}"
  ))
}

/// Stops the anydbd process when this run started it.
pub(super) async fn stop_anydb(rt: &Runtime, server: &Server) {
  if !server.owned {
    return;
  }
  let Some(pid) = server.pid else {
    return;
  };
  let _ = rt.driver().proc_kill(pid, ProcSignal::Terminate);
  if timeout(STOP_TIMEOUT, wait_proc_exit(pid)).await.is_err() {
    let _ = rt.driver().proc_kill(pid, ProcSignal::Kill);
    let _ = timeout(Duration::from_secs(2), wait_proc_exit(pid)).await;
  }
}

/// Runs one Docker Compose subcommand against the Valkey project.
pub(super) async fn compose(
  rt: &Runtime,
  action: &str,
  ignore_error: bool,
) -> CoreResult<(), String> {
  let script = format!(
    "docker compose --project-name {COMPOSE_PROJECT} --env-file {ENV_FILE} -f {COMPOSE_FILE} {action}"
  );
  let result = run_shell(rt, &script, false).await;
  if ignore_error { Ok(()) } else { result }
}

/// Counts the running container records of the Valkey project.
pub(super) async fn compose_ps_count(rt: &Runtime, work_dir: &Path) -> CoreResult<usize, String> {
  let path = work_dir.join("compose-ps.txt");
  let script = format!(
    "docker compose --project-name {COMPOSE_PROJECT} --env-file {ENV_FILE} -f {COMPOSE_FILE} ps -q > {}",
    shell_quote(&path.to_string_lossy())
  );
  run_shell(rt, &script, false).await?;
  let text = fs::read_to_string(&path).map_err(|err| format!("read {}: {err}", path.display()))?;
  Ok(text.lines().filter(|line| !line.trim().is_empty()).count())
}

/// Writes one progress line to standard error.
pub(super) fn progress(text: &str) {
  let _ = writeln!(io::stderr(), "[valkey] {text}");
}

/// Normalizes `out` to a report base path.
pub(super) fn report_base(out: &str) -> String {
  if let Some(stem) = out.strip_suffix(".json") {
    stem.to_owned()
  } else if let Some(stem) = out.strip_suffix(".md") {
    stem.to_owned()
  } else {
    out.to_owned()
  }
}

/// SHA-256 of `data` as lowercase hexadecimal.
#[must_use]
pub fn sha256_hex(data: &[u8]) -> String {
  let mut state: [u32; 8] = [
    0x6a09_e667,
    0xbb67_ae85,
    0x3c6e_f372,
    0xa54f_f53a,
    0x510e_527f,
    0x9b05_688c,
    0x1f83_d9ab,
    0x5be0_cd19,
  ];
  let bit_len = (data.len() as u64).saturating_mul(8);
  let mut message = Vec::with_capacity(data.len() + 72);
  message.extend_from_slice(data);
  message.push(0x80);
  while message.len() % 64 != 56 {
    message.push(0);
  }
  message.extend_from_slice(&bit_len.to_be_bytes());
  for block in message.as_chunks::<64>().0 {
    let mut word = [0_u32; 64];
    for (slot, raw) in word.iter_mut().zip(block.as_chunks::<4>().0) {
      *slot = u32::from_be_bytes(*raw);
    }
    for idx in 16..64 {
      let s0 =
        word[idx - 15].rotate_right(7) ^ word[idx - 15].rotate_right(18) ^ (word[idx - 15] >> 3);
      let s1 =
        word[idx - 2].rotate_right(17) ^ word[idx - 2].rotate_right(19) ^ (word[idx - 2] >> 10);
      word[idx] = word[idx - 16]
        .wrapping_add(s0)
        .wrapping_add(word[idx - 7])
        .wrapping_add(s1);
    }
    let mut var = state;
    for idx in 0..64 {
      let s1 = var[4].rotate_right(6) ^ var[4].rotate_right(11) ^ var[4].rotate_right(25);
      let choose = (var[4] & var[5]) ^ (!var[4] & var[6]);
      let temp1 = var[7]
        .wrapping_add(s1)
        .wrapping_add(choose)
        .wrapping_add(SHA256_K[idx])
        .wrapping_add(word[idx]);
      let s0 = var[0].rotate_right(2) ^ var[0].rotate_right(13) ^ var[0].rotate_right(22);
      let majority = (var[0] & var[1]) ^ (var[0] & var[2]) ^ (var[1] & var[2]);
      let temp2 = s0.wrapping_add(majority);
      var[7] = var[6];
      var[6] = var[5];
      var[5] = var[4];
      var[4] = var[3].wrapping_add(temp1);
      var[3] = var[2];
      var[2] = var[1];
      var[1] = var[0];
      var[0] = temp1.wrapping_add(temp2);
    }
    for (slot, value) in state.iter_mut().zip(var) {
      *slot = slot.wrapping_add(value);
    }
  }
  let mut out = String::with_capacity(64);
  for word in state {
    for byte in word.to_be_bytes() {
      out.push(char::from(HEX_DIGIT[(byte >> 4) as usize]));
      out.push(char::from(HEX_DIGIT[(byte & 0x0f) as usize]));
    }
  }
  out
}

/// Lowercase hexadecimal alphabet.
const HEX_DIGIT: [u8; 16] = *b"0123456789abcdef";

/// Round constants of SHA-256.
const SHA256_K: [u32; 64] = [
  0x428a_2f98,
  0x7137_4491,
  0xb5c0_fbcf,
  0xe9b5_dba5,
  0x3956_c25b,
  0x59f1_11f1,
  0x923f_82a4,
  0xab1c_5ed5,
  0xd807_aa98,
  0x1283_5b01,
  0x2431_85be,
  0x550c_7dc3,
  0x72be_5d74,
  0x80de_b1fe,
  0x9bdc_06a7,
  0xc19b_f174,
  0xe49b_69c1,
  0xefbe_4786,
  0x0fc1_9dc6,
  0x240c_a1cc,
  0x2de9_2c6f,
  0x4a74_84aa,
  0x5cb0_a9dc,
  0x76f9_88da,
  0x983e_5152,
  0xa831_c66d,
  0xb003_27c8,
  0xbf59_7fc7,
  0xc6e0_0bf3,
  0xd5a7_9147,
  0x06ca_6351,
  0x1429_2967,
  0x27b7_0a85,
  0x2e1b_2138,
  0x4d2c_6dfc,
  0x5338_0d13,
  0x650a_7354,
  0x766a_0abb,
  0x81c2_c92e,
  0x9272_2c85,
  0xa2bf_e8a1,
  0xa81a_664b,
  0xc24b_8b70,
  0xc76c_51a3,
  0xd192_e819,
  0xd699_0624,
  0xf40e_3585,
  0x106a_a070,
  0x19a4_c116,
  0x1e37_6c08,
  0x2748_774c,
  0x34b0_bcb5,
  0x391c_0cb3,
  0x4ed8_aa4a,
  0x5b9c_ca4f,
  0x682e_6ff3,
  0x748f_82ee,
  0x78a5_636f,
  0x84c8_7814,
  0x8cc7_0208,
  0x90be_fffa,
  0xa450_6ceb,
  0xbef9_a3f7,
  0xc671_78f2,
];
