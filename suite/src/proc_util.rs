//! Shared child-process lifecycle, readiness probing, and report I/O helpers
//! used by the benchmark runner binaries (`analytic`, `ycsb`, `tpcc_sysbench`).

use std::{
  env, fs,
  io::{self, BufWriter, Write},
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

/// How long a spawned server may take to accept connections.
const SERVER_READY_TIMEOUT: Duration = Duration::from_secs(120);
/// Poll interval while waiting for a server port.
const SERVER_POLL_INTERVAL: Duration = Duration::from_millis(200);
/// Connect timeout of one readiness probe.
const PROBE_TIMEOUT: Duration = Duration::from_millis(200);
/// Grace period between `SIGTERM` and `SIGKILL` on a child.
const STOP_TIMEOUT: Duration = Duration::from_secs(10);
/// Grace period after a build command.
pub const BUILD_TIMEOUT: Duration = Duration::from_secs(3_600);
/// Default Go package path for `go-tpc`.
pub const GO_TPC_PKG: &str = "./cmd/go-tpc";
/// Default Go package path for `go-ycsb`.
pub const GO_YCSB_PKG: &str = "./cmd/go-ycsb";
/// Shell wrapper that captures both standard streams of one child.
const CAPTURE_SCRIPT: &str = "out=$1; shift; exec \"$@\" >\"$out\" 2>&1";

/// Result of one spawned benchmark process.
pub struct ProcOutcome {
  /// Termination reason.
  pub status: ProcExitStatus,
  /// Combined standard output and standard error.
  pub text: String,
}

impl ProcOutcome {
  /// Whether the process exited with code zero.
  #[inline]
  #[must_use]
  pub fn clean(&self) -> bool {
    matches!(self.status, ProcExitStatus::Exited(0))
  }

  /// Human-readable termination reason.
  #[must_use]
  pub fn status_text(&self) -> String {
    match self.status {
      ProcExitStatus::Exited(code) => format!("exited with {code}"),
      ProcExitStatus::Signaled(signal) => format!("killed by signal {signal}"),
    }
  }
}

/// Writes one progress line to standard error with an optional bracketed prefix.
pub fn progress(prefix: Option<&str>, message: &str) {
  let mut out = BufWriter::new(io::stderr().lock());
  let _ = match prefix {
    Some(tag) => writeln!(out, "[{tag}] {message}"),
    None => writeln!(out, "{message}"),
  };
  let _ = out.flush();
}

/// Resolves a possibly relative path against the current directory.
///
/// # Errors
///
/// Returns an error when the current working directory cannot be read.
pub fn absolute_path(path: &Path) -> Result<PathBuf, String> {
  if path.is_absolute() {
    return Ok(path.to_path_buf());
  }
  env::current_dir()
    .map(|cwd| cwd.join(path))
    .map_err(|err| format!("cwd: {err}"))
}

/// Normalizes `out` to a report stem without `.json` or `.md` extension.
#[must_use]
pub fn report_base(out: &str) -> String {
  out
    .strip_suffix(".json")
    .or_else(|| out.strip_suffix(".md"))
    .unwrap_or(out)
    .to_owned()
}

/// Writes `data` to `path`, creating parent directories when needed.
///
/// # Errors
///
/// Returns an I/O error if directory creation or writing fails.
pub fn write_file_io(path: &str, data: &[u8]) -> io::Result<()> {
  if let Some(parent) = Path::new(path).parent()
    && !parent.as_os_str().is_empty()
  {
    fs::create_dir_all(parent)?;
  }
  let file = fs::File::create(path)?;
  let mut out = BufWriter::new(file);
  out.write_all(data)?;
  out.flush()
}

/// Writes `data` to `path`, returning a human-readable error string on failure.
///
/// # Errors
///
/// Returns a formatted error message when creating parents or writing fails.
pub fn write_file(path: &str, data: &[u8]) -> Result<(), String> {
  write_file_io(path, data).map_err(|err| format!("write {path}: {err}"))
}

/// Spawns one child through the `hio` process contract.
///
/// # Errors
///
/// Returns an error if the driver rejects the spawn request.
pub fn spawn(
  rt: &Runtime,
  program: &Path,
  arg_li: &[String],
  stdout: StdioMode,
  stderr: StdioMode,
  env_li: &[(String, String)],
) -> Result<u32, String> {
  let view_li: Vec<PathView<'_>> = arg_li
    .iter()
    .map(|arg| PathView::new(arg.as_bytes()))
    .collect();
  let env_view_li: Vec<(PathView<'_>, PathView<'_>)> = env_li
    .iter()
    .map(|(key, value)| {
      (
        PathView::new(key.as_bytes()),
        PathView::new(value.as_bytes()),
      )
    })
    .collect();
  let mut opt = SpawnOpt::new()
    .with_arg_li(&view_li)
    .with_stdin(StdioMode::Null)
    .with_stdout(stdout)
    .with_stderr(stderr);
  if !env_view_li.is_empty() {
    opt = opt.with_env_li(&env_view_li);
  }
  rt.driver()
    .proc_spawn(PathView::from(program), &opt, &[])
    .map(|spawned| spawned.pid)
    .map_err(|err| format!("spawn {}: {err}", program.display()))
}

/// Starts a server command as `sh -c "exec ..."`, so the pid is the server.
///
/// # Errors
///
/// Returns an error if spawning `sh` fails.
pub fn spawn_server(rt: &Runtime, cmd: &str) -> Result<u32, String> {
  let arg_li = [String::from("-c"), format!("exec {cmd}")];
  spawn(
    rt,
    Path::new("sh"),
    &arg_li,
    StdioMode::Null,
    StdioMode::Inherit,
    &[],
  )
}

/// Runs one child process, redirecting combined stdout/stderr into `out_path`.
///
/// # Errors
///
/// Returns an error if creating `out_path`'s parent, spawning, waiting, or
/// reading a required transcript fails.
pub async fn run_capture(
  rt: &Runtime,
  program: &Path,
  arg_li: &[String],
  out_path: &Path,
  env_li: &[(String, String)],
  require_transcript: bool,
) -> Result<ProcOutcome, String> {
  if let Some(parent) = out_path.parent()
    && !parent.as_os_str().is_empty()
  {
    fs::create_dir_all(parent).map_err(|err| format!("mkdir {}: {err}", parent.display()))?;
  }
  let mut shell_li = vec![
    String::from("-c"),
    String::from(CAPTURE_SCRIPT),
    String::from("sh"),
    out_path.to_string_lossy().into_owned(),
    program.to_string_lossy().into_owned(),
  ];
  shell_li.extend_from_slice(arg_li);
  let pid = spawn(
    rt,
    Path::new("sh"),
    &shell_li,
    StdioMode::Null,
    StdioMode::Inherit,
    env_li,
  )?;
  let status = wait_proc_exit(pid)
    .await
    .map_err(|err| format!("wait {}: {err}", program.display()))?;
  let text = if require_transcript {
    fs::read_to_string(out_path)
      .map_err(|err| format!("read transcript {}: {err}", out_path.display()))?
  } else {
    fs::read_to_string(out_path).unwrap_or_default()
  };
  Ok(ProcOutcome { status, text })
}

/// Resolves `(host, port)` and connects the first reachable socket within `timeout`.
///
/// # Errors
///
/// Returns an I/O error when resolution fails, no address resolves, or every
/// address fails to connect within `timeout`.
pub fn connect_tcp(host: &str, port: u16, timeout: Duration) -> io::Result<TcpStream> {
  let mut last_error = None;
  for address in (host, port).to_socket_addrs()? {
    match TcpStream::connect_timeout(&address, timeout) {
      Ok(stream) => return Ok(stream),
      Err(err) => last_error = Some(err),
    }
  }
  Err(last_error.unwrap_or_else(|| io::Error::new(io::ErrorKind::NotFound, "no address resolved")))
}

/// Waits until `host:port` accepts a TCP connection.
///
/// # Errors
///
/// Returns an error if `SERVER_READY_TIMEOUT` elapses before a connection succeeds.
pub async fn wait_ready(host: &str, port: u16, pid: u32) -> Result<(), String> {
  let started = Instant::now();
  loop {
    if connect_tcp(host, port, PROBE_TIMEOUT).is_ok() {
      return Ok(());
    }
    if started.elapsed() >= SERVER_READY_TIMEOUT {
      return Err(format!(
        "server {host}:{port} (pid {pid}) did not accept connections"
      ));
    }
    sleep(SERVER_POLL_INTERVAL).await;
  }
}

/// Sends `SIGTERM` to every pid and escalates to `SIGKILL` after `STOP_TIMEOUT`.
pub async fn stop_pid_li(rt: &Runtime, pid_li: &[u32], mut warn: impl FnMut(String)) {
  for &pid in pid_li {
    if let Err(err) = rt.driver().proc_kill(pid, ProcSignal::Terminate) {
      warn(format!("signal pid {pid}: {err}"));
    }
  }
  for &pid in pid_li {
    if timeout(STOP_TIMEOUT, wait_proc_exit(pid)).await.is_err() {
      if let Err(err) = rt.driver().proc_kill(pid, ProcSignal::Kill) {
        warn(format!("kill pid {pid}: {err}"));
      }
      if timeout(Duration::from_secs(2), wait_proc_exit(pid))
        .await
        .is_err()
      {
        warn(format!("pid {pid} did not exit after SIGKILL"));
      }
    }
  }
}

/// Builds the `go build` argument list compiling `pkg` in `src_dir` into `out_bin`.
#[must_use]
pub fn build_go_arg_li(src_dir: &Path, out_bin: &Path, pkg: &str) -> Vec<String> {
  vec![
    String::from("build"),
    String::from("-C"),
    src_dir.to_string_lossy().into_owned(),
    String::from("-o"),
    out_bin.to_string_lossy().into_owned(),
    String::from(pkg),
  ]
}

/// Runs one build command with an explicit timeout and terminates it on expiry.
///
/// # Errors
///
/// Returns an error if spawning, waiting, or clean exit fails, or if
/// `build_timeout` elapses before completion.
pub async fn run_build_with_timeout(
  rt: &Runtime,
  program: &Path,
  arg_li: &[String],
  env_li: &[(String, String)],
  build_timeout: Duration,
) -> Result<(), String> {
  let pid = spawn(
    rt,
    program,
    arg_li,
    StdioMode::Inherit,
    StdioMode::Inherit,
    env_li,
  )?;
  match timeout(build_timeout, wait_proc_exit(pid)).await {
    Ok(Ok(ProcExitStatus::Exited(0))) => Ok(()),
    Ok(Ok(ProcExitStatus::Exited(code))) => {
      Err(format!("{} exited with {code}", program.display()))
    }
    Ok(Ok(ProcExitStatus::Signaled(signal))) => {
      Err(format!("{} killed by signal {signal}", program.display()))
    }
    Ok(Err(err)) => Err(format!("{} wait: {err}", program.display())),
    Err(_) => {
      stop_pid_li(rt, &[pid], |msg| progress(None, &msg)).await;
      Err(format!(
        "{} did not finish within {build_timeout:?}",
        program.display()
      ))
    }
  }
}

/// Runs one build command with `BUILD_TIMEOUT` protection and requires a clean exit.
///
/// # Errors
///
/// Returns an error if spawning, waiting, or clean exit fails, or if
/// `BUILD_TIMEOUT` elapses before completion.
pub async fn run_build(
  rt: &Runtime,
  program: &Path,
  arg_li: &[String],
  env_li: &[(String, String)],
) -> Result<(), String> {
  run_build_with_timeout(rt, program, arg_li, env_li, BUILD_TIMEOUT).await
}

/// Resolves `out_bin`, creates its parent directory, and builds Go package `pkg`
/// from `src_dir` with `BUILD_TIMEOUT` protection.
///
/// # Errors
///
/// Returns an error when resolving `out_bin`, creating its parent directory,
/// or running `go build` fails.
pub async fn build_go_bin(
  rt: &Runtime,
  src_dir: &Path,
  out_bin: &Path,
  pkg: &str,
  prefix: Option<&str>,
) -> Result<(), String> {
  let abs_out = absolute_path(out_bin)?;
  if let Some(parent) = abs_out.parent()
    && !parent.as_os_str().is_empty()
  {
    fs::create_dir_all(parent).map_err(|err| format!("mkdir {}: {err}", parent.display()))?;
  }
  let arg_li = build_go_arg_li(src_dir, &abs_out, pkg);
  progress(
    prefix,
    &format!("building {} -> {}", src_dir.display(), abs_out.display()),
  );
  run_build(rt, Path::new("go"), &arg_li, &[]).await?;
  progress(prefix, &format!("built {}", abs_out.display()));
  Ok(())
}
