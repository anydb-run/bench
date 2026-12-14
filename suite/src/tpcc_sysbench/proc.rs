//! Child-process lifecycle shared by the build steps and every measured run.

use std::{
  env, fs,
  net::{TcpStream, ToSocketAddrs},
  path::{Path, PathBuf},
  time::{Duration, Instant},
};

use anydb_bench::target::Target;
use hio::{
  Runtime,
  proc::{ProcSignal, ProcSpawnDriver, SpawnOpt, StdioMode},
  time::{sleep, timeout},
  watch::{ProcExitStatus, wait_proc_exit},
};
use hio_trait::PathView;

use super::{
  cli::{Cli, ServerCmd},
  report::progress,
};

/// How long a spawned server may take to accept connections.
const SERVER_READY_TIMEOUT: Duration = Duration::from_secs(120);
/// Poll interval while waiting for a server port.
const SERVER_POLL_INTERVAL: Duration = Duration::from_millis(200);
/// Connect timeout of one readiness probe.
const PROBE_TIMEOUT: Duration = Duration::from_millis(200);
/// Grace period between `SIGTERM` and `SIGKILL` on a child.
const STOP_TIMEOUT: Duration = Duration::from_secs(10);
/// Grace period after a build command.
const BUILD_TIMEOUT: Duration = Duration::from_secs(3_600);
/// Shell wrapper that captures both standard streams of one child.
const CAPTURE_SCRIPT: &str = "out=$1; shift; exec \"$@\" >\"$out\" 2>&1";

/// One child process owned by the runner.
pub(crate) struct ServerProc {
  /// Server of this process.
  pub(crate) target: Target,
  /// Operating-system process id.
  pub(crate) pid: u32,
}

/// Result of one spawned benchmark process.
pub(crate) struct ProcOutcome {
  /// Termination reason.
  pub(crate) status: ProcExitStatus,
  /// Combined standard output and standard error.
  pub(crate) text: String,
}

impl ProcOutcome {
  /// Whether the process exited with code zero.
  #[inline]
  pub(crate) fn clean(&self) -> bool {
    matches!(self.status, ProcExitStatus::Exited(0))
  }

  /// Human-readable termination reason.
  pub(crate) fn status_text(&self) -> String {
    match self.status {
      ProcExitStatus::Exited(code) => format!("exited with {code}"),
      ProcExitStatus::Signaled(signal) => format!("killed by signal {signal}"),
    }
  }
}

/// Spawns one child through the `hio` process contract.
fn spawn(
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
  let opt = SpawnOpt::new()
    .with_arg_li(&view_li)
    .with_env_li(&env_view_li)
    .with_stdin(StdioMode::Null)
    .with_stdout(stdout)
    .with_stderr(stderr);
  rt.driver()
    .proc_spawn(PathView::from(program), &opt, &[])
    .map(|spawned| spawned.pid)
    .map_err(|err| format!("spawn {}: {err}", program.display()))
}

/// Runs one benchmark process and reads its combined transcript.
pub(crate) async fn run_capture(
  rt: &Runtime,
  program: &Path,
  arg_li: &[String],
  out_path: &Path,
  env_li: &[(String, String)],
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
  // The capture script always creates the transcript, so a read failure means
  // the shell could not start the benchmark at all.
  let text = fs::read_to_string(out_path)
    .map_err(|err| format!("read transcript {}: {err}", out_path.display()))?;
  Ok(ProcOutcome { status, text })
}

/// Starts a server command as `sh -c "exec ..."`, so the pid is the server.
fn spawn_server(rt: &Runtime, cmd: &str) -> Result<u32, String> {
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

/// Waits until `host:port` accepts a TCP connection.
async fn wait_ready(host: &str, port: u16, pid: u32) -> Result<(), String> {
  let started = Instant::now();
  loop {
    if (host, port).to_socket_addrs().is_ok_and(|addr_li| {
      addr_li
        .into_iter()
        .any(|addr| TcpStream::connect_timeout(&addr, PROBE_TIMEOUT).is_ok())
    }) {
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

/// Starts every configured server and waits for its port.
pub(crate) async fn server_start(
  rt: &Runtime,
  cmd_li: &[ServerCmd],
  cli: &Cli,
  out_li: &mut Vec<ServerProc>,
) -> Result<(), String> {
  for cmd in cmd_li {
    let pid = spawn_server(rt, &cmd.cmd)?;
    out_li.push(ServerProc {
      target: cmd.target,
      pid,
    });
    let port = match cmd.target {
      Target::AnyDb => cli.tpcc.anydb_port,
      Target::AnyDbMariaDb => cli.tpcc.mariadb_port,
      Target::TiDb => cli.tpcc.tidb_port,
    };
    wait_ready(&cli.tpcc.host, port, pid).await?;
  }
  Ok(())
}

/// Stops every server this run started.
pub(crate) async fn server_stop(rt: &Runtime, server_li: &[ServerProc]) {
  for server in server_li {
    progress(&format!("stopping {}", server.target.name()));
    if let Err(err) = rt.driver().proc_kill(server.pid, ProcSignal::Terminate) {
      progress(&format!("signal pid {}: {err}", server.pid));
    }
  }
  for server in server_li {
    if timeout(STOP_TIMEOUT, wait_proc_exit(server.pid))
      .await
      .is_err()
    {
      if let Err(err) = rt.driver().proc_kill(server.pid, ProcSignal::Kill) {
        progress(&format!("kill pid {}: {err}", server.pid));
      }
      if timeout(Duration::from_secs(2), wait_proc_exit(server.pid))
        .await
        .is_err()
      {
        progress(&format!("pid {} did not exit after SIGKILL", server.pid));
      }
    }
  }
}

/// Runs one build command and requires a clean exit.
pub(crate) async fn run_build(
  rt: &Runtime,
  program: &Path,
  arg_li: &[String],
  env_li: &[(String, String)],
) -> Result<(), String> {
  let pid = spawn(
    rt,
    program,
    arg_li,
    StdioMode::Inherit,
    StdioMode::Inherit,
    env_li,
  )?;
  match timeout(BUILD_TIMEOUT, wait_proc_exit(pid)).await {
    Ok(Ok(ProcExitStatus::Exited(0))) => Ok(()),
    Ok(Ok(ProcExitStatus::Exited(code))) => {
      Err(format!("{} exited with {code}", program.display()))
    }
    Ok(Ok(ProcExitStatus::Signaled(signal))) => {
      Err(format!("{} killed by signal {signal}", program.display()))
    }
    Ok(Err(err)) => Err(format!("{} wait: {err}", program.display())),
    Err(_) => Err(format!("{} did not finish", program.display())),
  }
}

/// Resolves a possibly relative path against the current directory.
pub(crate) fn absolute_path(path: &Path) -> Result<PathBuf, String> {
  if path.is_absolute() {
    return Ok(path.to_path_buf());
  }
  env::current_dir()
    .map(|cwd| cwd.join(path))
    .map_err(|err| format!("cwd: {err}"))
}
