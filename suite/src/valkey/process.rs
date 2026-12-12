//! Child-process and shell helpers of the Valkey runner.
//!
//! Every child is spawned through the `hio` process contract, so the runner
//! owns its lifetime and can stop it on any exit path.

use core::result::Result as CoreResult;
use std::{
  net::{TcpStream, ToSocketAddrs},
  path::Path,
  time::{Duration, Instant},
};

use hio::{
  Runtime,
  proc::{ProcSpawnDriver, SpawnOpt, StdioMode},
  time::{sleep, timeout},
  watch::{ProcExitStatus, wait_proc_exit},
};
use hio_trait::PathView;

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
