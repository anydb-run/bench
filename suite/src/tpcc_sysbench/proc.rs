//! Child-process lifecycle shared by the build steps and every measured run.

use std::{path::Path, time::Duration};

pub(crate) use anydb_bench::proc_util::{ProcOutcome, absolute_path};
use anydb_bench::{proc_util, target::Target};
use hio::{
  Runtime,
  proc::StdioMode,
  time::timeout,
  watch::{ProcExitStatus, wait_proc_exit},
};

use super::{
  cli::{Cli, ServerCmd},
  report::progress,
};

/// Grace period after a build command.
const BUILD_TIMEOUT: Duration = Duration::from_secs(3_600);

/// One child process owned by the runner.
pub(crate) struct ServerProc {
  /// Server of this process.
  pub(crate) target: Target,
  /// Operating-system process id.
  pub(crate) pid: u32,
}

/// Runs one benchmark process and reads its combined transcript.
pub(crate) async fn run_capture(
  rt: &Runtime,
  program: &Path,
  arg_li: &[String],
  out_path: &Path,
  env_li: &[(String, String)],
) -> Result<ProcOutcome, String> {
  proc_util::run_capture(rt, program, arg_li, out_path, env_li, true).await
}

/// Starts every configured server and waits for its port.
pub(crate) async fn server_start(
  rt: &Runtime,
  cmd_li: &[ServerCmd],
  cli: &Cli,
  out_li: &mut Vec<ServerProc>,
) -> Result<(), String> {
  for cmd in cmd_li {
    let pid = proc_util::spawn_server(rt, &cmd.cmd)?;
    out_li.push(ServerProc {
      target: cmd.target,
      pid,
    });
    let port = match cmd.target {
      Target::AnyDb => cli.tpcc.anydb_port,
      Target::AnyDbMariaDb => cli.tpcc.mariadb_port,
      Target::TiDb => cli.tpcc.tidb_port,
    };
    proc_util::wait_ready(&cli.tpcc.host, port, pid).await?;
  }
  Ok(())
}

/// Stops every server this run started.
pub(crate) async fn server_stop(rt: &Runtime, server_li: &[ServerProc]) {
  for server in server_li {
    progress(&format!("stopping {}", server.target.name()));
  }
  let pid_li: Vec<u32> = server_li.iter().map(|server| server.pid).collect();
  proc_util::stop_pid_li(rt, &pid_li, |msg| progress(&msg)).await;
}

/// Runs one build command and requires a clean exit.
pub(crate) async fn run_build(
  rt: &Runtime,
  program: &Path,
  arg_li: &[String],
  env_li: &[(String, String)],
) -> Result<(), String> {
  let pid = proc_util::spawn(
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
