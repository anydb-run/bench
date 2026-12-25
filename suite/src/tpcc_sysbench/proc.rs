//! Child-process lifecycle shared by the build steps and every measured run.

use std::path::Path;

pub(crate) use anydb_bench::proc_util::ProcOutcome;
use anydb_bench::{proc_util, target::Target};
use hio::Runtime;

use super::{
  cli::{Cli, ServerCmd},
  report::progress,
};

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
