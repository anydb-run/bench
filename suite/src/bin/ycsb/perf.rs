//! `perf` recording and folded-profile ranking of one measured run.
//!
//! The host restricts hardware counters and ships no flamegraph scripts, so
//! every profile is sampled with the software `cpu-clock:u` event, resolved
//! with DWARF call chains, and ranked through `perf report -g folded`.

use std::{fs, path::Path, time::Duration};

use anydb_bench::ycsb::{Invocation, ProfileRow, render_hotspot_li, top_hotspot_li};
use hio::{
  Runtime,
  proc::{ProcSignal, ProcSpawnDriver, StdioMode},
  time::timeout,
  watch::{ProcExitStatus, wait_proc_exit},
};

use super::spawn;

/// Grace period for `perf` to flush after `SIGINT`.
const PERF_STOP_TIMEOUT: Duration = Duration::from_secs(10);
/// Software event that needs no hardware counter access.
const PERF_EVENT: &str = "cpu-clock:u";
/// Sampling frequency of `perf record`.
const PERF_SAMPLE_HZ: &str = "99";
/// DWARF call-chain resolution with a stack deep enough for the SQL executor.
const PERF_CALL_GRAPH: &str = "dwarf,16384";
/// Extension of the folded `perf report` output.
const FOLDED_EXT: &str = "folded";
/// Extension of the rendered hotspot table.
const HOTSPOT_EXT: &str = "top20.txt";
/// Number of ranked hotspots kept per profile.
const HOTSPOT_LIMIT: usize = 20;

/// Starts `perf record` against one server.
pub(super) fn perf_start(rt: &Runtime, server_pid: u32, data_path: &Path) -> Result<u32, String> {
  let arg_li = [
    String::from("record"),
    String::from("-F"),
    String::from(PERF_SAMPLE_HZ),
    String::from("-e"),
    String::from(PERF_EVENT),
    String::from("--call-graph"),
    String::from(PERF_CALL_GRAPH),
    String::from("-p"),
    server_pid.to_string(),
    String::from("-o"),
    data_path.to_string_lossy().into_owned(),
  ];
  spawn(
    rt,
    Path::new("perf"),
    &arg_li,
    StdioMode::Null,
    StdioMode::Inherit,
  )
}

/// Interrupts `perf record` and lets it flush its profile.
pub(super) async fn perf_stop(rt: &Runtime, pid: u32) -> Result<(), String> {
  let _ = rt.driver().proc_kill(pid, ProcSignal::Interrupt);
  match timeout(PERF_STOP_TIMEOUT, wait_proc_exit(pid)).await {
    Ok(Ok(ProcExitStatus::Exited(0))) | Ok(Ok(ProcExitStatus::Signaled(_))) => Ok(()),
    Ok(Ok(ProcExitStatus::Exited(code))) => Err(format!("perf record exited with {code}")),
    Ok(Err(err)) => Err(format!("perf wait: {err}")),
    Err(_) => {
      let _ = rt.driver().proc_kill(pid, ProcSignal::Kill);
      Err(String::from("perf record did not stop"))
    }
  }
}

/// File name of the profile of one measured invocation.
pub(super) fn perf_file_name(inv: &Invocation) -> String {
  format!(
    "{}-{}-{}t.data",
    inv.target.name(),
    inv.workload.name(),
    inv.thread_cnt
  )
}

/// Renders the top self-time hotspots of one recorded profile.
pub(super) async fn profile_collect(
  rt: &Runtime,
  inv: &Invocation,
  data_path: &Path,
) -> Result<ProfileRow, String> {
  let folded_path = data_path.with_extension(FOLDED_EXT);
  perf_report(rt, data_path, &folded_path).await?;
  let folded = fs::read_to_string(&folded_path)
    .map_err(|err| format!("read {}: {err}", folded_path.display()))?;
  let hotspot_li = top_hotspot_li(&folded, HOTSPOT_LIMIT);
  let hotspot_path = data_path.with_extension(HOTSPOT_EXT);
  fs::write(&hotspot_path, render_hotspot_li(&hotspot_li))
    .map_err(|err| format!("write {}: {err}", hotspot_path.display()))?;
  // The raw profile is hundreds of megabytes per run while the ranked table
  // is what the comparison records; keep only the small derived artifacts.
  let _ = fs::remove_file(data_path);
  Ok(ProfileRow {
    target: inv.target,
    workload: inv.workload,
    thread_cnt: inv.thread_cnt,
    hotspot_path: hotspot_path.display().to_string(),
    hotspot_li,
  })
}

/// Runs `perf report -g folded` and stores its output next to the profile.
async fn perf_report(rt: &Runtime, data_path: &Path, folded_path: &Path) -> Result<(), String> {
  let script = format!(
    "exec perf report --stdio --no-children -g folded -i {} > {}",
    shell_quote(&data_path.to_string_lossy()),
    shell_quote(&folded_path.to_string_lossy())
  );
  let arg_li = [String::from("-c"), script];
  let pid = spawn(
    rt,
    Path::new("sh"),
    &arg_li,
    StdioMode::Null,
    StdioMode::Inherit,
  )?;
  match wait_proc_exit(pid).await {
    Ok(ProcExitStatus::Exited(0)) => Ok(()),
    Ok(ProcExitStatus::Exited(code)) => Err(format!("perf report exited with {code}")),
    Ok(ProcExitStatus::Signaled(signal)) => Err(format!("perf report killed by signal {signal}")),
    Err(err) => Err(format!("perf report wait: {err}")),
  }
}

/// Quotes one path for the single `sh -c` report invocation.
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
