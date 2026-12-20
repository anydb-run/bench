//! CPU profiling and hotspot ranking of one measured run.
//!
//! On Linux, every profile is sampled with `perf record` using the software
//! `cpu-clock:u` event, resolved with DWARF call chains, and ranked through
//! `perf report -g folded`. On macOS, it uses the built-in `sample` tool and
//! gracefully degrades with a warning if sampling is unavailable.

use std::{fs, path::Path};

#[cfg(target_os = "macos")]
use anydb_bench::ycsb::Hotspot;
#[cfg(target_os = "linux")]
use anydb_bench::ycsb::top_hotspot_li;
use anydb_bench::ycsb::{Invocation, ProfileRow, render_hotspot_li};
use hio::Runtime;
#[cfg(any(target_os = "linux", target_os = "macos"))]
use {
  hio::{
    proc::{ProcSignal, ProcSpawnDriver, StdioMode},
    time::timeout,
    watch::{ProcExitStatus, wait_proc_exit},
  },
  std::time::Duration,
};

#[cfg(not(target_os = "linux"))]
use super::progress;
#[cfg(any(target_os = "linux", target_os = "macos"))]
use super::spawn;

/// Grace period for the sampler to flush after `SIGINT`.
#[cfg(any(target_os = "linux", target_os = "macos"))]
const PERF_STOP_TIMEOUT: Duration = Duration::from_secs(10);
/// Software event that needs no hardware counter access.
#[cfg(target_os = "linux")]
const PERF_EVENT: &str = "cpu-clock:u";
/// Sampling frequency of `perf record`.
#[cfg(target_os = "linux")]
const PERF_SAMPLE_HZ: &str = "99";
/// DWARF call-chain resolution with a stack deep enough for the SQL executor.
#[cfg(target_os = "linux")]
const PERF_CALL_GRAPH: &str = "dwarf,16384";
/// Extension of the folded `perf report` output.
#[cfg(target_os = "linux")]
const FOLDED_EXT: &str = "folded";
/// Upper duration bound for macOS `sample` (stopped early on `SIGINT`).
#[cfg(target_os = "macos")]
const MACOS_SAMPLE_SECS: &str = "60";
/// Extension of the rendered hotspot table.
const HOTSPOT_EXT: &str = "top20.txt";
/// Number of ranked hotspots kept per profile.
#[cfg(any(target_os = "linux", target_os = "macos"))]
const HOTSPOT_LIMIT: usize = 20;

/// Starts `perf record` against one server on Linux.
#[cfg(target_os = "linux")]
pub(super) fn perf_start(
  rt: &Runtime,
  server_pid: u32,
  data_path: &Path,
) -> Result<Option<u32>, String> {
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
  .map(Some)
}

/// Starts macOS `sample` against one server, or degrades gracefully when unavailable.
#[cfg(target_os = "macos")]
pub(super) fn perf_start(
  rt: &Runtime,
  server_pid: u32,
  data_path: &Path,
) -> Result<Option<u32>, String> {
  let arg_li = [
    server_pid.to_string(),
    String::from(MACOS_SAMPLE_SECS),
    String::from("-file"),
    data_path.to_string_lossy().into_owned(),
  ];
  match spawn(
    rt,
    Path::new("sample"),
    &arg_li,
    StdioMode::Null,
    StdioMode::Null,
  ) {
    Ok(pid) => Ok(Some(pid)),
    Err(err) => {
      progress(&format!(
        "WARN macOS sample unavailable ({err}); skipping CPU profiling"
      ));
      Ok(None)
    }
  }
}

/// Degrades gracefully on platforms without `perf` or `sample`.
#[cfg(not(any(target_os = "linux", target_os = "macos")))]
pub(super) fn perf_start(
  _rt: &Runtime,
  _server_pid: u32,
  _data_path: &Path,
) -> Result<Option<u32>, String> {
  progress("WARN CPU profiling unsupported on this OS; continuing without sampling");
  Ok(None)
}

/// Interrupts `perf record` and lets it flush its profile on Linux.
#[cfg(target_os = "linux")]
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

/// Interrupts macOS `sample` and tolerates early termination or permission errors.
#[cfg(target_os = "macos")]
pub(super) async fn perf_stop(rt: &Runtime, pid: u32) -> Result<(), String> {
  let _ = rt.driver().proc_kill(pid, ProcSignal::Interrupt);
  match timeout(PERF_STOP_TIMEOUT, wait_proc_exit(pid)).await {
    Ok(Ok(ProcExitStatus::Exited(0))) | Ok(Ok(ProcExitStatus::Signaled(_))) => Ok(()),
    Ok(Ok(ProcExitStatus::Exited(code))) => {
      progress(&format!(
        "WARN macOS sample exited with {code}; continuing without full profile"
      ));
      Ok(())
    }
    Ok(Err(err)) => {
      progress(&format!(
        "WARN macOS sample wait failed ({err}); continuing"
      ));
      Ok(())
    }
    Err(_) => {
      let _ = rt.driver().proc_kill(pid, ProcSignal::Kill);
      progress("WARN macOS sample timed out; killed sampler and continuing");
      Ok(())
    }
  }
}

/// No-op stop handler on unsupported platforms.
#[cfg(not(any(target_os = "linux", target_os = "macos")))]
pub(super) async fn perf_stop(_rt: &Runtime, _pid: u32) -> Result<(), String> {
  Ok(())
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

/// Renders the top self-time hotspots of one recorded Linux profile.
#[cfg(target_os = "linux")]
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

/// Parses macOS `sample` output into ranked leaf symbols, degrading cleanly if empty.
#[cfg(target_os = "macos")]
pub(super) async fn profile_collect(
  _rt: &Runtime,
  inv: &Invocation,
  data_path: &Path,
) -> Result<ProfileRow, String> {
  let hotspot_li = match fs::read_to_string(data_path) {
    Ok(text) => parse_macos_sample_hotspots(&text, HOTSPOT_LIMIT),
    Err(err) => {
      progress(&format!(
        "WARN could not read macOS sample file {}: {err}",
        data_path.display()
      ));
      Vec::new()
    }
  };
  let hotspot_path = data_path.with_extension(HOTSPOT_EXT);
  fs::write(&hotspot_path, render_hotspot_li(&hotspot_li))
    .map_err(|err| format!("write {}: {err}", hotspot_path.display()))?;
  let _ = fs::remove_file(data_path);
  Ok(ProfileRow {
    target: inv.target,
    workload: inv.workload,
    thread_cnt: inv.thread_cnt,
    hotspot_path: hotspot_path.display().to_string(),
    hotspot_li,
  })
}

/// Stub collector for unsupported platforms.
#[cfg(not(any(target_os = "linux", target_os = "macos")))]
pub(super) async fn profile_collect(
  _rt: &Runtime,
  inv: &Invocation,
  data_path: &Path,
) -> Result<ProfileRow, String> {
  let hotspot_path = data_path.with_extension(HOTSPOT_EXT);
  let _ = fs::write(&hotspot_path, render_hotspot_li(&[]));
  Ok(ProfileRow {
    target: inv.target,
    workload: inv.workload,
    thread_cnt: inv.thread_cnt,
    hotspot_path: hotspot_path.display().to_string(),
    hotspot_li: Vec::new(),
  })
}

/// Extracts top symbols from the `Sort by top of stack` section of macOS `sample`.
#[cfg(target_os = "macos")]
fn parse_macos_sample_hotspots(text: &str, limit: usize) -> Vec<Hotspot> {
  let mut in_top = false;
  let mut raw_li: Vec<(String, f64)> = Vec::new();
  for line in text.lines() {
    let trimmed = line.trim();
    if trimmed.starts_with("Sort by top of stack") {
      in_top = true;
      continue;
    }
    if !in_top {
      continue;
    }
    if trimmed.is_empty() {
      break;
    }
    // Typical line: "symbol_name  (in binary)        123"
    let Some((left, count_str)) = trimmed.rsplit_once(char::is_whitespace) else {
      continue;
    };
    let Ok(count) = count_str.parse::<f64>() else {
      continue;
    };
    let symbol = left.split(" (in ").next().unwrap_or(left).trim();
    if !symbol.is_empty() {
      raw_li.push((symbol.to_owned(), count));
    }
  }
  let total: f64 = raw_li.iter().map(|(_, count)| *count).sum();
  if total <= 0.0 {
    return Vec::new();
  }
  let mut out: Vec<Hotspot> = raw_li
    .into_iter()
    .map(|(symbol, count)| Hotspot {
      symbol,
      overhead_pct: (count / total) * 100.0,
    })
    .collect();
  out.sort_unstable_by(|left, right| {
    right
      .overhead_pct
      .total_cmp(&left.overhead_pct)
      .then_with(|| left.symbol.cmp(&right.symbol))
  });
  out.truncate(limit);
  out
}

/// Runs `perf report -g folded` and stores its output next to the profile.
#[cfg(target_os = "linux")]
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
#[cfg(target_os = "linux")]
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
