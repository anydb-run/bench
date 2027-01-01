//! Syscall / loopback TCP tracer (`bpftrace` + `perf stat`) and host serial-window check.

#[cfg(target_os = "linux")]
use std::path::PathBuf;
#[cfg(target_os = "linux")]
use std::{env, time::Duration};
use std::{fs, path::Path, process};

use anydb_bench::{proc_util, work_dir::WorkDir};
use hio::{Runtime, proc::StdioMode, watch::wait_proc_exit};
#[cfg(target_os = "linux")]
use hio::{
  proc::{ProcSignal, ProcSpawnDriver},
  time::timeout,
  watch::ProcExitStatus,
};

use super::http::div_f;

#[cfg(target_os = "linux")]
const TRACE_STOP_TIMEOUT: Duration = Duration::from_secs(10);

/// `bpftrace` program inspecting internal loopback/port connect and send syscalls.
/// Excludes external HTTP accept sockets by tracking only FDs opened via internal
/// loopback/service port `connect(2)` calls (ports 5432, 9010, 6379 or loopback).
#[cfg(target_os = "linux")]
const BPFTRACE_PROG: &str = "\
tracepoint:syscalls:sys_enter_connect {
  $sa = (struct sockaddr_in *)args->uservaddr;
  if ($sa->sin_family == 2) {
    $port = (($sa->sin_port & 0xff) << 8) | ($sa->sin_port >> 8);
    $ip0 = (uint32)($sa->sin_addr.s_addr & 0xff);
    if ($port == 5432 || $port == 9010 || $port == 6379 || $ip0 == 127) {
      @int_conn = count();
      @int_fd[tid] = args->fd;
    }
  }
  @sys = count();
}
tracepoint:syscalls:sys_exit_connect /@int_fd[tid]/ {
  $fd = @int_fd[tid];
  delete(@int_fd[tid]);
  if (args->ret >= 0 || args->ret == -115) {
    @tracked[pid, $fd] = 1;
  }
}
tracepoint:syscalls:sys_enter_sendto {
  if (@tracked[pid, args->fd]) { @int_send = count(); }
  @sys = count();
}
tracepoint:syscalls:sys_enter_close /@tracked[pid, args->fd]/ {
  delete(@tracked[pid, args->fd]);
}
tracepoint:syscalls:sys_enter_* { @sys = count(); }
tracepoint:sched:sched_switch { @ctx = count(); }
";

/// Optional syscall, context-switch, and loopback TCP audit metrics.
#[derive(Clone, Default)]
pub(super) struct TraceMetrics {
  pub(super) trace_status: String,
  pub(super) syscall_per_req: Option<f64>,
  pub(super) ctx_switch_per_req: Option<f64>,
  pub(super) internal_tcp_connect_cnt: Option<u64>,
  pub(super) internal_loopback_send_cnt: Option<u64>,
}

impl TraceMetrics {
  pub(super) fn disabled() -> Self {
    Self {
      trace_status: String::from("disabled"),
      ..Self::default()
    }
  }

  pub(super) fn unavailable(reason: impl Into<String>) -> Self {
    Self {
      trace_status: format!("unavailable:{}", reason.into()),
      ..Self::default()
    }
  }
}

/// Active child sampler running during one measured window.
pub(super) enum TraceHandle {
  #[cfg(target_os = "linux")]
  Bpftrace {
    pid: u32,
    out_path: PathBuf,
  },
  #[cfg(target_os = "linux")]
  PerfStat {
    pid: u32,
    out_path: PathBuf,
  },
  Unavailable(String),
}

/// Checks `/proc/<pid>/statm` and `/proc/<pid>/status` `VmHWM` for server RSS in bytes.
#[cfg(target_os = "linux")]
pub(super) fn read_pid_rss_byte(pid: u32) -> Option<u64> {
  let status = fs::read_to_string(format!("/proc/{pid}/status")).ok()?;
  for line in status.lines() {
    if let Some(rest) = line
      .strip_prefix("VmHWM:")
      .or_else(|| line.strip_prefix("VmRSS:"))
    {
      let kb: u64 = rest.split_whitespace().next()?.parse().ok()?;
      return Some(kb.saturating_mul(1024));
    }
  }
  None
}

#[cfg(not(target_os = "linux"))]
pub(super) fn read_pid_rss_byte(_pid: u32) -> Option<u64> {
  None
}

/// Checks `/proc/<pid>/stat` user+sys CPU ticks for approximate utilization.
#[cfg(target_os = "linux")]
pub(super) fn read_pid_cpu_ticks(pid: u32) -> Option<u64> {
  let raw = fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
  let (_, tail) = raw.rsplit_once(')')?;
  let fields: Vec<&str> = tail.split_whitespace().collect();
  let utime: u64 = fields.get(11)?.parse().ok()?;
  let stime: u64 = fields.get(12)?.parse().ok()?;
  Some(utime.saturating_add(stime))
}

#[cfg(not(target_os = "linux"))]
pub(super) fn read_pid_cpu_ticks(_pid: u32) -> Option<u64> {
  None
}

#[cfg(target_os = "linux")]
fn find_in_path(bin: &str) -> bool {
  let Some(path_var) = env::var_os("PATH") else {
    return false;
  };
  env::split_paths(&path_var)
    .map(|dir| dir.join(bin))
    .any(|p| p.is_file())
}

/// Starts `bpftrace` (preferred) or `perf stat` attached to `target_pid`.
#[cfg(target_os = "linux")]
pub(super) fn start_trace(rt: &Runtime, target_pid: u32, work_dir: &WorkDir) -> TraceHandle {
  if find_in_path("bpftrace") {
    let out_path = work_dir.file("bpftrace.out");
    let script = format!(
      "exec bpftrace -p {target_pid} -e {} > {} 2>&1",
      shell_quote(BPFTRACE_PROG),
      shell_quote(&out_path.to_string_lossy())
    );
    let args = [String::from("-c"), script];
    match proc_util::spawn(
      rt,
      Path::new("sh"),
      &args,
      StdioMode::Null,
      StdioMode::Null,
      &[],
    ) {
      Ok(pid) => return TraceHandle::Bpftrace { pid, out_path },
      Err(err) => return TraceHandle::Unavailable(err),
    }
  }
  if find_in_path("perf") {
    let out_path = work_dir.file("perf_stat.out");
    let script = format!(
      "exec perf stat -x, -p {target_pid} -e 'syscalls:sys_enter_*,sched:sched_switch' > {} 2>&1",
      shell_quote(&out_path.to_string_lossy())
    );
    let args = [String::from("-c"), script];
    match proc_util::spawn(
      rt,
      Path::new("sh"),
      &args,
      StdioMode::Null,
      StdioMode::Null,
      &[],
    ) {
      Ok(pid) => return TraceHandle::PerfStat { pid, out_path },
      Err(err) => return TraceHandle::Unavailable(err),
    }
  }
  TraceHandle::Unavailable(String::from("neither bpftrace nor perf found in PATH"))
}

#[cfg(not(target_os = "linux"))]
pub(super) fn start_trace(_rt: &Runtime, _target_pid: u32, _work_dir: &WorkDir) -> TraceHandle {
  TraceHandle::Unavailable(String::from("syscall tracing only supported on Linux"))
}

/// Stops the active tracer and parses captured metrics without fabricating zeroes.
pub(super) async fn stop_trace(rt: &Runtime, handle: TraceHandle, req_cnt: usize) -> TraceMetrics {
  #[cfg(not(target_os = "linux"))]
  let _ = (rt, req_cnt);
  match handle {
    TraceHandle::Unavailable(reason) => TraceMetrics::unavailable(reason),
    #[cfg(target_os = "linux")]
    TraceHandle::Bpftrace { pid, out_path } => {
      let _ = rt.driver().proc_kill(pid, ProcSignal::Interrupt);
      match timeout(TRACE_STOP_TIMEOUT, wait_proc_exit(pid)).await {
        Ok(Ok(ProcExitStatus::Exited(0))) | Ok(Ok(ProcExitStatus::Signaled(_))) => {}
        Ok(Ok(ProcExitStatus::Exited(code))) => {
          return TraceMetrics::unavailable(format!("bpftrace exited with {code}"));
        }
        Ok(Err(err)) => return TraceMetrics::unavailable(format!("bpftrace wait: {err}")),
        Err(_) => {
          let _ = rt.driver().proc_kill(pid, ProcSignal::Kill);
          return TraceMetrics::unavailable(String::from("bpftrace stop timed out"));
        }
      }
      let Ok(text) = fs::read_to_string(&out_path) else {
        return TraceMetrics::unavailable(String::from("missing bpftrace output"));
      };
      parse_bpftrace_output(&text, req_cnt)
    }
    #[cfg(target_os = "linux")]
    TraceHandle::PerfStat { pid, out_path } => {
      let _ = rt.driver().proc_kill(pid, ProcSignal::Interrupt);
      match timeout(TRACE_STOP_TIMEOUT, wait_proc_exit(pid)).await {
        Ok(Ok(ProcExitStatus::Exited(0))) | Ok(Ok(ProcExitStatus::Signaled(_))) => {}
        Ok(Ok(ProcExitStatus::Exited(code))) => {
          return TraceMetrics::unavailable(format!("perf stat exited with {code}"));
        }
        Ok(Err(err)) => return TraceMetrics::unavailable(format!("perf stat wait: {err}")),
        Err(_) => {
          let _ = rt.driver().proc_kill(pid, ProcSignal::Kill);
          return TraceMetrics::unavailable(String::from("perf stat stop timed out"));
        }
      }
      let Ok(text) = fs::read_to_string(&out_path) else {
        return TraceMetrics::unavailable(String::from("missing perf stat output"));
      };
      parse_perf_stat_output(&text, req_cnt)
    }
  }
}

#[cfg(target_os = "linux")]
fn parse_bpftrace_output(text: &str, req_cnt: usize) -> TraceMetrics {
  if !text.contains("Attaching") && (text.contains("ERROR") || text.contains("Permission denied")) {
    return TraceMetrics::unavailable(String::from("bpftrace attach failed"));
  }
  let (mut sys_cnt, mut ctx_cnt, mut conn_cnt, mut send_cnt) = (0_u64, 0_u64, 0_u64, 0_u64);
  let (mut saw_sys, mut saw_ctx) = (false, false);
  for line in text.lines().map(str::trim) {
    if let Some((k, v)) = line.split_once(':')
      && let Ok(val) = v.trim().parse::<u64>()
    {
      match k.trim() {
        "@sys" => {
          sys_cnt = val;
          saw_sys = true;
        }
        "@ctx" => {
          ctx_cnt = val;
          saw_ctx = true;
        }
        "@int_conn" => conn_cnt = val,
        "@int_send" => send_cnt = val,
        _ => {}
      }
    }
  }
  if !saw_sys && !saw_ctx {
    return TraceMetrics::unavailable(String::from("bpftrace produced no @sys/@ctx counters"));
  }
  TraceMetrics {
    trace_status: String::from("collected_bpftrace"),
    syscall_per_req: saw_sys.then(|| div_f(sys_cnt as f64, req_cnt as f64)),
    ctx_switch_per_req: saw_ctx.then(|| div_f(ctx_cnt as f64, req_cnt as f64)),
    internal_tcp_connect_cnt: Some(conn_cnt),
    internal_loopback_send_cnt: Some(send_cnt),
  }
}

#[cfg(target_os = "linux")]
fn parse_perf_stat_output(text: &str, req_cnt: usize) -> TraceMetrics {
  let (mut sys_tot, mut ctx_tot) = (0_u64, 0_u64);
  let (mut saw_sys, mut saw_ctx) = (false, false);
  for line in text.lines().map(str::trim) {
    let parts: Vec<&str> = line.split(',').collect();
    if parts.len() < 3 {
      continue;
    }
    let Ok(val) = parts[0].trim().parse::<u64>() else {
      continue;
    };
    let ev = parts[2].trim();
    if ev.starts_with("syscalls:sys_enter_") {
      sys_tot = sys_tot.saturating_add(val);
      saw_sys = true;
    } else if ev == "sched:sched_switch" {
      ctx_tot = ctx_tot.saturating_add(val);
      saw_ctx = true;
    }
  }
  if !saw_sys && !saw_ctx {
    return TraceMetrics::unavailable(String::from("perf stat produced no counters"));
  }
  TraceMetrics {
    trace_status: String::from("partial_perf_only"),
    syscall_per_req: saw_sys.then(|| div_f(sys_tot as f64, req_cnt as f64)),
    ctx_switch_per_req: saw_ctx.then(|| div_f(ctx_tot as f64, req_cnt as f64)),
    internal_tcp_connect_cnt: None,
    internal_loopback_send_cnt: None,
  }
}

/// Checks whether competing heavy benchmark or compiler jobs are active on host.
pub(super) async fn check_exclusive_window(rt: &Runtime, work_dir: &WorkDir) -> (bool, String) {
  let out_path = work_dir.file("ps_serial.txt");
  let script = format!(
    "ps -eo pid,comm --no-headers > {} 2>/dev/null || true",
    shell_quote(&out_path.to_string_lossy())
  );
  let args = [String::from("-c"), script];
  let Ok(pid) = proc_util::spawn(
    rt,
    Path::new("sh"),
    &args,
    StdioMode::Null,
    StdioMode::Null,
    &[],
  ) else {
    return (true, String::from("ps unavailable"));
  };
  let _ = wait_proc_exit(pid).await;
  let Ok(text) = fs::read_to_string(&out_path) else {
    return (true, String::from("ps unavailable"));
  };
  let self_pid = process::id();
  let mut busy = Vec::new();
  for line in text.lines() {
    let mut parts = line.split_whitespace();
    let (Some(p_str), Some(comm)) = (parts.next(), parts.next()) else {
      continue;
    };
    if p_str.parse::<u32>().ok() == Some(self_pid) {
      continue;
    }
    if matches!(
      comm,
      "cargo" | "rustc" | "go-ycsb" | "go-tpc" | "sysbench" | "memtier_benchmark" | "valkey_tcp"
    ) {
      busy.push(format!("{p_str}:{comm}"));
    }
  }
  if busy.is_empty() {
    (true, String::from("no competing bench/build processes"))
  } else {
    (false, format!("competing processes: {}", busy.join(", ")))
  }
}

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
