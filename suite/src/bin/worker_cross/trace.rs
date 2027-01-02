//! Syscall / loopback TCP tracer (`bpftrace` + `perf stat`) and host serial-window check.

#[cfg(target_os = "linux")]
use core::{
  ffi::{c_int, c_long},
  mem::size_of,
};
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

/// `sys_enter_connect` for `AF_UNIX` only (used when kernel socket tracepoints track TCP).
#[cfg(target_os = "linux")]
const BPFTRACE_CONNECT_UNIX: &str = "\
tracepoint:syscalls:sys_enter_connect {
  if (args->uservaddr != 0) {
    $ua = uptr(args->uservaddr);
    $fam = (uint64)(*(uint16 *)$ua);
    if ($fam == (uint64)1) {
      @int_conn = count();
      @int_fd[tid] = (int64)args->fd;
      @int_fd_set[tid] = 1;
    }
  }
}
";

/// `sys_enter_connect` for `AF_UNIX` + IPv4/IPv6 loopback/service ports (fallback when
/// kernel `sock:inet_sock_set_state` / `sock:sock_send_length` tracepoints are absent).
#[cfg(target_os = "linux")]
const BPFTRACE_CONNECT_ALL: &str = "\
tracepoint:syscalls:sys_enter_connect {
  if (args->uservaddr != 0) {
    $ua = uptr(args->uservaddr);
    $fam = (uint64)(*(uint16 *)$ua);
    if ($fam == (uint64)1) {
      @int_conn = count();
      @int_fd[tid] = (int64)args->fd;
      @int_fd_set[tid] = 1;
    } else if ($fam == (uint64)2) {
      $p0 = (uint64)(*(uint8 *)($ua + 2));
      $p1 = (uint64)(*(uint8 *)($ua + 3));
      $port = ($p0 << 8) | $p1;
      $ip0 = (uint64)(*(uint8 *)($ua + 4));
      if ($ip0 == (uint64)127 || $port == 5432 || $port == 9010 || $port == 6379 || $port == 3306 || $port == 1521 || $port == 2379) {
        @int_conn = count();
        @int_fd[tid] = (int64)args->fd;
        @int_fd_set[tid] = 1;
      }
    } else if ($fam == (uint64)10) {
      $p0 = (uint64)(*(uint8 *)($ua + 2));
      $p1 = (uint64)(*(uint8 *)($ua + 3));
      $port = ($p0 << 8) | $p1;
      $w0 = (uint64)(*(uint32 *)($ua + 8));
      $w1 = (uint64)(*(uint32 *)($ua + 12));
      $w2 = (uint64)(*(uint32 *)($ua + 16));
      $w3 = (uint64)(*(uint32 *)($ua + 20));
      $v6_lo = ($w0 == (uint64)0 && $w1 == (uint64)0 && $w2 == (uint64)0 && $w3 == (uint64)0x01000000);
      $v4m_lo = ($w0 == (uint64)0 && $w1 == (uint64)0 && $w2 == (uint64)0xffff0000 && (uint64)(*(uint8 *)($ua + 20)) == (uint64)127);
      if ($v6_lo || $v4m_lo || $port == 5432 || $port == 9010 || $port == 6379 || $port == 3306 || $port == 1521 || $port == 2379) {
        @int_conn = count();
        @int_fd[tid] = (int64)args->fd;
        @int_fd_set[tid] = 1;
      }
    }
  }
}
";

/// Common per-FD syscall send/close probes and global syscall/context-switch counters.
#[cfg(target_os = "linux")]
const BPFTRACE_PROG_COMMON: &str = "\
tracepoint:syscalls:sys_exit_connect /@int_fd_set[tid]/ {
  $fd = @int_fd[tid];
  let $_d = delete(@int_fd[tid]);
  let $_s = delete(@int_fd_set[tid]);
  @tracked[pid, $fd] = 1;
}
tracepoint:syscalls:sys_enter_sendto /@tracked[pid, (int64)args->fd]/ { @int_send = count(); }
tracepoint:syscalls:sys_enter_sendmsg /@tracked[pid, (int64)args->fd]/ { @int_send = count(); }
tracepoint:syscalls:sys_enter_writev /@tracked[pid, (int64)args->fd]/ { @int_send = count(); }
tracepoint:syscalls:sys_enter_write /@tracked[pid, (int64)args->fd]/ { @int_send = count(); }
tracepoint:syscalls:sys_enter_close /@tracked[pid, (int64)args->fd]/ {
  let $_c = delete(@tracked[pid, (int64)args->fd]);
}
tracepoint:syscalls:sys_enter_* { @sys = count(); }
tracepoint:sched:sched_switch { @ctx = count(); }
";

/// Kernel socket-layer TCP probes covering both syscalls and `io_uring` (including
/// `IOSQE_FIXED_FILE`). Tracks individual `struct sock *` pointers for loopback or
/// internal service ports only, so remote quorum peers and disk WAL writes are excluded.
#[cfg(target_os = "linux")]
const BPFTRACE_SOCK_TCP: &str = "
tracepoint:sock:inet_sock_set_state {
  if (args->oldstate == 7 && args->newstate == 2) {
    $fam = args->family;
    $dp = args->dport;
    $svc = ($dp == 5432 || $dp == 9010 || $dp == 6379 || $dp == 3306 || $dp == 1521 || $dp == 2379);
    if ($fam == 2) {
      if (args->daddr[0] == 127 || $svc) {
        @int_conn = count();
        @tracked_sk[args->skaddr] = 1;
      }
    } else if ($fam == 10) {
      $v6_lo = (args->daddr_v6[0] == 0 && args->daddr_v6[1] == 0 && args->daddr_v6[2] == 0 && args->daddr_v6[3] == 0 && args->daddr_v6[4] == 0 && args->daddr_v6[5] == 0 && args->daddr_v6[6] == 0 && args->daddr_v6[7] == 0 && args->daddr_v6[8] == 0 && args->daddr_v6[9] == 0 && args->daddr_v6[10] == 0 && args->daddr_v6[11] == 0 && args->daddr_v6[12] == 0 && args->daddr_v6[13] == 0 && args->daddr_v6[14] == 0 && args->daddr_v6[15] == 1);
      $v4m_lo = (args->daddr_v6[0] == 0 && args->daddr_v6[1] == 0 && args->daddr_v6[2] == 0 && args->daddr_v6[3] == 0 && args->daddr_v6[4] == 0 && args->daddr_v6[5] == 0 && args->daddr_v6[6] == 0 && args->daddr_v6[7] == 0 && args->daddr_v6[8] == 0 && args->daddr_v6[9] == 0 && args->daddr_v6[10] == 0xff && args->daddr_v6[11] == 0xff && args->daddr_v6[12] == 127);
      if ($v6_lo || $v4m_lo || $svc) {
        @int_conn = count();
        @tracked_sk[args->skaddr] = 1;
      }
    }
  } else if (args->newstate == 7 && @tracked_sk[args->skaddr]) {
    let $_d = delete(@tracked_sk[args->skaddr]);
  }
}
tracepoint:tcp:tcp_destroy_sock /@tracked_sk[args->skaddr]/ {
  let $_d = delete(@tracked_sk[args->skaddr]);
}
tracepoint:sock:sock_send_length /@tracked_sk[args->sk]/ {
  @int_send = count();
}
";

/// Per-request / per-FD `io_uring` send tracking via `io_uring_file_get` (never binds
/// a whole `io_uring` `ctx`, so inter-node quorum connects never taint disk WAL writes).
#[cfg(target_os = "linux")]
const BPFTRACE_IO_URING_SUBMIT: &str = "
tracepoint:io_uring:io_uring_file_get {
  @uring_req_fd[args->ctx, args->req] = (int64)args->fd;
  @uring_req_set[args->ctx, args->req] = 1;
}
tracepoint:io_uring:io_uring_submit_req /@uring_req_set[args->ctx, args->req]/ {
  $fd = @uring_req_fd[args->ctx, args->req];
  let $_d = delete(@uring_req_fd[args->ctx, args->req]);
  let $_s = delete(@uring_req_set[args->ctx, args->req]);
  if (@tracked[pid, $fd] && (args->opcode == 2 || args->opcode == 5 || args->opcode == 9 || args->opcode == 23 || args->opcode == 26 || args->opcode == 47 || args->opcode == 48)) {
    @int_send = count();
  }
}
tracepoint:io_uring:io_uring_complete /@uring_req_set[args->ctx, args->req]/ {
  let $_d = delete(@uring_req_fd[args->ctx, args->req]);
  let $_s = delete(@uring_req_set[args->ctx, args->req]);
}
";

#[cfg(target_os = "linux")]
fn has_trace_event(rel: &str) -> bool {
  let p1 = format!("/sys/kernel/tracing/events/{rel}/format");
  let p2 = format!("/sys/kernel/debug/tracing/events/{rel}/format");
  Path::new(&p1).is_file() || Path::new(&p2).is_file()
}

#[cfg(target_os = "linux")]
fn bpftrace_program() -> String {
  let has_sock_tp = has_trace_event("sock/inet_sock_set_state")
    && has_trace_event("sock/sock_send_length")
    && has_trace_event("tcp/tcp_destroy_sock");
  let has_uring_tp = has_trace_event("io_uring/io_uring_file_get")
    && has_trace_event("io_uring/io_uring_submit_req")
    && has_trace_event("io_uring/io_uring_complete");
  let mut prog = String::from(if has_sock_tp {
    BPFTRACE_CONNECT_UNIX
  } else {
    BPFTRACE_CONNECT_ALL
  });
  prog.push_str(BPFTRACE_PROG_COMMON);
  if has_sock_tp {
    prog.push_str(BPFTRACE_SOCK_TCP);
  }
  if has_uring_tp {
    prog.push_str(BPFTRACE_IO_URING_SUBMIT);
  }
  prog
}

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

/// Resolves Linux kernel `CLK_TCK` (`USER_HZ`) from `/proc/self/auxv` (`AT_CLKTCK`)
/// with fallback to `sysconf(_SC_CLK_TCK)`.
#[cfg(target_os = "linux")]
pub(super) fn clk_tck() -> Option<f64> {
  if let Ok(raw) = fs::read("/proc/self/auxv") {
    let word = size_of::<usize>();
    let step = word * 2;
    for chunk in raw.chunks_exact(step) {
      let key = usize::from_ne_bytes(chunk[..word].try_into().ok()?);
      let val = usize::from_ne_bytes(chunk[word..].try_into().ok()?);
      if key == 0 {
        break;
      }
      if key == 17 && val > 0 {
        return Some(val as f64);
      }
    }
  }
  const SC_CLK_TCK: c_int = 2;
  unsafe extern "C" {
    fn sysconf(name: c_int) -> c_long;
  }
  // SAFETY: `sysconf(_SC_CLK_TCK)` reads a process-wide kernel constant without pointer args.
  let hz = unsafe { sysconf(SC_CLK_TCK) };
  (hz > 0).then_some(hz as f64)
}

#[cfg(not(target_os = "linux"))]
pub(super) fn clk_tck() -> Option<f64> {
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

#[cfg(target_os = "linux")]
fn find_listen_inode(path: &str, port: u16) -> Option<String> {
  let raw = fs::read_to_string(path).ok()?;
  for line in raw.lines().skip(1) {
    let cols: Vec<&str> = line.split_whitespace().collect();
    if cols.len() < 10 || cols[3] != "0A" {
      continue;
    }
    let Some((_, hex_port)) = cols[1].rsplit_once(':') else {
      continue;
    };
    if u16::from_str_radix(hex_port, 16).ok() == Some(port) {
      return Some(format!("socket:[{}]", cols[9]));
    }
  }
  None
}

/// Probes `/proc` for a listening socket PID on `port` or matching `competitor` binary name.
#[cfg(target_os = "linux")]
pub(super) fn detect_target_pid(port: u16, competitor: &str) -> Option<u32> {
  let inode =
    find_listen_inode("/proc/net/tcp", port).or_else(|| find_listen_inode("/proc/net/tcp6", port));
  let proc_entries = fs::read_dir("/proc").ok()?;
  let mut pids = Vec::new();
  for entry in proc_entries.flatten() {
    if let Ok(pid) = entry.file_name().to_string_lossy().parse::<u32>() {
      pids.push(pid);
    }
  }
  if let Some(target_link) = inode {
    for &pid in &pids {
      let Ok(fds) = fs::read_dir(format!("/proc/{pid}/fd")) else {
        continue;
      };
      for fd in fds.flatten() {
        if let Ok(link) = fs::read_link(fd.path())
          && link.to_string_lossy() == target_link
        {
          return Some(pid);
        }
      }
    }
  }
  let hint = match competitor {
    "anydb_worker" | "anydb_tcp" => "anydbd",
    "pg_ref" => "postgres",
    "tidb" => "tidb-server",
    "rustfs" => "rustfs",
    "valkey" => "valkey-server",
    "redis" => "redis-server",
    other => other,
  };
  for pid in pids {
    if let Ok(comm) = fs::read_to_string(format!("/proc/{pid}/comm"))
      && comm.trim() == hint
    {
      return Some(pid);
    }
  }
  None
}

#[cfg(not(target_os = "linux"))]
pub(super) fn detect_target_pid(_port: u16, _competitor: &str) -> Option<u32> {
  None
}

/// Starts `bpftrace` (preferred) or `perf stat` attached to `target_pid`.
#[cfg(target_os = "linux")]
pub(super) fn start_trace(rt: &Runtime, target_pid: u32, work_dir: &WorkDir) -> TraceHandle {
  if find_in_path("bpftrace") {
    let out_path = work_dir.file("bpftrace.out");
    let prog = bpftrace_program();
    let script = format!(
      "exec bpftrace -p {target_pid} -e {} > {} 2>&1",
      shell_quote(&prog),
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
