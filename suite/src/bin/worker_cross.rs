//! Cross-protocol EV1_07 benchmark runner (`worker_cross`).
//!
//! Compares Group A (`embedded_worker`, zero loopback TCP), Group B
//! (`external_tcp_anydb`), and Group C (`external_tcp_competitor` across
//! Redis, Valkey 9.2.2, TiDB, PostgreSQL reference, and RustFS) and emits
//! `<out>-worker-cross.{json,md}` for `docker/gate.py`.

#[path = "worker_cross/cli.rs"]
mod cli;
#[path = "worker_cross/http.rs"]
mod http;
#[path = "worker_cross/trace.rs"]
mod trace;

use core::fmt::Write as FmtWrite;
use std::{
  env, fs,
  io::{self, BufWriter, Write},
  path::Path,
  process::ExitCode,
  slice::from_ref,
  time::{Instant, SystemTime, UNIX_EPOCH},
};

use anydb_bench::{env_check::EnvInfo, proc_util, report::float_value, work_dir::WorkDir};
use cli::{CliCfg, GroupKind, TargetSpec, USAGE, WorkloadKind, err_s, parse_cli, parse_http_url};
use hio::{Runtime, RuntimeBuilder};
use http::{
  HttpRunOut, build_default_deploy_json, div_f, post_json, run_http_case, seed_s3_keys, seed_target,
};
use ihash::{HashMap, HashMapExt};
use sonic_rs::{Array, Object, Value, to_string_pretty};
use trace::{
  TraceMetrics, check_exclusive_window, clk_tck, detect_target_pid, read_pid_cpu_ticks,
  read_pid_rss_byte, start_trace, stop_trace,
};

struct GroupRow {
  group: GroupKind,
  competitor_name: String,
  persistence_tier: &'static str,
  persistence_params: &'static str,
  tracked_pid: Option<u32>,
  workload: WorkloadKind,
  payload_bytes: usize,
  concurrency: usize,
  out: HttpRunOut,
  cpu_pct: Option<f64>,
  peak_rss_byte: Option<u64>,
  trace: TraceMetrics,
}

struct DecompRow {
  kind: &'static str,
  workload: WorkloadKind,
  payload_bytes: usize,
  concurrency: usize,
  lhs_group: &'static str,
  rhs_group: &'static str,
  lhs_persistence_tier: &'static str,
  rhs_persistence_tier: &'static str,
  competitor_name: String,
  qps_ratio: f64,
  p50_diff_us: f64,
  p99_diff_us: f64,
  p50_ratio: f64,
  p99_ratio: f64,
  syscall_saved_per_req: Option<f64>,
  ctx_switch_saved_per_req: Option<f64>,
  cpu_saved_pct: Option<f64>,
}

fn opt_f64(val: Option<f64>) -> Value {
  val.map_or_else(Value::new_null, float_value)
}

fn opt_u64(val: Option<u64>) -> Value {
  val.map_or_else(Value::new_null, Value::new_u64)
}

fn run_one_target(
  rt: &Runtime,
  cfg: &CliCfg,
  target: &TargetSpec,
  work_dir: &WorkDir,
) -> Result<Vec<GroupRow>, String> {
  let target_workloads = target.effective_workloads(&cfg.workload_li);
  if target_workloads.is_empty() {
    proc_util::progress(
      Some("worker_cross"),
      &format!(
        "skipping {} ({}): no matching workloads in {}",
        target.competitor_name,
        target.group.name(),
        cfg.workload_mix
      ),
    );
    return Ok(Vec::new());
  }
  rt.block_on(Box::pin(seed_target(
    &target.endpoint,
    cfg.payload_bytes,
    &target_workloads,
  )))?;
  let mut rows = Vec::new();
  let track_pid = target
    .pid
    .or_else(|| detect_target_pid(target.endpoint.port, &target.competitor_name));
  let clk_hz = clk_tck();
  for &workload in &target_workloads {
    let sizes: &[usize] = if workload == WorkloadKind::S3SmallMidRw {
      &cfg.s3_size_li
    } else {
      from_ref(&cfg.payload_bytes)
    };
    for (size_idx, &payload_bytes) in sizes.iter().enumerate() {
      if workload == WorkloadKind::S3SmallMidRw && size_idx > 0 {
        rt.block_on(Box::pin(seed_s3_keys(&target.endpoint, payload_bytes)))?;
      }
      for &conc in &cfg.concurrency_li {
        let handle = match (cfg.trace_syscall, track_pid) {
          (true, Some(pid)) => Some(start_trace(rt, pid, work_dir)),
          (true, None) => None,
          (false, _) => None,
        };
        let cpu_before = track_pid.and_then(read_pid_cpu_ticks);
        let t0 = Instant::now();
        let http_res = run_http_case(target, cfg, workload, payload_bytes, conc);
        let wall_s = t0.elapsed().as_secs_f64();
        let cpu_after = track_pid.and_then(read_pid_cpu_ticks);
        let rss = track_pid.and_then(read_pid_rss_byte);
        let trace_res = match (cfg.trace_syscall, handle) {
          (true, Some(h)) => {
            let reqs = http_res.as_ref().map_or(0, |r| r.req_cnt);
            rt.block_on(Box::pin(stop_trace(rt, h, reqs)))
          }
          (true, None) => TraceMetrics::unavailable("target pid not provided or detected"),
          (false, _) => TraceMetrics::disabled(),
        };
        let out = http_res?;
        let cpu_pct = match (cpu_before, cpu_after, clk_hz) {
          (Some(b), Some(a), Some(hz)) if wall_s > 0.05 && hz > 0.0 => {
            Some((a.saturating_sub(b) as f64 / hz) / wall_s * 100.0)
          }
          _ => None,
        };
        rows.push(GroupRow {
          group: target.group,
          competitor_name: target.competitor_name.clone(),
          persistence_tier: target.persistence_tier,
          persistence_params: target.persistence_params,
          tracked_pid: track_pid,
          workload,
          payload_bytes,
          concurrency: conc,
          out,
          cpu_pct,
          peak_rss_byte: rss,
          trace: trace_res,
        });
      }
    }
  }
  Ok(rows)
}

fn build_decomposition(cfg: &CliCfg, rows: &[GroupRow]) -> Vec<DecompRow> {
  let mut out = Vec::new();
  for &workload in &cfg.workload_li {
    let sizes: &[usize] = if workload == WorkloadKind::S3SmallMidRw {
      &cfg.s3_size_li
    } else {
      from_ref(&cfg.payload_bytes)
    };
    for &payload_bytes in sizes {
      for &conc in &cfg.concurrency_li {
        let a = rows.iter().find(|r| {
          r.group == GroupKind::EmbeddedWorker
            && r.workload == workload
            && r.payload_bytes == payload_bytes
            && r.concurrency == conc
        });
        let b = rows.iter().find(|r| {
          r.group == GroupKind::ExternalTcpAnydb
            && r.workload == workload
            && r.payload_bytes == payload_bytes
            && r.concurrency == conc
        });
        if let (Some(ar), Some(br)) = (a, b) {
          let sys_saved = match (ar.trace.syscall_per_req, br.trace.syscall_per_req) {
            (Some(sa), Some(sb)) => Some(sb - sa),
            _ => None,
          };
          let ctx_saved = match (ar.trace.ctx_switch_per_req, br.trace.ctx_switch_per_req) {
            (Some(ca), Some(cb)) => Some(cb - ca),
            _ => None,
          };
          out.push(DecompRow {
            kind: "a_vs_b",
            workload,
            payload_bytes,
            concurrency: conc,
            lhs_group: ar.group.name(),
            rhs_group: br.group.name(),
            lhs_persistence_tier: ar.persistence_tier,
            rhs_persistence_tier: br.persistence_tier,
            competitor_name: br.competitor_name.clone(),
            qps_ratio: div_f(ar.out.qps, br.out.qps),
            p50_diff_us: ar.out.p50_us - br.out.p50_us,
            p99_diff_us: ar.out.p99_us - br.out.p99_us,
            p50_ratio: div_f(ar.out.p50_us, br.out.p50_us),
            p99_ratio: div_f(ar.out.p99_us, br.out.p99_us),
            syscall_saved_per_req: sys_saved,
            ctx_switch_saved_per_req: ctx_saved,
            cpu_saved_pct: None,
          });
        }
        for cr in rows.iter().filter(|r| {
          r.group == GroupKind::ExternalTcpCompetitor
            && r.workload == workload
            && r.payload_bytes == payload_bytes
            && r.concurrency == conc
        }) {
          if let Some(br) = b {
            out.push(DecompRow {
              kind: "b_vs_c",
              workload,
              payload_bytes,
              concurrency: conc,
              lhs_group: br.group.name(),
              rhs_group: cr.group.name(),
              lhs_persistence_tier: br.persistence_tier,
              rhs_persistence_tier: cr.persistence_tier,
              competitor_name: cr.competitor_name.clone(),
              qps_ratio: div_f(br.out.qps, cr.out.qps),
              p50_diff_us: br.out.p50_us - cr.out.p50_us,
              p99_diff_us: br.out.p99_us - cr.out.p99_us,
              p50_ratio: div_f(br.out.p50_us, cr.out.p50_us),
              p99_ratio: div_f(br.out.p99_us, cr.out.p99_us),
              syscall_saved_per_req: None,
              ctx_switch_saved_per_req: None,
              cpu_saved_pct: None,
            });
          }
          if let Some(ar) = a {
            let cpu_saved = match (ar.cpu_pct, cr.cpu_pct) {
              (Some(ca), Some(cc)) if cc > 0.0 => Some((cc - ca) / cc * 100.0),
              _ => None,
            };
            out.push(DecompRow {
              kind: "a_vs_c",
              workload,
              payload_bytes,
              concurrency: conc,
              lhs_group: ar.group.name(),
              rhs_group: cr.group.name(),
              lhs_persistence_tier: ar.persistence_tier,
              rhs_persistence_tier: cr.persistence_tier,
              competitor_name: cr.competitor_name.clone(),
              qps_ratio: div_f(ar.out.qps, cr.out.qps),
              p50_diff_us: ar.out.p50_us - cr.out.p50_us,
              p99_diff_us: ar.out.p99_us - cr.out.p99_us,
              p50_ratio: div_f(ar.out.p50_us, cr.out.p50_us),
              p99_ratio: div_f(ar.out.p99_us, cr.out.p99_us),
              syscall_saved_per_req: None,
              ctx_switch_saved_per_req: None,
              cpu_saved_pct: cpu_saved,
            });
          }
        }
      }
    }
  }
  out
}

type DigestKey = (u8, usize, usize, u64);
type DigestVal = (u16, [u8; 32]);

fn check_consistency(rows: &[GroupRow]) -> (bool, u64, String) {
  let err_tot: u64 = rows.iter().map(|r| r.out.err_cnt).sum();
  if err_tot > 0 {
    let first_err = rows
      .iter()
      .find_map(|r| r.out.last_err.as_deref())
      .unwrap_or("none");
    return (
      false,
      err_tot,
      format!("http errors recorded: {err_tot} (first={first_err})"),
    );
  }
  let mut ref_map: HashMap<DigestKey, DigestVal> = HashMap::new();
  let mut checked = 0_usize;
  let mut mismatch_cnt = 0_u64;
  let mut first_mismatch = None;
  for r in rows {
    for &(seed, status, digest) in &r.out.digest_li {
      let key = (r.workload.id(), r.payload_bytes, r.concurrency, seed);
      if let Some(&(exp_status, exp_dig)) = ref_map.get(&key) {
        checked += 1;
        if status != exp_status || digest != exp_dig {
          mismatch_cnt += 1;
          if first_mismatch.is_none() {
            first_mismatch = Some(format!(
              "mismatch on {} c{} seed={seed}: {}({}) != {}({exp_status})",
              r.workload.name(),
              r.concurrency,
              r.competitor_name,
              status,
              r.group.name()
            ));
          }
        }
      } else {
        ref_map.insert(key, (status, digest));
      }
    }
  }
  if let Some(detail) = first_mismatch {
    (false, mismatch_cnt, detail)
  } else {
    (
      true,
      0,
      format!("0 http errors; {checked} cross-group response digests verified"),
    )
  }
}

struct EvalMeta {
  mismatch_cnt: u64,
  zero_tcp_verified: bool,
  checks: Vec<(&'static str, bool, String)>,
}

fn eval_checks(
  cfg: &CliCfg,
  rows: &[GroupRow],
  serial_ok: bool,
  serial_detail: &str,
  env_info: &EnvInfo,
) -> EvalMeta {
  let mut expected = 0_usize;
  for target in &cfg.target_li {
    for w in target.effective_workloads(&cfg.workload_li) {
      let size_cnt = if w == WorkloadKind::S3SmallMidRw {
        cfg.s3_size_li.len()
      } else {
        1
      };
      expected += size_cnt * cfg.concurrency_li.len();
    }
  }
  let serial_clean = serial_ok && env_info.high_cpu_proc_li.is_empty();
  let serial_msg = if env_info.high_cpu_proc_li.is_empty() {
    serial_detail.to_owned()
  } else {
    format!(
      "{serial_detail}; high_cpu={}",
      env_info.high_cpu_proc_li.join(", ")
    )
  };
  let (cons_ok, mismatch_cnt, cons_detail) = check_consistency(rows);
  let (zero_tcp_ok, zero_tcp_detail) = if !cfg.trace_syscall {
    (false, String::from("unverified (--trace-syscall disabled)"))
  } else {
    let embedded: Vec<&GroupRow> = rows
      .iter()
      .filter(|r| r.group == GroupKind::EmbeddedWorker)
      .collect();
    let all_collected = !embedded.is_empty()
      && embedded.iter().all(|r| {
        r.trace.trace_status == "collected_bpftrace"
          && r.trace.internal_tcp_connect_cnt == Some(0)
          && r.trace.internal_loopback_send_cnt == Some(0)
      });
    let detail = embedded.first().map_or_else(
      || String::from("no embedded_worker rows"),
      |r| {
        format!(
          "status={} connect={:?} loopback_send={:?}",
          r.trace.trace_status,
          r.trace.internal_tcp_connect_cnt,
          r.trace.internal_loopback_send_cnt
        )
      },
    );
    (all_collected, detail)
  };
  EvalMeta {
    mismatch_cnt,
    zero_tcp_verified: zero_tcp_ok,
    checks: vec![
      (
        "worker_cross_matrix_complete",
        rows.len() == expected && !rows.is_empty(),
        format!("{} of {expected} groups", rows.len()),
      ),
      ("exclusive_serial_window", serial_clean, serial_msg),
      ("result_consistency_ok", cons_ok, cons_detail),
      ("zero_internal_tcp", zero_tcp_ok, zero_tcp_detail),
    ],
  }
}

fn render_json(
  cfg: &CliCfg,
  git_sha: &str,
  rows: &[GroupRow],
  decomps: &[DecompRow],
  meta: &EvalMeta,
) -> Result<String, String> {
  let mut root = Object::new();
  let ts = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map(|d| d.as_secs())
    .unwrap_or_default();
  root.insert("benchmark", "worker_cross");
  root.insert("title", "anydb worker cross-protocol benchmark");
  root.insert("git_sha", git_sha);
  root.insert("generated_unix_s", ts);
  root.insert("topology_tier", cfg.topology_tier);
  root.insert("persistence_tier", cfg.persistence_tier);
  root.insert("persistence_params", cfg.persistence_params);
  root.insert("mismatch_cnt", meta.mismatch_cnt);
  root.insert("zero_tcp_verified", meta.zero_tcp_verified);

  let mut params = Object::new();
  params.insert("requests", cfg.requests as u64);
  params.insert("warmup", cfg.warmup as u64);
  let mut conc_arr = Array::new();
  for &c in &cfg.concurrency_li {
    conc_arr.push(c as u64);
  }
  params.insert("concurrency", conc_arr);
  params.insert("topology_tier", cfg.topology_tier);
  params.insert("persistence_tier", cfg.persistence_tier);
  params.insert("workload_mix", cfg.workload_mix.as_str());
  params.insert("trace_syscall", cfg.trace_syscall);
  params.insert("tenant_id", cfg.tenant_id);
  params.insert("module", cfg.module_name.as_str());
  params.insert("payload_bytes", cfg.payload_bytes as u64);
  if cfg.s3_size_li.len() > 1 {
    let mut s3_arr = Array::new();
    for &sz in &cfg.s3_size_li {
      s3_arr.push(sz as u64);
    }
    params.insert("s3_payload_bytes", s3_arr);
  }
  root.insert("params", params);

  let mut chk_arr = Array::new();
  for (name, passed, detail) in &meta.checks {
    let mut c = Object::new();
    c.insert("name", *name);
    c.insert("passed", *passed);
    c.insert("detail", detail.as_str());
    chk_arr.push(c.into_value());
  }
  root.insert("checks", chk_arr);

  let mut grp_arr = Array::new();
  for r in rows {
    let mut o = Object::new();
    o.insert("group", r.group.name());
    o.insert("competitor_name", r.competitor_name.as_str());
    o.insert("topology_tier", cfg.topology_tier);
    o.insert("persistence_tier", r.persistence_tier);
    o.insert("persistence_params", r.persistence_params);
    o.insert("tracked_pid", opt_u64(r.tracked_pid.map(u64::from)));
    o.insert("workload", r.workload.name());
    if r.workload == WorkloadKind::S3SmallMidRw {
      o.insert("payload_bytes", r.payload_bytes as u64);
    }
    o.insert("concurrency", r.concurrency as u64);
    o.insert("req_cnt", r.out.req_cnt as u64);
    o.insert("elapsed_s", float_value(r.out.elapsed_s));
    o.insert("qps", float_value(r.out.qps));
    o.insert("p50_us", float_value(r.out.p50_us));
    o.insert("p95_us", float_value(r.out.p95_us));
    o.insert("p99_us", float_value(r.out.p99_us));
    o.insert("p999_us", float_value(r.out.p999_us));
    o.insert("cpu_pct", opt_f64(r.cpu_pct));
    o.insert("peak_rss_byte", opt_u64(r.peak_rss_byte));
    o.insert("trace_status", r.trace.trace_status.as_str());
    o.insert("syscall_per_req", opt_f64(r.trace.syscall_per_req));
    o.insert("ctx_switch_per_req", opt_f64(r.trace.ctx_switch_per_req));
    o.insert(
      "internal_tcp_connect_cnt",
      opt_u64(r.trace.internal_tcp_connect_cnt),
    );
    o.insert(
      "internal_loopback_send_cnt",
      opt_u64(r.trace.internal_loopback_send_cnt),
    );
    o.insert("err_cnt", r.out.err_cnt);
    grp_arr.push(o.into_value());
  }
  root.insert("group_li", grp_arr);

  let mut dec_arr = Array::new();
  for d in decomps {
    let mut o = Object::new();
    o.insert("kind", d.kind);
    o.insert("workload", d.workload.name());
    if d.workload == WorkloadKind::S3SmallMidRw {
      o.insert("payload_bytes", d.payload_bytes as u64);
    }
    o.insert("concurrency", d.concurrency as u64);
    o.insert("topology_tier", cfg.topology_tier);
    o.insert("persistence_tier", cfg.persistence_tier);
    o.insert("lhs_group", d.lhs_group);
    o.insert("rhs_group", d.rhs_group);
    o.insert("lhs_persistence_tier", d.lhs_persistence_tier);
    o.insert("rhs_persistence_tier", d.rhs_persistence_tier);
    o.insert("competitor_name", d.competitor_name.as_str());
    o.insert("qps_ratio", float_value(d.qps_ratio));
    o.insert("p50_diff_us", float_value(d.p50_diff_us));
    o.insert("p99_diff_us", float_value(d.p99_diff_us));
    o.insert("p50_ratio", float_value(d.p50_ratio));
    o.insert("p99_ratio", float_value(d.p99_ratio));
    o.insert("syscall_saved_per_req", opt_f64(d.syscall_saved_per_req));
    o.insert(
      "ctx_switch_saved_per_req",
      opt_f64(d.ctx_switch_saved_per_req),
    );
    o.insert("cpu_saved_pct", opt_f64(d.cpu_saved_pct));
    dec_arr.push(o.into_value());
  }
  root.insert("decomposition_li", dec_arr);
  to_string_pretty(&root.into_value()).map_err(|e| format!("json: {e}"))
}

fn render_markdown(
  cfg: &CliCfg,
  git_sha: &str,
  rows: &[GroupRow],
  decomps: &[DecompRow],
  checks: &[(&str, bool, String)],
) -> String {
  let mut out = String::new();
  let _ = writeln!(
    out,
    "# anydb worker cross-protocol benchmark\n\n- git_sha: `{git_sha}`\n- topology_tier: `{}`\n- persistence_tier: `{}`\n- trace_syscall: `{}`\n- requests: `{}` warmup: `{}`\n",
    cfg.topology_tier, cfg.persistence_tier, cfg.trace_syscall, cfg.requests, cfg.warmup
  );
  let _ = writeln!(
    out,
    "| group | competitor | workload | conc | qps | p50 us | p95 us | p99 us | p999 us | syscall/req | int_tcp |\n|---|---|---|---:|---:|---:|---:|---:|---:|---:|---:|"
  );
  for r in rows {
    let sys = r
      .trace
      .syscall_per_req
      .map_or_else(|| String::from("n/a"), |v| format!("{v:.2}"));
    let tcp = r
      .trace
      .internal_tcp_connect_cnt
      .map_or_else(|| String::from("n/a"), |v| v.to_string());
    let wl = if cfg.s3_size_li.len() > 1 && r.workload == WorkloadKind::S3SmallMidRw {
      format!("{}({}B)", r.workload.name(), r.payload_bytes)
    } else {
      r.workload.name().to_owned()
    };
    let _ = writeln!(
      out,
      "| {} | {} | {} | {} | {:.1} | {:.1} | {:.1} | {:.1} | {:.1} | {} | {} |",
      r.group.name(),
      r.competitor_name,
      wl,
      r.concurrency,
      r.out.qps,
      r.out.p50_us,
      r.out.p95_us,
      r.out.p99_us,
      r.out.p999_us,
      sys,
      tcp
    );
  }
  if !decomps.is_empty() {
    let _ = writeln!(
      out,
      "\n## Three-way decomposition\n\n| kind | competitor | workload | conc | qps_ratio | p50_ratio | p99_ratio |\n|---|---|---|---:|---:|---:|---:|"
    );
    for d in decomps {
      let wl = if cfg.s3_size_li.len() > 1 && d.workload == WorkloadKind::S3SmallMidRw {
        format!("{}({}B)", d.workload.name(), d.payload_bytes)
      } else {
        d.workload.name().to_owned()
      };
      let _ = writeln!(
        out,
        "| {} | {} | {} | {} | {:.3}x | {:.3}x | {:.3}x |",
        d.kind, d.competitor_name, wl, d.concurrency, d.qps_ratio, d.p50_ratio, d.p99_ratio
      );
    }
  }
  let _ = writeln!(out, "\n## Assertions\n");
  for (name, passed, detail) in checks {
    let _ = writeln!(
      out,
      "- {} `{name}`: {detail}",
      if *passed { "PASS" } else { "FAIL" }
    );
  }
  out
}

fn real_main() -> Result<(), String> {
  let Some(cfg) = parse_cli()? else {
    let mut out = BufWriter::new(io::stdout().lock());
    out.write_all(USAGE.as_bytes()).map_err(err_s)?;
    return out.flush().map_err(err_s);
  };
  let mut work_dir = WorkDir::create(&env::temp_dir(), "anydb-worker-cross").map_err(err_s)?;
  let rt = RuntimeBuilder::new().build().map_err(err_s)?;
  let env_info = rt.block_on(Box::pin(EnvInfo::run_preflight(
    &rt,
    cfg.build_profile.as_deref(),
    None,
  )));
  let git_args = [
    String::from("rev-parse"),
    String::from("--short"),
    String::from("HEAD"),
  ];
  let git_sha = match rt.block_on(Box::pin(proc_util::run_capture(
    &rt,
    Path::new("git"),
    &git_args,
    &work_dir.file("git_sha.txt"),
    &[],
    false,
  ))) {
    Ok(o) if o.clean() && !o.text.trim().is_empty() => o.text.trim().to_owned(),
    _ => String::from("unknown"),
  };
  let (serial_ok, serial_detail) = rt.block_on(Box::pin(check_exclusive_window(&rt, &work_dir)));
  proc_util::progress(Some("worker_cross"), &env_info.summary_line());
  for warn in &env_info.warning_li {
    proc_util::progress(Some("worker_cross"), &format!("WARN {warn}"));
  }
  env_info.ensure_ready().map_err(err_s)?;

  if let Some(url) = cfg.deploy_url.as_deref() {
    let ep = parse_http_url(url)?;
    let (bundle, label) = match cfg.bundle_json.as_deref() {
      Some(path) => (
        fs::read(path).map_err(|e| format!("read bundle {path}: {e}"))?,
        path.to_owned(),
      ),
      None => (
        build_default_deploy_json(cfg.tenant_id, &cfg.module_name),
        String::from("builtin:docker/worker_cross/worker.js"),
      ),
    };
    let status = rt.block_on(Box::pin(post_json(
      &ep,
      cfg.admin_token.as_deref(),
      &bundle,
    )))?;
    proc_util::progress(
      Some("worker_cross"),
      &format!("deployed bundle {label} status={status}"),
    );
  }

  let mut rows = Vec::new();
  for target in &cfg.target_li {
    rows.extend(run_one_target(&rt, &cfg, target, &work_dir)?);
  }
  let _ = work_dir.finish();
  let decomps = build_decomposition(&cfg, &rows);
  let meta = eval_checks(&cfg, &rows, serial_ok, &serial_detail, &env_info);
  let json = render_json(&cfg, &git_sha, &rows, &decomps, &meta)?;
  let mut md = render_markdown(&cfg, &git_sha, &rows, &decomps, &meta.checks);
  let _ = writeln!(md);
  env_info.write_markdown(&mut md);

  let stem = proc_util::report_base(&cfg.out);
  let (json_path, md_path) = (
    format!("{stem}-worker-cross.json"),
    format!("{stem}-worker-cross.md"),
  );
  proc_util::write_file(&json_path, json.as_bytes())?;
  proc_util::write_file(&md_path, md.as_bytes())?;
  proc_util::progress(
    Some("worker_cross"),
    &format!("wrote {json_path} and {md_path}"),
  );

  let mut stdout = BufWriter::new(io::stdout().lock());
  if cfg.json {
    writeln!(stdout, "{json}").map_err(err_s)?;
  } else {
    stdout.write_all(md.as_bytes()).map_err(err_s)?;
  }
  stdout.flush().map_err(err_s)?;
  if meta.checks.iter().any(|(_, passed, _)| !passed) {
    return Err(String::from("worker_cross benchmark assertions failed"));
  }
  Ok(())
}

fn main() -> ExitCode {
  match real_main() {
    Ok(()) => ExitCode::SUCCESS,
    Err(msg) => {
      let _ = writeln!(BufWriter::new(io::stderr().lock()), "worker_cross: {msg}");
      ExitCode::FAILURE
    }
  }
}
