//! Live comparative Valkey TCP (`:6379`) benchmark runner for `anydbd`,
//! `valkey-server 9.2.2`, and `redis-server`.
//!
//! Drives `memtier_benchmark` by default or `--native-resp` (`hio` async TCP
//! RESP2 pipelines) across `GET`, `SET`, `INCR`, `HSET`, `LPUSH`, `ZADD`, and
//! `EVALSHA`, writing `<out>-valkey-tcp.{json,md}` for `docker/gate.py`.

#[path = "valkey_tcp/cli.rs"]
mod cli;
#[path = "valkey_tcp/resp.rs"]
mod resp;

use core::fmt::Write as FmtWrite;
use std::{
  env, fs,
  io::{self, BufWriter, Write},
  path::Path,
  process::ExitCode,
  thread::available_parallelism,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_bench::{env_check::EnvInfo, proc_util, report::float_value, work_dir::WorkDir};
use cli::{
  CliCfg, CmdKind, Endpoint, TargetKind, USAGE, err_s, parse_cli, parse_endpoint, resolve_memtier,
};
use hio::{Runtime, RuntimeBuilder};
use ihash::{HashMap, HashMapExt};
use resp::{
  GroupSpec, SampleRun, ValkeyPersistenceProbe, div_f, median_f64, prepare_endpoint,
  probe_valkey_persistence, query_server_rss, run_native_once, verify_cmd_roundtrip,
};
use sonic_rs::{
  Array, JsonContainerTrait, JsonValueTrait, Object, Value, from_str, to_string_pretty,
};

type MatrixOut = (Vec<GroupRow>, Vec<u64>, ValkeyPersistenceProbe);
type MeterCfgKey = (Option<usize>, Option<usize>);

struct GroupRow {
  spec: GroupSpec,
  metrics: [f64; 5],
  peak_rss_byte: Option<u64>,
  competitor_qps_ratio: Option<f64>,
  redis_qps_ratio: Option<f64>,
  err_cnt: u64,
  conn_reset_cnt: u64,
  mismatch_cnt: u64,
  appendonly: String,
  appendfsync: String,
}

struct MemtierEnv<'a> {
  rt: &'a Runtime,
  bin: &'a Path,
  work_dir: &'a WorkDir,
}

async fn run_memtier_once(
  env: &MemtierEnv<'_>,
  ep: &Endpoint,
  cfg: &CliCfg,
  spec: GroupSpec,
  sha: &str,
) -> Result<SampleRun, String> {
  let avail = available_parallelism().map(usize::from).unwrap_or(1);
  let threads = spec.sessions.min(avail).max(1);
  let clients = (spec.sessions / threads).max(1);
  let reqs = (cfg.ops / (threads * clients)).max(1);
  let (json_path, log_path) = (
    env.work_dir.file("memtier.json"),
    env.work_dir.file("memtier.log"),
  );
  let key_prefix = match spec.cmd {
    CmdKind::Set | CmdKind::Get => "--key-prefix=vk:",
    _ => "--key-prefix=",
  };
  let mut arg_li = vec![
    String::from("-s"),
    ep.host.clone(),
    String::from("-p"),
    ep.port.to_string(),
    String::from("-P"),
    String::from("redis"),
    String::from("-t"),
    threads.to_string(),
    String::from("-c"),
    clients.to_string(),
    format!("--pipeline={}", spec.pipeline),
    String::from("-n"),
    reqs.to_string(),
    String::from("--key-minimum=0"),
    format!("--key-maximum={}", cfg.keys.saturating_sub(1)),
    String::from(key_prefix),
    String::from("--key-pattern=R:R"),
    String::from("--print-percentiles=50,95,99,99.9"),
    String::from("--hide-histogram"),
    format!("--json-out-file={}", json_path.display()),
  ];
  let auth = cfg.auth_for(spec.target);
  if let Some(cred) = auth {
    arg_li.push(String::from("-a"));
    arg_li.push(cred.to_memtier_arg());
  }
  match spec.cmd {
    CmdKind::Set => arg_li.extend(["--ratio=1:0", "--data-size=64"].map(String::from)),
    CmdKind::Get => arg_li.extend(["--ratio=0:1", "--data-size=64"].map(String::from)),
    CmdKind::Incr => {
      arg_li.extend(["--command=INCR vk:cnt:__key__", "--command-key-pattern=R"].map(String::from));
    }
    CmdKind::Hset => arg_li.extend(
      [
        "--command=HSET vk:h:__key__ f0 __data__",
        "--data-size=64",
        "--command-key-pattern=R",
      ]
      .map(String::from),
    ),
    CmdKind::Lpush => arg_li.extend(
      [
        "--command=LPUSH vk:l:__key__ __data__",
        "--data-size=64",
        "--command-key-pattern=R",
      ]
      .map(String::from),
    ),
    CmdKind::Zadd => arg_li.extend(
      [
        "--command=ZADD vk:z:__key__ 1 m:__key__",
        "--command-key-pattern=R",
      ]
      .map(String::from),
    ),
    CmdKind::Evalsha => {
      arg_li.push(format!("--command=EVALSHA {sha} 1 vk:lua:__key__"));
      arg_li.push(String::from("--command-key-pattern=R"));
    }
  }
  let outcome = proc_util::run_capture(env.rt, env.bin, &arg_li, &log_path, &[], false).await?;
  if !outcome.clean() {
    return Err(format!(
      "memtier {} {}: {}",
      spec.target.name(),
      spec.cmd.name(),
      outcome.status_text()
    ));
  }
  let text = fs::read_to_string(&json_path).map_err(|e| format!("read memtier json: {e}"))?;
  let root: Value = from_str(&text).map_err(|e| format!("memtier json: {e}"))?;
  let stats = root
    .get("ALL STATS")
    .and_then(|all| all.get("Totals"))
    .ok_or("memtier json lacks ALL STATS.Totals")?;
  let qps = stats
    .get("Ops/sec")
    .and_then(JsonValueTrait::as_f64)
    .ok_or("memtier lacks Ops/sec")?;
  let pct = stats
    .get("Percentile Latencies")
    .ok_or("memtier lacks Percentile Latencies")?;
  let p = |k1: &str, k2: &str| -> Result<f64, String> {
    let val = pct
      .get(k1)
      .or_else(|| pct.get(k2))
      .and_then(JsonValueTrait::as_f64)
      .ok_or_else(|| format!("memtier json lacks percentile {k1}/{k2}"))?;
    if !val.is_finite() {
      return Err(format!("memtier json non-finite percentile {k1}/{k2}"));
    }
    Ok(val * 1000.0)
  };
  let (p50_us, p95_us, p99_us, p999_us) = (
    p("p50.00", "p50")?,
    p("p95.00", "p95")?,
    p("p99.00", "p99")?,
    p("p99.90", "p99.9")?,
  );
  let rss = query_server_rss(ep, auth).await;
  let mismatch = match verify_cmd_roundtrip(ep, auth, spec.cmd, sha).await {
    Ok(()) => 0,
    Err(msg) => {
      proc_util::progress(Some("valkey_tcp"), &format!("WARN {msg}"));
      1
    }
  };
  let err_cnt = stats
    .get("Errors")
    .and_then(JsonValueTrait::as_u64)
    .unwrap_or(0)
    .saturating_add(mismatch);
  Ok(SampleRun(
    [qps, p50_us, p95_us, p99_us, p999_us],
    rss,
    err_cnt,
    0,
    mismatch,
  ))
}

fn aggregate_repeats(
  spec: GroupSpec,
  runs: &[SampleRun],
  pers: &ValkeyPersistenceProbe,
) -> GroupRow {
  let mut metrics = [0.0_f64; 5];
  for (idx, slot) in metrics.iter_mut().enumerate() {
    let mut vals: Vec<f64> = runs.iter().map(|r| r.0[idx]).collect();
    *slot = median_f64(&mut vals);
  }
  GroupRow {
    spec,
    metrics,
    peak_rss_byte: runs.iter().filter_map(|r| r.1).max(),
    competitor_qps_ratio: None,
    redis_qps_ratio: None,
    err_cnt: runs.iter().map(|r| r.2).sum(),
    conn_reset_cnt: runs.iter().map(|r| r.3).sum(),
    mismatch_cnt: runs.iter().map(|r| r.4).sum(),
    appendonly: pers.appendonly.clone(),
    appendfsync: pers.appendfsync.clone(),
  }
}

struct MeterDelta {
  scenario: &'static str,
  pipeline: usize,
  sessions: usize,
  meter_qps: f64,
  tcp_qps: f64,
  qps_ratio: f64,
  meter_p99_us: f64,
  p99_ratio: f64,
}

fn opt_usize_field(obj: &Value, key: &str) -> Result<Option<usize>, String> {
  let Some(v) = obj.get(key) else {
    return Ok(None);
  };
  let n = v
    .as_u64()
    .ok_or_else(|| format!("valkey-meter field '{key}' must be an unsigned integer"))?;
  usize::try_from(n)
    .map(Some)
    .map_err(|_| format!("valkey-meter field '{key}' overflows usize"))
}

fn load_meter_delta(path: &str, group_li: &[GroupRow]) -> Result<Vec<MeterDelta>, String> {
  let text = fs::read_to_string(path).map_err(|e| format!("read {path}: {e}"))?;
  let root: Value = from_str(&text).map_err(|e| format!("valkey-meter json: {e}"))?;
  let raw_li = root
    .get("raw_rep_li")
    .and_then(JsonContainerTrait::as_array)
    .ok_or("valkey-meter lacks raw_rep_li")?;
  let (def_pipe, def_sess) = match root.get("params") {
    Some(params) => (
      opt_usize_field(params, "pipeline")?,
      opt_usize_field(params, "sessions")?,
    ),
    None => (None, None),
  };

  let mut out = Vec::new();
  for (sc, cmd) in [
    ("point_read", CmdKind::Get),
    ("overwrite_write", CmdKind::Set),
    ("script", CmdKind::Evalsha),
  ] {
    let mut cfg_li: Vec<MeterCfgKey> = Vec::new();
    for item in raw_li {
      if item.get("scenario").and_then(JsonValueTrait::as_str) != Some(sc) {
        continue;
      }
      let pipe = opt_usize_field(item, "pipeline")?.or(def_pipe);
      let sess = opt_usize_field(item, "sessions")?.or(def_sess);
      if !cfg_li.contains(&(pipe, sess)) {
        cfg_li.push((pipe, sess));
      }
    }
    for (pipe_opt, sess_opt) in cfg_li {
      let (mut mq, mut mp) = (Vec::new(), Vec::new());
      for item in raw_li {
        if item.get("scenario").and_then(JsonValueTrait::as_str) != Some(sc) {
          continue;
        }
        let pipe = opt_usize_field(item, "pipeline")?.or(def_pipe);
        let sess = opt_usize_field(item, "sessions")?.or(def_sess);
        if pipe != pipe_opt || sess != sess_opt {
          continue;
        }
        if let Some(q) = item.get("requests_per_s").and_then(JsonValueTrait::as_f64) {
          mq.push(q);
        }
        if let Some(p) = item.get("p99_us").and_then(JsonValueTrait::as_f64) {
          mp.push(p);
        }
      }
      if mq.is_empty() || mp.is_empty() {
        continue;
      }
      let matches: Vec<&GroupRow> = group_li
        .iter()
        .filter(|r| {
          r.spec.target == TargetKind::AnyDb
            && r.spec.cmd == cmd
            && pipe_opt.is_none_or(|p| r.spec.pipeline == p)
            && sess_opt.is_none_or(|s| r.spec.sessions == s)
        })
        .collect();
      if matches.len() > 1 {
        return Err(format!(
          "valkey-meter lacks pipeline/sessions to disambiguate {} AnyDb {} configs",
          matches.len(),
          cmd.name()
        ));
      }
      let Some(tcp) = matches.first().copied() else {
        continue;
      };
      let (m_qps, m_p99) = (median_f64(&mut mq), median_f64(&mut mp));
      out.push(MeterDelta {
        scenario: sc,
        pipeline: tcp.spec.pipeline,
        sessions: tcp.spec.sessions,
        meter_qps: m_qps,
        tcp_qps: tcp.metrics[0],
        qps_ratio: div_f(tcp.metrics[0], m_qps),
        meter_p99_us: m_p99,
        p99_ratio: div_f(tcp.metrics[3], m_p99),
      });
    }
  }
  Ok(out)
}

fn eval_checks(
  group_li: &[GroupRow],
  expected_cnt: usize,
  rss_trace: &[u64],
  pers_probes: &[(&'static str, ValkeyPersistenceProbe)],
) -> Vec<(&'static str, bool, String)> {
  let err_tot: u64 = group_li.iter().map(|g| g.err_cnt).sum();
  let reset_tot: u64 = group_li.iter().map(|g| g.conn_reset_cnt).sum();
  let mismatch_tot: u64 = group_li.iter().map(|g| g.mismatch_cnt).sum();
  let pers_ok = !pers_probes.is_empty() && pers_probes.iter().all(|(_, p)| p.verified);
  let pers_detail = pers_probes
    .iter()
    .map(|(t, p)| format!("{t}:aof={},fsync={}", p.appendonly, p.appendfsync))
    .collect::<Vec<_>>()
    .join("; ");
  let leak = rss_trace.len() >= 3
    && rss_trace.windows(2).all(|w| w[1] > w[0])
    && rss_trace.last().copied().unwrap_or(0) > rss_trace[0].saturating_mul(2);
  vec![
    (
      "valkey_tcp_matrix_complete",
      group_li.len() == expected_cnt && !group_li.is_empty(),
      format!("{} of {expected_cnt} groups", group_li.len()),
    ),
    ("zero_errors", err_tot == 0, format!("err_cnt={err_tot}")),
    (
      "zero_payload_mismatches",
      mismatch_tot == 0,
      format!("mismatch_cnt={mismatch_tot}"),
    ),
    (
      "zero_connection_resets",
      reset_tot == 0,
      format!("conn_reset_cnt={reset_tot}"),
    ),
    ("valkey_persistence_verified", pers_ok, pers_detail),
    (
      "rss_no_monotonic_leak",
      !leak,
      format!("samples={} monotonic_2x_leak={leak}", rss_trace.len()),
    ),
  ]
}

fn render_json(
  cfg: &CliCfg,
  git_sha: &str,
  group_li: &[GroupRow],
  checks: &[(&str, bool, String)],
  delta_li: &[MeterDelta],
) -> Result<String, String> {
  let mut root = Object::new();
  let ts = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map(|d| d.as_secs())
    .unwrap_or_default();
  root.insert("benchmark", "valkey_tcp");
  root.insert("title", "anydb valkey tcp benchmark");
  root.insert("git_sha", git_sha);
  root.insert("generated_unix_s", ts);
  let mismatch_tot: u64 = group_li.iter().map(|g| g.mismatch_cnt).sum();
  root.insert("mismatch_cnt", mismatch_tot);
  root.insert(
    "driver",
    if cfg.native_resp {
      "native_resp"
    } else {
      "memtier_benchmark"
    },
  );

  let mut params = Object::new();
  for (k, v) in [
    ("ops", cfg.ops as u64),
    ("warmup", cfg.warmup as u64),
    ("keys", cfg.keys as u64),
    ("repeats", cfg.repeats as u64),
  ] {
    params.insert(k, v);
  }
  for (k, li) in [
    ("sessions", &cfg.sessions_li),
    ("pipeline", &cfg.pipeline_li),
  ] {
    let mut arr = Array::new();
    for &n in li {
      arr.push(n as u64);
    }
    params.insert(k, arr);
  }
  params.insert("persistence_tier", cfg.persistence_tier);
  params.insert("topology_tier", cfg.topology_tier);
  params.insert("metering_enabled", cfg.metering);
  root.insert("params", params);

  let mut chk_arr = Array::new();
  for (name, passed, detail) in checks {
    let mut c = Object::new();
    c.insert("name", *name);
    c.insert("passed", *passed);
    c.insert("detail", detail.as_str());
    chk_arr.push(c.into_value());
  }
  root.insert("checks", chk_arr);

  let mut grp_arr = Array::new();
  for g in group_li {
    let mut o = Object::new();
    o.insert("target", g.spec.target.name());
    o.insert("persistence_tier", cfg.persistence_tier);
    o.insert("topology_tier", cfg.topology_tier);
    o.insert("command", g.spec.cmd.name());
    o.insert("pipeline", g.spec.pipeline as u64);
    o.insert("sessions", g.spec.sessions as u64);
    for (idx, k) in ["qps", "p50_us", "p95_us", "p99_us", "p999_us"]
      .iter()
      .enumerate()
    {
      o.insert(*k, float_value(g.metrics[idx]));
    }
    o.insert(
      "peak_rss_byte",
      g.peak_rss_byte.map_or_else(Value::new_null, Value::new_u64),
    );
    o.insert(
      "competitor_qps_ratio",
      g.competitor_qps_ratio
        .map_or_else(Value::new_null, float_value),
    );
    o.insert(
      "redis_qps_ratio",
      g.redis_qps_ratio.map_or_else(Value::new_null, float_value),
    );
    o.insert("err_cnt", g.err_cnt);
    o.insert("conn_reset_cnt", g.conn_reset_cnt);
    o.insert("mismatch_cnt", g.mismatch_cnt);
    o.insert("appendonly", g.appendonly.as_str());
    o.insert("appendfsync", g.appendfsync.as_str());
    grp_arr.push(o.into_value());
  }
  root.insert("group_li", grp_arr);

  if !delta_li.is_empty() {
    let mut d_arr = Array::new();
    for d in delta_li {
      let mut o = Object::new();
      o.insert("scenario", d.scenario);
      o.insert("pipeline", d.pipeline as u64);
      o.insert("sessions", d.sessions as u64);
      o.insert("meter_qps", float_value(d.meter_qps));
      o.insert("tcp_qps", float_value(d.tcp_qps));
      o.insert("qps_ratio", float_value(d.qps_ratio));
      o.insert("meter_p99_us", float_value(d.meter_p99_us));
      o.insert("p99_ratio", float_value(d.p99_ratio));
      d_arr.push(o.into_value());
    }
    root.insert("metering_delta", d_arr);
  }
  to_string_pretty(&root.into_value()).map_err(|e| format!("json: {e}"))
}

fn render_markdown(
  cfg: &CliCfg,
  git_sha: &str,
  group_li: &[GroupRow],
  checks: &[(&str, bool, String)],
  env_info: &EnvInfo,
) -> String {
  let mut out = String::new();
  let _ = writeln!(
    out,
    "# anydb valkey tcp benchmark\n\n- git_sha: `{git_sha}`\n- persistence_tier: `{}`\n- topology_tier: `{}`\n- metering_enabled: `{}`\n- ops: `{}` warmup: `{}` keys: `{}` repeats: `{}`\n",
    cfg.persistence_tier,
    cfg.topology_tier,
    cfg.metering,
    cfg.ops,
    cfg.warmup,
    cfg.keys,
    cfg.repeats
  );
  let _ = writeln!(
    out,
    "| target | cmd | pipe | sess | qps | p50 us | p95 us | p99 us | p999 us | rss byte | vs valkey | vs redis |\n|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|"
  );
  for g in group_li {
    let rss = g
      .peak_rss_byte
      .map_or_else(|| String::from("n/a"), |v| v.to_string());
    let vk = g
      .competitor_qps_ratio
      .map_or_else(|| String::from("n/a"), |v| format!("{v:.3}x"));
    let rd = g
      .redis_qps_ratio
      .map_or_else(|| String::from("n/a"), |v| format!("{v:.3}x"));
    let _ = writeln!(
      out,
      "| {} | {} | {} | {} | {:.1} | {:.1} | {:.1} | {:.1} | {:.1} | {} | {} | {} |",
      g.spec.target.name(),
      g.spec.cmd.name(),
      g.spec.pipeline,
      g.spec.sessions,
      g.metrics[0],
      g.metrics[1],
      g.metrics[2],
      g.metrics[3],
      g.metrics[4],
      rss,
      vk,
      rd
    );
  }
  let _ = writeln!(out, "\n## Assertions\n");
  for (name, passed, detail) in checks {
    let _ = writeln!(
      out,
      "- {} `{name}`: {detail}",
      if *passed { "PASS" } else { "FAIL" }
    );
  }
  let _ = writeln!(out);
  env_info.write_markdown(&mut out);
  out
}

fn run_target_matrix(
  cfg: &CliCfg,
  target: TargetKind,
  ep: &Endpoint,
  memtier: Option<&Path>,
  work_dir: &WorkDir,
) -> Result<MatrixOut, String> {
  let rt = RuntimeBuilder::new().build().map_err(err_s)?;
  let pers = rt.block_on(Box::pin(probe_valkey_persistence(ep, target, cfg)))?;
  proc_util::progress(
    Some("valkey_tcp"),
    &format!(
      "{} persistence verified: appendonly={} appendfsync={}",
      target.name(),
      pers.appendonly,
      pers.appendfsync
    ),
  );
  let (mut rows, mut rss_trace) = (Vec::new(), Vec::new());
  let auth = cfg.auth_for(target);
  let sha = rt.block_on(Box::pin(prepare_endpoint(ep, auth, cfg.keys)))?;
  for &cmd in &cfg.cmd_li {
    for &pipeline in &cfg.pipeline_li {
      for &sessions in &cfg.sessions_li {
        let spec = GroupSpec {
          target,
          cmd,
          pipeline,
          sessions,
        };
        let mut runs = Vec::with_capacity(cfg.repeats);
        for _ in 0..cfg.repeats {
          let mut sample = if cfg.native_resp {
            run_native_once(ep, cfg, spec, &sha)?
          } else {
            let bin = memtier.ok_or("missing memtier_benchmark")?;
            let mem_env = MemtierEnv {
              rt: &rt,
              bin,
              work_dir,
            };
            rt.block_on(Box::pin(run_memtier_once(&mem_env, ep, cfg, spec, &sha)))?
          };
          if cfg.native_resp
            && let Err(msg) = rt.block_on(Box::pin(verify_cmd_roundtrip(ep, auth, cmd, &sha)))
          {
            proc_util::progress(Some("valkey_tcp"), &format!("WARN {msg}"));
            sample.2 = sample.2.saturating_add(1);
            sample.4 = sample.4.saturating_add(1);
          }
          if let Some(rss) = sample.1 {
            rss_trace.push(rss);
          }
          runs.push(sample);
        }
        rows.push(aggregate_repeats(spec, &runs, &pers));
      }
    }
  }
  Ok((rows, rss_trace, pers))
}

fn real_main() -> Result<(), String> {
  let Some(cfg) = parse_cli()? else {
    let mut out = BufWriter::new(io::stdout().lock());
    out.write_all(USAGE.as_bytes()).map_err(err_s)?;
    return out.flush().map_err(err_s);
  };
  let memtier =
    if cfg.native_resp {
      None
    } else {
      Some(resolve_memtier(cfg.memtier_bin.clone()).ok_or(
        "memtier_benchmark not found; run ./docker/build_memtier.sh or pass --native-resp",
      )?)
    };
  let anydb_ep = parse_endpoint(&cfg.anydb_addr)?;
  let valkey_ep = cfg.valkey_addr.as_deref().map(parse_endpoint).transpose()?;
  let redis_ep = cfg.redis_addr.as_deref().map(parse_endpoint).transpose()?;
  let mut work_dir = WorkDir::create(&env::temp_dir(), "anydb-valkey-tcp").map_err(err_s)?;
  let (env_info, git_sha) = {
    let rt = RuntimeBuilder::new().build().map_err(err_s)?;
    let info = rt.block_on(Box::pin(EnvInfo::run_preflight(
      &rt,
      cfg.build_profile.as_deref(),
      None,
    )));
    let git_args = [
      String::from("rev-parse"),
      String::from("--short"),
      String::from("HEAD"),
    ];
    let sha = match rt.block_on(Box::pin(proc_util::run_capture(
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
    (info, sha)
  };
  proc_util::progress(Some("valkey_tcp"), &env_info.summary_line());
  for warn in &env_info.warning_li {
    proc_util::progress(Some("valkey_tcp"), &format!("WARN {warn}"));
  }
  env_info.ensure_ready().map_err(err_s)?;

  let (mut group_li, anydb_rss, anydb_pers) = run_target_matrix(
    &cfg,
    TargetKind::AnyDb,
    &anydb_ep,
    memtier.as_deref(),
    &work_dir,
  )?;
  let mut pers_probes = vec![(TargetKind::AnyDb.name(), anydb_pers)];
  let per_target = cfg.cmd_li.len() * cfg.pipeline_li.len() * cfg.sessions_li.len();
  let mut expected_cnt = per_target;
  for (target, maybe_ep) in [
    (TargetKind::Valkey, valkey_ep.as_ref()),
    (TargetKind::Redis, redis_ep.as_ref()),
  ] {
    let Some(ep) = maybe_ep else { continue };
    expected_cnt += per_target;
    let (rows, _, pers) = run_target_matrix(&cfg, target, ep, memtier.as_deref(), &work_dir)?;
    pers_probes.push((target.name(), pers));
    let mut qmap = HashMap::new();
    for r in &rows {
      qmap.insert(
        (r.spec.cmd as u8, r.spec.pipeline, r.spec.sessions),
        r.metrics[0],
      );
    }
    for r in &mut group_li {
      if r.spec.target == TargetKind::AnyDb
        && let Some(&cqps) = qmap.get(&(r.spec.cmd as u8, r.spec.pipeline, r.spec.sessions))
        && cqps > 0.0
      {
        match target {
          TargetKind::Valkey => r.competitor_qps_ratio = Some(r.metrics[0] / cqps),
          TargetKind::Redis => {
            r.redis_qps_ratio = Some(r.metrics[0] / cqps);
            if r.competitor_qps_ratio.is_none() {
              r.competitor_qps_ratio = Some(r.metrics[0] / cqps);
            }
          }
          TargetKind::AnyDb => {}
        }
      }
    }
    group_li.extend(rows);
  }
  let _ = work_dir.finish();
  let checks = eval_checks(&group_li, expected_cnt, &anydb_rss, &pers_probes);
  let delta_li = match cfg.meter_prev.as_deref() {
    Some(p) if cfg.metering => load_meter_delta(p, &group_li)?,
    _ => Vec::new(),
  };
  let json = render_json(&cfg, &git_sha, &group_li, &checks, &delta_li)?;
  let md = render_markdown(&cfg, &git_sha, &group_li, &checks, &env_info);
  let stem = proc_util::report_base(&cfg.out);
  let (json_path, md_path) = (
    format!("{stem}-valkey-tcp.json"),
    format!("{stem}-valkey-tcp.md"),
  );
  proc_util::write_file(&json_path, json.as_bytes())?;
  proc_util::write_file(&md_path, md.as_bytes())?;
  proc_util::progress(
    Some("valkey_tcp"),
    &format!("wrote {json_path} and {md_path}"),
  );

  let mut stdout = BufWriter::new(io::stdout().lock());
  if cfg.json {
    writeln!(stdout, "{json}").map_err(err_s)?;
  } else {
    stdout.write_all(md.as_bytes()).map_err(err_s)?;
  }
  stdout.flush().map_err(err_s)?;
  if checks.iter().any(|c| !c.1) {
    return Err(String::from("valkey_tcp benchmark assertions failed"));
  }
  Ok(())
}

fn main() -> ExitCode {
  match real_main() {
    Ok(()) => ExitCode::SUCCESS,
    Err(msg) => {
      let _ = writeln!(BufWriter::new(io::stderr().lock()), "valkey_tcp: {msg}");
      ExitCode::FAILURE
    }
  }
}
