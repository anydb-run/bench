//! Live comparative Valkey TCP (`:6379`) benchmark runner for `anydbd`,
//! `valkey-server 9.2.2`, and `redis-server`.
//!
//! Drives `memtier_benchmark` by default or `--native-resp` (`hio` async TCP
//! RESP2 pipelines) across `GET`, `SET`, `INCR`, `DEL`, `EXISTS`, `TTL`, `HSET`,
//! `HGET`, `LPUSH`, `ZADD`, and `EVALSHA`, writing `<out>-valkey-tcp.{json,md}`
//! for `docker/gate.py`.

#[path = "valkey_tcp/cli.rs"]
mod cli;
#[path = "valkey_tcp/probe.rs"]
mod probe;
#[path = "valkey_tcp/report.rs"]
mod report;
#[path = "valkey_tcp/resp.rs"]
mod resp;

use std::{
  env, fs,
  io::{self, BufWriter, Write},
  path::Path,
  process::ExitCode,
  thread::available_parallelism,
};

use anydb_bench::{env_check::EnvInfo, proc_util, work_dir::WorkDir};
use cli::{
  CliCfg, CmdKind, Endpoint, TargetKind, USAGE, err_s, parse_cli, parse_endpoint, resolve_memtier,
};
use hio::{Runtime, RuntimeBuilder};
use ihash::{HashMap, HashMapExt};
use probe::{
  ValkeyPersistenceProbe, prepare_endpoint, probe_valkey_persistence, query_server_rss,
  verify_cmd_roundtrip,
};
use report::{
  GroupRow, aggregate_repeats, eval_checks, load_meter_delta, render_json, render_markdown,
};
use resp::{GroupSpec, SampleRun, run_native_once};
use sonic_rs::{JsonValueTrait, Value, from_str};

type MatrixOut = (Vec<GroupRow>, Vec<u64>, ValkeyPersistenceProbe);

struct MemtierEnv<'a> {
  rt: &'a Runtime,
  bin: &'a Path,
  work_dir: &'a WorkDir,
}

fn push_memtier_cmd_args(arg_li: &mut Vec<String>, cmd: CmdKind, sha: &str) {
  match cmd {
    CmdKind::Set => arg_li.extend(["--ratio=1:0", "--data-size=64"].map(String::from)),
    CmdKind::Get => arg_li.extend(["--ratio=0:1", "--data-size=64"].map(String::from)),
    CmdKind::Incr => {
      arg_li.extend(["--command=INCR vk:cnt:__key__", "--command-key-pattern=R"].map(String::from));
    }
    CmdKind::Del => {
      arg_li.extend(["--command=DEL vk:del:__key__", "--command-key-pattern=R"].map(String::from));
    }
    CmdKind::Exists => {
      arg_li.extend(["--command=EXISTS vk:__key__", "--command-key-pattern=R"].map(String::from));
    }
    CmdKind::Ttl => {
      arg_li.extend(["--command=TTL vk:ttl:__key__", "--command-key-pattern=R"].map(String::from));
    }
    CmdKind::Hset => arg_li.extend(
      [
        "--command=HSET vk:h:__key__ f0 __data__",
        "--data-size=64",
        "--command-key-pattern=R",
      ]
      .map(String::from),
    ),
    CmdKind::Hget => {
      arg_li
        .extend(["--command=HGET vk:h:__key__ f0", "--command-key-pattern=R"].map(String::from));
    }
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
}

async fn run_memtier_once(
  env: &MemtierEnv<'_>,
  ep: &Endpoint,
  cfg: &CliCfg,
  spec: GroupSpec,
  sha: &str,
) -> Result<SampleRun, String> {
  let avail = available_parallelism().map_or(1, usize::from);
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
  if let Some(cred) = cfg.auth_for(spec.target) {
    arg_li.push(String::from("-a"));
    arg_li.push(cred.to_memtier_arg());
  }
  push_memtier_cmd_args(&mut arg_li, spec.cmd, sha);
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
  let mut err_cnt = 0;
  if let Some(n) = stats.get("Errors").and_then(JsonValueTrait::as_u64) {
    err_cnt = n;
  }
  Ok(SampleRun(
    [qps, p50_us, p95_us, p99_us, p999_us],
    None,
    err_cnt,
    0,
    0,
  ))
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
  let durability = cfg.group_durability_tier(target, &pers.appendfsync);
  proc_util::progress(
    Some("valkey_tcp"),
    &format!(
      "{} durability={} appendonly={} appendfsync={}",
      target.name(),
      durability,
      pers.appendonly,
      pers.appendfsync
    ),
  );
  let (mut rows, mut rss_trace) = (Vec::new(), Vec::new());
  let auth = cfg.auth_for(target);
  let sha = rt.block_on(Box::pin(prepare_endpoint(ep, auth, cfg.keys, &cfg.cmd_li)))?;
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
          sample.1 = rt.block_on(Box::pin(query_server_rss(ep, auth)));
          if let Err(msg) = rt.block_on(Box::pin(verify_cmd_roundtrip(ep, auth, cmd, &sha))) {
            proc_util::progress(Some("valkey_tcp"), &format!("WARN {msg}"));
            sample.2 = sample.2.saturating_add(1);
            sample.4 = sample.4.saturating_add(1);
          }
          if let Some(rss) = sample.1 {
            rss_trace.push(rss);
          }
          runs.push(sample);
        }
        rows.push(aggregate_repeats(cfg, spec, &runs, &pers));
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
  let anydb_ep = cfg.anydb_addr.as_deref().map(parse_endpoint).transpose()?;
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

  let per_target = cfg.cmd_li.len() * cfg.pipeline_li.len() * cfg.sessions_li.len();
  let (mut group_li, mut rss_trace, mut pers_probes, mut expected_cnt) =
    if let Some(ep) = anydb_ep.as_ref() {
      let (rows, rss, pers) =
        run_target_matrix(&cfg, TargetKind::AnyDb, ep, memtier.as_deref(), &work_dir)?;
      (
        rows,
        rss,
        vec![(TargetKind::AnyDb.name(), pers)],
        per_target,
      )
    } else {
      (Vec::new(), Vec::new(), Vec::new(), 0)
    };
  for (target, maybe_ep) in [
    (TargetKind::Valkey, valkey_ep.as_ref()),
    (TargetKind::Redis, redis_ep.as_ref()),
  ] {
    let Some(ep) = maybe_ep else { continue };
    expected_cnt += per_target;
    let (rows, comp_rss, pers) =
      run_target_matrix(&cfg, target, ep, memtier.as_deref(), &work_dir)?;
    if anydb_ep.is_none() {
      rss_trace.extend(comp_rss);
    }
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
          TargetKind::Redis => r.redis_qps_ratio = Some(r.metrics[0] / cqps),
          TargetKind::AnyDb => {}
        }
      }
    }
    group_li.extend(rows);
  }
  let _ = work_dir.finish();
  let checks = eval_checks(&group_li, expected_cnt, &rss_trace, &pers_probes);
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
