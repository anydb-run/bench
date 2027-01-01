//! Live comparative `go-ycsb` runner for `anydbd` and `tidb-server`.
//!
//! ```text
//! cargo run -p anydb_bench --bin ycsb -- --smoke
//! cargo run -p anydb_bench --bin ycsb -- --out target/ycsb --keep
//! cargo run -p anydb_bench --bin ycsb -- \
//!   --anydbd-cmd '../anydb/target/release/anydbd --conf-dir ./docker/conf/pg' --flamegraph anydbd
//! cargo run -p anydb_bench --bin ycsb -- \
//!   --primary anydbd-mariadb \
//!   --anydb-mariadb-cmd '../anydb/target/release/anydbd --conf-dir ./docker/conf/mariadb'
//! ```
//!
//! Each test configuration directory must contain node.nt. The MariaDB
//! example requires a build with a MariaDB listener.
//!
//! Both servers must already listen on their configured ports, or be supplied
//! as `--anydbd-cmd` / `--anydb-mariadb-cmd` / `--tidb-cmd`. `--primary`
//! selects the AnyDB PostgreSQL or MariaDB listener, so the MariaDB run
//! compares both sides over the MySQL wire protocol. The runner owns the
//! children it starts, stops them before it exits, and removes its temporary
//! directory unless `--keep` is set. `--flamegraph` records the selected server with
//! `perf record -F 99 -e cpu-clock:u --call-graph dwarf` around every measured run
//! and writes the ranked top-20 CPU hotspots next to the report.

#[path = "ycsb/cli.rs"]
mod cli;
#[path = "ycsb/perf.rs"]
mod perf;

use std::{
  env, fs,
  io::{self, Write},
  path::{Path, PathBuf},
  process::ExitCode,
};

use anydb_bench::{
  clickbench::client::ClientCfg,
  env_check::EnvInfo,
  persistence::probe_pg_persistence,
  proc_util::{self, GO_YCSB_PKG},
  ycsb::{
    Invocation, Measurement, Phase, Plan, ProfileRow, RunParam, Sample, Target, WorkDir,
    YcsbReport, load_tidb_baseline,
  },
};
use cli::{Cli, CliAction, FlameMode, ServerCmd, ServerProc, parse_cli};
use hio::{
  Runtime, RuntimeBuilder,
  proc::StdioMode,
  watch::{ProcExitStatus, wait_proc_exit},
};
use perf::{perf_file_name, perf_start, perf_stop, profile_collect};

/// Execution context shared by every measured invocation.
struct RunCtx<'a> {
  /// Active runtime.
  rt: &'a Runtime,
  /// Validated plan.
  plan: &'a Plan,
  /// Temporary measurement directory.
  work_dir: &'a WorkDir,
  /// Profiling selection.
  flame: FlameMode,
  /// Directory that receives `perf.data` files.
  perf_dir: &'a Path,
  /// Server pid per target, whether spawned or external.
  server_pid_li: &'a [(Target, u32)],
}

impl RunCtx<'_> {
  /// Runs one schema load and verifies the row count.
  async fn run_load(&self, inv: &Invocation) -> Result<(), String> {
    progress(&format!(
      "load {} {}",
      inv.workload.name(),
      inv.target.name()
    ));
    run_go_ycsb(self.rt, &self.plan.config().go_ycsb, inv).await?;
    let path = self.work_dir.file(&inv.file_name());
    let text = fs::read_to_string(&path)
      .map_err(|err| format!("read load measurement {}: {err}", path.display()))?;
    let measurement = Measurement::parse(&text).map_err(|err| err.to_string())?;
    let total = measurement
      .required_total()
      .map_err(|err| err.to_string())?;
    let expected = self.plan.config().record_cnt;
    if total.count != expected {
      return Err(format!(
        "load {} {} inserted {} rows, expected {expected}",
        inv.workload.name(),
        inv.target.name(),
        total.count
      ));
    }
    let error_cnt = measurement.error_li().count();
    if error_cnt > 0 {
      return Err(format!(
        "load {} {} recorded {error_cnt} failed inserts",
        inv.workload.name(),
        inv.target.name()
      ));
    }
    Ok(())
  }

  /// Runs one measured invocation and parses its HDR percentiles.
  async fn run_measured(&self, inv: &Invocation) -> Result<(Sample, Option<ProfileRow>), String> {
    progress(&format!(
      "run {} {}T {}",
      inv.workload.name(),
      inv.thread_cnt,
      inv.target.name()
    ));
    let perf = if self.flame.covers(inv.target) {
      let server_pid = self.server_pid(inv.target).ok_or_else(|| {
        format!(
          "--flamegraph needs a running {} pid; pass --anydbd-pid/--anydb-mariadb-pid/--tidb-pid or the matching --anydbd-cmd/--anydb-mariadb-cmd/--tidb-cmd",
          inv.target.name()
        )
      })?;
      fs::create_dir_all(self.perf_dir)
        .map_err(|err| format!("perf dir {}: {err}", self.perf_dir.display()))?;
      let data_path = self.perf_dir.join(perf_file_name(inv));
      perf_start(self.rt, server_pid, &data_path)?.map(|pid| (pid, data_path))
    } else {
      None
    };
    let run_result = run_go_ycsb(self.rt, &self.plan.config().go_ycsb, inv).await;
    let stop_result = match perf {
      Some((pid, _)) => perf_stop(self.rt, pid).await,
      None => Ok(()),
    };
    run_result?;
    stop_result?;
    let profile = match perf {
      Some((_, data_path)) => Some(profile_collect(self.rt, inv, &data_path).await?),
      None => None,
    };
    let path = self.work_dir.file(&inv.file_name());
    let text = fs::read_to_string(&path)
      .map_err(|err| format!("read measurement {}: {err}", path.display()))?;
    let measurement = Measurement::parse(&text).map_err(|err| err.to_string())?;
    let config = self.plan.config();
    let sample = Sample::from_measurement(
      inv.target,
      inv.workload,
      inv.thread_cnt,
      path.display().to_string(),
      measurement,
    )
    .map(|sample| {
      sample.with_run_param(RunParam {
        record_cnt: config.record_cnt,
        op_cnt: config.op_cnt,
        warmup_s: config.warmup_s,
      })
    })
    .map_err(|err| err.to_string())?;
    Ok((sample, profile))
  }

  /// Pid of `target`, when the operator named or the runner started one.
  fn server_pid(&self, target: Target) -> Option<u32> {
    self
      .server_pid_li
      .iter()
      .find(|(named, _)| *named == target)
      .map(|(_, pid)| *pid)
  }
}

/// Confirms the binary and every workload file exist before any process starts.
fn validate_input(plan: &Plan) -> Result<(), String> {
  let config = plan.config();
  if !config.go_ycsb.is_file() {
    return Err(format!(
      "go-ycsb {} not found; build it with `./docker/build_go_ycsb.sh` or `cargo run -p anydb_bench --bin ycsb -- --build-go-ycsb`",
      config.go_ycsb.display()
    ));
  }
  for &workload in plan.workload_li() {
    let path = config.workload_path(workload);
    if !path.is_file() {
      return Err(format!("workload file {} not found", path.display()));
    }
  }
  Ok(())
}

/// Spawns one child through the shared `hio` process contract.
fn spawn(
  rt: &Runtime,
  program: &Path,
  arg_li: &[String],
  stdout: StdioMode,
  stderr: StdioMode,
) -> Result<u32, String> {
  proc_util::spawn(rt, program, arg_li, stdout, stderr, &[])
}

/// Starts every configured server and waits for its port.
async fn server_start(
  rt: &Runtime,
  cmd_li: &[ServerCmd],
  plan: &Plan,
  out_li: &mut Vec<ServerProc>,
) -> Result<(), String> {
  for cmd in cmd_li {
    let pid = proc_util::spawn_server(rt, &cmd.cmd)?;
    out_li.push(ServerProc {
      target: cmd.target,
      pid,
    });
    proc_util::wait_ready(&plan.config().host, plan.config().port(cmd.target), pid).await?;
  }
  Ok(())
}

/// Stops every server this run started.
async fn server_stop(rt: &Runtime, server_li: &[ServerProc]) {
  let pid_li: Vec<u32> = server_li.iter().map(|server| server.pid).collect();
  proc_util::stop_pid_li(rt, &pid_li, |_| {}).await;
}

/// Runs one `go-ycsb` invocation and requires a clean exit.
async fn run_go_ycsb(rt: &Runtime, program: &Path, inv: &Invocation) -> Result<(), String> {
  let pid = spawn(
    rt,
    program,
    &inv.arg_li,
    StdioMode::Null,
    StdioMode::Inherit,
  )?;
  match wait_proc_exit(pid).await {
    Ok(ProcExitStatus::Exited(0)) => Ok(()),
    Ok(ProcExitStatus::Exited(code)) => Err(format!(
      "go-ycsb {} {} {}T exited with {code}",
      inv.phase.name(),
      inv.workload.name(),
      inv.thread_cnt
    )),
    Ok(ProcExitStatus::Signaled(signal)) => Err(format!(
      "go-ycsb {} {} {}T was killed by signal {signal}",
      inv.phase.name(),
      inv.workload.name(),
      inv.thread_cnt
    )),
    Err(err) => Err(format!("go-ycsb wait: {err}")),
  }
}

/// Runs the whole plan and returns the paired report.
async fn run_all(
  rt: &Runtime,
  plan: &Plan,
  work_dir: &WorkDir,
  flame: FlameMode,
  perf_dir: &Path,
  server_pid_li: &[(Target, u32)],
) -> Result<YcsbReport, String> {
  let ctx = RunCtx {
    rt,
    plan,
    work_dir,
    flame,
    perf_dir,
    server_pid_li,
  };
  let config = plan.config();
  let mut baseline = match &config.tidb_baseline {
    Some(path) => {
      let loaded = load_tidb_baseline(path).map_err(|err| err.to_string())?;
      if loaded.record_cnt != config.record_cnt
        || loaded.op_cnt != config.op_cnt
        || loaded.warmup_s != config.warmup_s
      {
        return Err(format!(
          "ycsb baseline {} sizing ({}/{}/{}s) does not match run ({}/{}/{}s)",
          path.display(),
          loaded.record_cnt,
          loaded.op_cnt,
          loaded.warmup_s,
          config.record_cnt,
          config.op_cnt,
          config.warmup_s
        ));
      }
      Some(loaded)
    }
    None => None,
  };
  let mut report = YcsbReport::new(config.record_cnt, config.op_cnt, config.warmup_s);
  let parity_err = plan.verify_pair_parity(work_dir.path()).err();
  report.check(
    "plan_config_parity",
    parity_err.is_none(),
    parity_err.map_or_else(
      || {
        format!(
          "record_cnt={}, op_cnt={}, warmup_s={}, thread_li={:?}",
          config.record_cnt, config.op_cnt, config.warmup_s, config.thread_li
        )
      },
      |err| err.to_string(),
    ),
  );
  let mut pending = None;
  for inv in plan.invocation_li(work_dir.path()) {
    match inv.phase {
      Phase::Load => ctx.run_load(&inv).await?,
      Phase::Run => {
        let (sample, profile) = ctx.run_measured(&inv).await?;
        if let Some(profile) = profile {
          report.push_profile(profile);
        }
        if let Some(loaded) = baseline.as_mut() {
          let tidb = loaded
            .sample_map
            .remove(&(inv.workload, inv.thread_cnt))
            .ok_or_else(|| {
              format!(
                "ycsb baseline lacks TiDB sample for {} {}T",
                inv.workload.name(),
                inv.thread_cnt
              )
            })?;
          report
            .push_pair(sample, tidb)
            .map_err(|err| err.to_string())?;
        } else if inv.target.is_anydb() {
          pending = Some(sample);
        } else {
          let anydb = pending
            .take()
            .ok_or_else(|| String::from("tidb-server run arrived without an anydbd pair"))?;
          report
            .push_pair(anydb, sample)
            .map_err(|err| err.to_string())?;
        }
      }
    }
  }
  let expected = plan.workload_li().len() * config.thread_li.len();
  report.check(
    "pair_coverage",
    report.pair_cnt() == expected,
    format!("{} of {expected} pairs", report.pair_cnt()),
  );
  Ok(report)
}

/// Writes the JSON and Markdown projections next to `base`.
fn write_report(base: &str, report: &YcsbReport) -> Result<(), String> {
  let json = report.to_json().map_err(|err| err.to_string())?;
  let json_path = format!("{base}.json");
  let md_path = format!("{base}.md");
  proc_util::write_file(&json_path, json.as_bytes())?;
  proc_util::write_file(&md_path, report.to_markdown().as_bytes())?;
  progress(&format!("wrote {json_path} and {md_path}"));
  Ok(())
}

/// Writes one progress line to standard error.
fn progress(text: &str) {
  proc_util::progress(Some("ycsb"), text);
}

/// Runs the harness and returns a process-level error message on failure.
fn real_main() -> Result<(), String> {
  match parse_cli()? {
    CliAction::Help => {
      let mut out = io::stdout().lock();
      write!(out, "{}", cli::USAGE).map_err(|err| format!("stdout: {err}"))?;
      out.flush().map_err(|err| format!("stdout: {err}"))?;
      Ok(())
    }
    CliAction::BuildGoYcsb { src_dir, out_bin } => {
      let rt = RuntimeBuilder::new()
        .build()
        .map_err(|err| format!("runtime: {err}"))?;
      rt.block_on(Box::pin(proc_util::build_go_bin(
        &rt,
        &src_dir,
        &out_bin,
        GO_YCSB_PKG,
        Some("ycsb"),
      )))
    }
    CliAction::Run(cli) => {
      let rt = RuntimeBuilder::new()
        .build()
        .map_err(|err| format!("runtime: {err}"))?;
      rt.block_on(Box::pin(run_cli(&rt, *cli)))
    }
  }
}

/// Runs one comparison session on the supplied runtime.
async fn run_cli(rt: &Runtime, cli: Cli) -> Result<(), String> {
  let plan =
    Plan::new(cli.config.clone(), cli.workload_li.clone()).map_err(|err| err.to_string())?;
  if cli.config.tidb_baseline.is_some()
    && (cli
      .server_cmd_li
      .iter()
      .any(|cmd| cmd.target == Target::TiDb)
      || cli.flame.covers(Target::TiDb))
  {
    return Err(String::from(
      "--tidb-baseline cannot be combined with --tidb-cmd or --flamegraph tidb/both",
    ));
  }
  validate_input(&plan)?;
  let server_cmd_hint = cli
    .server_cmd_li
    .iter()
    .find(|cmd| cmd.target.is_anydb())
    .map(|cmd| cmd.cmd.as_str());
  let env_info = EnvInfo::run_preflight(rt, cli.build_profile.as_deref(), server_cmd_hint).await;
  progress(&env_info.summary_line());
  for warn in &env_info.warning_li {
    progress(&format!("WARN {warn}"));
  }
  env_info.ensure_ready().map_err(|err| err.to_string())?;
  let mut work_dir = match &cli.work_dir {
    Some(path) => WorkDir::at(path.clone()),
    None => WorkDir::create(&env::temp_dir(), "anydb-ycsb"),
  }
  .map_err(|err| err.to_string())?;
  if cli.keep {
    work_dir.keep();
  }

  let mut server_li = Vec::new();
  if let Err(err) = server_start(rt, &cli.server_cmd_li, &plan, &mut server_li).await {
    server_stop(rt, &server_li).await;
    return Err(err);
  }
  let mut server_pid_li = cli.server_pid_li.clone();
  for server in &server_li {
    server_pid_li.push((server.target, server.pid));
  }

  let base = proc_util::report_base(&cli.out);
  let perf_dir = PathBuf::from(format!("{base}.perf"));
  let pers = if plan.config().primary == Target::AnyDb {
    let cfg = plan.config();
    let pg_cfg = ClientCfg {
      target: Target::AnyDb,
      host: cfg.host.clone(),
      port: cfg.anydb_port,
      db: cfg.anydb_db.clone(),
      user: cfg.anydb_user.clone(),
      password: cfg.anydb_password.clone(),
      timeout_s: 30,
    };
    match probe_pg_persistence(&pg_cfg, cli.persistence_tier) {
      Ok(probe) => {
        progress(&probe.summary_line());
        Some(probe)
      }
      Err(err) => {
        server_stop(rt, &server_li).await;
        return Err(err);
      }
    }
  } else {
    None
  };
  let result = run_all(rt, &plan, &work_dir, cli.flame, &perf_dir, &server_pid_li).await;
  server_stop(rt, &server_li).await;
  let mut report = result?.with_env(env_info);
  if let Some(probe) = pers {
    report.check("pg_persistence_tier", probe.verified, probe.summary_line());
  }
  write_report(&base, &report)?;
  progress(&report.summary().one_line());

  let mut out = io::stdout().lock();
  write!(out, "{}", report.to_markdown()).map_err(|err| format!("stdout: {err}"))?;
  out.flush().map_err(|err| format!("stdout: {err}"))?;

  if cli.keep {
    progress(&format!("kept work dir {}", work_dir.path().display()));
  } else {
    work_dir.finish().map_err(|err| err.to_string())?;
  }
  if !report.passed() {
    for check in &report.check_li {
      if !check.passed {
        progress(&format!("FAIL {}: {}", check.name, check.detail));
      }
    }
    return Err(String::from("go-ycsb comparison assertions failed"));
  }
  Ok(())
}

fn main() -> ExitCode {
  match real_main() {
    Ok(()) => ExitCode::SUCCESS,
    Err(message) => {
      let mut out = io::stderr();
      let _ = writeln!(out, "ycsb: {message}");
      ExitCode::FAILURE
    }
  }
}
