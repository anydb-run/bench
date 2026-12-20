//! Live analytical comparator for `anydbd` and `tidb-server`.
//!
//! ```text
//! cargo run -p anydb_bench --bin analytic -- --smoke
//! cargo run -p anydb_bench --bin analytic -- --out target/analytic
//! cargo run -p anydb_bench --bin analytic -- --build-go-tpc
//! ```
//!
//! The runner drives `go-tpc tpch` for the TPC-H queries and its own
//! PostgreSQL/MySQL text-protocol clients for the `ClickBench` queries.
//! Either section may reuse an offline TiDB baseline JSON report so iterative
//! runs only hit `anydbd`. Files `<out>-tpch.{json,md}` and
//! `<out>-clickbench.{json,md}` are written next to the standard-output report.

#[path = "analytic/cli.rs"]
mod cli;

use std::{
  env, fs,
  io::{self, BufWriter, Write},
  net::{TcpStream, ToSocketAddrs},
  path::{Path, PathBuf},
  process::ExitCode,
  time::Duration,
};

use anydb_bench::{
  clickbench::{self, ClickBenchConfig, Client, ClientCfg},
  env_check::EnvInfo,
  report::geomean_positive,
  target::Target,
  tpcc::check::failure_line_li,
  tpch::{
    Phase as TpchPhase, TpchConfig, TpchInvocation, TpchMeasurement, TpchOp, TpchParam, TpchPlan,
    TpchReport, TpchRun, build_go_tpc_arg_li, load_tidb_baseline, measure_q1,
  },
  work_dir::WorkDir,
};
use cli::{CliAction, USAGE, parse_cli};
use hio::{
  Runtime, RuntimeBuilder,
  proc::{ProcSpawnDriver, SpawnOpt, StdioMode},
  watch::{ProcExitStatus, wait_proc_exit},
};
use hio_trait::PathView;

/// Shell wrapper that captures both standard streams of one child.
const CAPTURE_SCRIPT: &str = "out=$1; shift; exec \"$@\" >\"$out\" 2>&1";
/// Timeout of the TPC-H compatibility shim connection.
const SHIM_TIMEOUT_S: u64 = 600;
/// Upstream `go-tpc` builds `revenue0` with MySQL `date_add` even when the
/// driver is PostgreSQL, so the runner installs an equivalent function before
/// the measured runs.
const PG_DATE_ADD_SHIM: &str = "\
CREATE OR REPLACE FUNCTION date_add(timestamp, interval) RETURNS timestamp \
AS $$ SELECT $1 + $2 $$ LANGUAGE sql";
/// Statements that remove the shim and the view that depends on it.
const PG_SHIM_CLEANUP_LI: [&str; 2] = [
  "DROP VIEW IF EXISTS revenue0",
  "DROP FUNCTION IF EXISTS date_add(timestamp, interval)",
];

/// Result of one spawned process.
struct ProcOutcome {
  /// Termination reason.
  status: ProcExitStatus,
  /// Combined standard output and standard error.
  text: String,
}

impl ProcOutcome {
  #[inline]
  fn clean(&self) -> bool {
    matches!(self.status, ProcExitStatus::Exited(0))
  }

  fn status_text(&self) -> String {
    match self.status {
      ProcExitStatus::Exited(code) => format!("exited with {code}"),
      ProcExitStatus::Signaled(signal) => format!("killed by signal {signal}"),
    }
  }
}

/// One section report.
enum Report {
  /// TPC-H report.
  Tpch(TpchReport),
  /// ClickBench report.
  ClickBench(clickbench::ClickBenchReport),
}

fn progress(message: &str) {
  let mut out = BufWriter::new(io::stderr());
  let _ = writeln!(out, "{message}");
  let _ = out.flush();
}

fn absolute_path(path: &Path) -> Result<PathBuf, String> {
  if path.is_absolute() {
    return Ok(path.to_path_buf());
  }
  env::current_dir()
    .map(|cwd| cwd.join(path))
    .map_err(|err| format!("cwd: {err}"))
}

fn spawn(
  rt: &Runtime,
  program: &Path,
  arg_li: &[String],
  stdout: StdioMode,
  stderr: StdioMode,
) -> Result<u32, String> {
  let view_li: Vec<PathView<'_>> = arg_li
    .iter()
    .map(|arg| PathView::new(arg.as_bytes()))
    .collect();
  let opt = SpawnOpt::new()
    .with_arg_li(&view_li)
    .with_stdin(StdioMode::Null)
    .with_stdout(stdout)
    .with_stderr(stderr);
  rt.driver()
    .proc_spawn(PathView::from(program), &opt, &[])
    .map(|spawned| spawned.pid)
    .map_err(|err| format!("spawn {}: {err}", program.display()))
}

async fn run_capture(
  rt: &Runtime,
  program: &Path,
  arg_li: &[String],
  out_path: &Path,
) -> Result<ProcOutcome, String> {
  if let Some(parent) = out_path.parent()
    && !parent.as_os_str().is_empty()
  {
    fs::create_dir_all(parent).map_err(|err| format!("mkdir {}: {err}", parent.display()))?;
  }
  let mut shell_li = vec![
    String::from("-c"),
    String::from(CAPTURE_SCRIPT),
    String::from("sh"),
    out_path.to_string_lossy().into_owned(),
    program.to_string_lossy().into_owned(),
  ];
  shell_li.extend_from_slice(arg_li);
  let pid = spawn(
    rt,
    Path::new("sh"),
    &shell_li,
    StdioMode::Null,
    StdioMode::Inherit,
  )?;
  let status = wait_proc_exit(pid)
    .await
    .map_err(|err| format!("wait {}: {err}", program.display()))?;
  let text = fs::read_to_string(out_path).unwrap_or_default();
  Ok(ProcOutcome { status, text })
}

async fn build_go_tpc(rt: &Runtime, src_dir: &Path, out_bin: &Path) -> Result<(), String> {
  let abs_out = absolute_path(out_bin)?;
  if let Some(parent) = abs_out.parent()
    && !parent.as_os_str().is_empty()
  {
    fs::create_dir_all(parent).map_err(|err| format!("mkdir {}: {err}", parent.display()))?;
  }
  let arg_li = build_go_tpc_arg_li(src_dir, &abs_out);
  progress(&format!(
    "building {} -> {}",
    src_dir.display(),
    abs_out.display()
  ));
  let pid = spawn(
    rt,
    Path::new("go"),
    &arg_li,
    StdioMode::Inherit,
    StdioMode::Inherit,
  )?;
  match wait_proc_exit(pid)
    .await
    .map_err(|err| format!("go build: {err}"))?
  {
    ProcExitStatus::Exited(0) => {
      progress(&format!("built {}", abs_out.display()));
      Ok(())
    }
    ProcExitStatus::Exited(code) => Err(format!("go build exited with {code}")),
    ProcExitStatus::Signaled(signal) => Err(format!("go build killed by signal {signal}")),
  }
}

fn require_clean(outcome: &ProcOutcome, inv: &TpchInvocation) -> Result<(), String> {
  if outcome.clean() {
    Ok(())
  } else {
    Err(format!(
      "{} {} {}",
      inv.target.name(),
      inv.phase.name(),
      outcome.status_text()
    ))
  }
}

fn tpch_client_cfg(config: &TpchConfig, target: Target) -> ClientCfg {
  ClientCfg {
    target,
    host: config.host.clone(),
    port: config.port(target),
    db: config.db(target).to_owned(),
    user: config.user(target).to_owned(),
    password: config.password(target).to_owned(),
    timeout_s: SHIM_TIMEOUT_S,
  }
}

fn pg_client_cfg(config: &TpchConfig) -> ClientCfg {
  tpch_client_cfg(config, Target::AnyDb)
}

fn drop_tpch_view(config: &TpchConfig, target: Target) {
  let Ok(mut client) = Client::connect(&tpch_client_cfg(config, target)) else {
    return;
  };
  if let Err(err) = client.execute("DROP VIEW IF EXISTS revenue0") {
    progress(&format!("tpch {} view cleanup: {err}", target.name()));
  }
  client.close();
}

fn install_tpch_shim(config: &TpchConfig) -> Result<(), String> {
  let mut client = Client::connect(&pg_client_cfg(config)).map_err(|err| err.to_string())?;
  let result = client
    .execute(PG_DATE_ADD_SHIM)
    .map(|_| ())
    .map_err(|err| err.to_string());
  client.close();
  result
}

fn cleanup_tpch_shim(config: &TpchConfig) {
  let Ok(mut client) = Client::connect(&pg_client_cfg(config)) else {
    return;
  };
  for sql in PG_SHIM_CLEANUP_LI {
    let _ = client.execute(sql);
  }
  client.close();
}

type Q1Check = (Target, TpchPhase, bool, String);

fn record_q1_sample(
  config: &TpchConfig,
  target: Target,
  phase: TpchPhase,
  measurement: &mut TpchMeasurement,
  q1_check_li: &mut Vec<Q1Check>,
) -> Result<(), String> {
  if !config.includes_q1() {
    return Ok(());
  }
  let q1_count = match phase {
    TpchPhase::ColdRun => 1,
    TpchPhase::WarmRun => config.warm_repeat_cnt,
    _ => return Err(String::from("timed phase expected for Q1")),
  };
  let q1_sample =
    measure_q1(config, target, q1_count).map_err(|err| format!("tpch q1 {}: {err}", target.name()))?;
  progress(&format!("tpch q1 {}", q1_sample.detail));
  if config.verifies_output() {
    q1_check_li.push((target, phase, q1_sample.passed, q1_sample.detail.clone()));
  }
  measurement
    .insert_op(TpchOp {
      query_index: 1,
      avg_s: q1_sample.avg_s,
    })
    .map_err(|err| format!("tpch q1 {}: {err}", target.name()))
}

async fn run_tpch(rt: &Runtime, plan: &TpchPlan, work_dir: &WorkDir) -> Result<TpchReport, String> {
  let config = plan.config();
  let selected_li = config.selected_query_li();
  let param = TpchParam {
    scale_factor: config.scale_factor,
    warm_repeat_cnt: config.warm_repeat_cnt,
    cold_count: config.cold_count(),
    warm_count: config.warm_count(),
  };
  let mut report = TpchReport::new(param).with_query_li(selected_li);
  let parity_err = plan.verify_pair_parity().err();
  report.check(
    "plan_config_parity",
    parity_err.is_none(),
    parity_err.map_or_else(
      || {
        format!(
          "sf={}, warm_repeat_cnt={}, cold_count={}, warm_count={}",
          config.scale_factor,
          config.warm_repeat_cnt,
          config.cold_count(),
          config.warm_count()
        )
      },
      |err| err.to_string(),
    ),
  );
  let has_go_tpc_query = !config.go_tpc_query_li().is_empty();
  if (has_go_tpc_query || !config.reuse_data) && !config.go_tpc.is_file() {
    return Err(format!(
      "go-tpc {} not found; build it with docker/build_go_tpc.sh or --build-go-tpc",
      config.go_tpc.display()
    ));
  }
  let mut cold_anydb = None;
  let mut cold_tidb = None;
  let mut warm_anydb = None;
  let mut warm_tidb = None;
  if let Some(baseline_path) = &config.tidb_baseline {
    let baseline = load_tidb_baseline(baseline_path).map_err(|err| err.to_string())?;
    if baseline.scale_factor != config.scale_factor {
      return Err(format!(
        "tpch baseline {} has sf={}, expected sf={}",
        baseline_path.display(),
        baseline.scale_factor,
        config.scale_factor
      ));
    }
    cold_tidb = Some(baseline.cold);
    warm_tidb = Some(baseline.warm);
  }
  let mut failure_li = Vec::new();
  let mut q1_check_li = Vec::new();
  let mut output_checked = false;
  for inv in plan.invocation_li() {
    progress(&format!(
      "tpch {} {} count={}",
      inv.target.name(),
      inv.phase.name(),
      inv.count
    ));
    if inv.phase == TpchPhase::CleanupAfter {
      drop_tpch_view(config, inv.target);
    }
    let path = work_dir.file(&inv.file_name());
    let outcome = run_capture(rt, &config.go_tpc, &inv.arg_li, &path).await?;
    match inv.phase {
      TpchPhase::CleanupBefore | TpchPhase::CleanupAfter => require_clean(&outcome, &inv)?,
      TpchPhase::Prepare => {
        require_clean(&outcome, &inv)?;
        failure_li.extend(failure_line_li(&outcome.text));
        if inv.target == Target::AnyDb {
          match install_tpch_shim(config) {
            Ok(()) => progress("tpch date_add shim installed"),
            Err(err) => progress(&format!("tpch date_add shim unavailable: {err}")),
          }
        }
      }
      TpchPhase::ColdRun | TpchPhase::WarmRun => {
        require_clean(&outcome, &inv)?;
        failure_li.extend(failure_line_li(&outcome.text));
        output_checked = true;
        let mut measurement = TpchMeasurement::parse(&outcome.text)
          .map_err(|err| format!("parse {}: {err}", path.display()))?;
        record_q1_sample(
          config,
          inv.target,
          inv.phase,
          &mut measurement,
          &mut q1_check_li,
        )?;
        match (inv.phase, inv.target) {
          (TpchPhase::ColdRun, Target::AnyDb) => cold_anydb = Some(measurement),
          (TpchPhase::ColdRun, Target::TiDb) => cold_tidb = Some(measurement),
          (TpchPhase::WarmRun, Target::AnyDb) => warm_anydb = Some(measurement),
          (TpchPhase::WarmRun, Target::TiDb) => warm_tidb = Some(measurement),
          _ => {}
        }
      }
    }
  }
  if !has_go_tpc_query && config.includes_q1() {
    let target_li: &[Target] = if config.tidb_baseline.is_some() {
      &[Target::AnyDb]
    } else {
      &Target::LIST
    };
    for &target in target_li {
      let mut cold = TpchMeasurement::default();
      record_q1_sample(
        config,
        target,
        TpchPhase::ColdRun,
        &mut cold,
        &mut q1_check_li,
      )?;
      let mut warm = TpchMeasurement::default();
      record_q1_sample(
        config,
        target,
        TpchPhase::WarmRun,
        &mut warm,
        &mut q1_check_li,
      )?;
      if target == Target::AnyDb {
        cold_anydb = Some(cold);
        warm_anydb = Some(warm);
      } else {
        cold_tidb = Some(cold);
        warm_tidb = Some(warm);
      }
    }
    output_checked = true;
  }
  let (Some(cold_anydb), Some(cold_tidb), Some(warm_anydb), Some(warm_tidb)) = (
    cold_anydb.as_ref(),
    cold_tidb.as_ref(),
    warm_anydb.as_ref(),
    warm_tidb.as_ref(),
  ) else {
    return Err(String::from("TPC-H plan produced no measured pair"));
  };
  report
    .push_pair(
      TpchRun {
        target: Target::AnyDb,
        cold: cold_anydb,
        warm: warm_anydb,
      },
      TpchRun {
        target: Target::TiDb,
        cold: cold_tidb,
        warm: warm_tidb,
      },
    )
    .map_err(|err| err.to_string())?;
  report.finish();
  let checked = config.verifies_output();
  report.check_output(
    !checked || (output_checked && failure_li.is_empty()),
    if checked {
      format!(
        "go-tpc Q2-Q22 failure lines: {}; Q1 verified independently when selected",
        failure_li.len()
      )
    } else {
      String::from("SF1 answer check skipped")
    },
  );
  if checked && config.includes_q1() {
    let q1_failure_li: Vec<String> = q1_check_li
      .iter()
      .filter(|(_, _, passed, _)| !passed)
      .map(|(target, phase, _, detail)| format!("{} {}: {detail}", target.name(), phase.name()))
      .collect();
    report.check(
      "tpch_q1_108_day_check",
      !q1_check_li.is_empty() && q1_failure_li.is_empty(),
      if q1_failure_li.is_empty() {
        format!("{} Q1 runs matched q1.out", q1_check_li.len())
      } else {
        q1_failure_li.join("; ")
      },
    );
  }
  if config.cleanup && !config.reuse_data {
    cleanup_tpch_shim(config);
  }
  Ok(report)
}

async fn cleanup_tpch(rt: &Runtime, plan: &TpchPlan, work_dir: &WorkDir) {
  if !plan.config().cleanup || plan.config().reuse_data {
    return;
  }
  for inv in plan.invocation_li() {
    if inv.phase != TpchPhase::CleanupAfter {
      continue;
    }
    drop_tpch_view(plan.config(), inv.target);
    let path = work_dir.file(&format!("retry-{}", inv.file_name()));
    let _ = run_capture(rt, &plan.config().go_tpc, &inv.arg_li, &path).await;
  }
  cleanup_tpch_shim(plan.config());
}

fn run_clickbench(config: &ClickBenchConfig) -> Result<clickbench::ClickBenchReport, String> {
  progress(&format!(
    "clickbench rows={} warm={} reuse={} queries={}",
    config.row_cnt,
    config.warm_cnt,
    config.reuse_data,
    if config.query_li.is_empty() {
      String::from("all")
    } else {
      config
        .query_li
        .iter()
        .map(|q| format!("Q{q}"))
        .collect::<Vec<_>>()
        .join(",")
    }
  ));
  clickbench::run(config).map_err(|err| err.to_string())
}

fn write_file(path: &str, data: &[u8]) -> io::Result<()> {
  if let Some(parent) = Path::new(path).parent()
    && !parent.as_os_str().is_empty()
  {
    fs::create_dir_all(parent)?;
  }
  let file = fs::File::create(path)?;
  let mut out = BufWriter::new(file);
  out.write_all(data)?;
  out.flush()
}

fn persist(base: &str, suffix: &str, json: &str, markdown: &str) -> io::Result<(String, String)> {
  let stem = base
    .strip_suffix(".json")
    .or_else(|| base.strip_suffix(".md"))
    .unwrap_or(base);
  let json_path = format!("{stem}-{suffix}.json");
  let md_path = format!("{stem}-{suffix}.md");
  write_file(&json_path, json.as_bytes())?;
  write_file(&md_path, markdown.as_bytes())?;
  Ok((json_path, md_path))
}

fn write_json_object(out: &mut impl Write, json_li: &[(&str, String)]) -> io::Result<()> {
  out.write_all(b"{")?;
  for (index, (name, json)) in json_li.iter().enumerate() {
    if index != 0 {
      out.write_all(b",")?;
    }
    write!(out, "\"{name}\":{json}")?;
  }
  out.write_all(b"}\n")
}

fn real_main() -> Result<(), String> {
  let cli = match parse_cli()? {
    CliAction::Help => {
      let mut out = BufWriter::new(io::stdout());
      out
        .write_all(USAGE.as_bytes())
        .map_err(|err| format!("stdout: {err}"))?;
      out.flush().map_err(|err| format!("stdout: {err}"))?;
      return Ok(());
    }
    CliAction::BuildGoTpc { src_dir, out_bin } => {
      let rt = RuntimeBuilder::new()
        .build()
        .map_err(|err| format!("runtime: {err}"))?;
      return rt.block_on(build_go_tpc(&rt, &src_dir, &out_bin));
    }
    CliAction::Run(cli) => *cli,
  };
  if !cli.run_tpch && !cli.run_clickbench {
    return Err(String::from("both sections are disabled"));
  }
  let rt = RuntimeBuilder::new()
    .build()
    .map_err(|err| format!("runtime: {err}"))?;
  let env_info = rt.block_on(EnvInfo::run_preflight(&rt, cli.build_profile.as_deref(), None));
  progress(&env_info.summary_line());
  for warn in &env_info.warning_li {
    progress(&format!("WARN {warn}"));
  }
  env_info.ensure_no_qemu().map_err(|err| err.to_string())?;
  validate_endpoint(&cli.tpch.host, cli.tpch.anydb_port)?;
  if cli.needs_live_tidb() {
    validate_endpoint(&cli.tpch.host, cli.tpch.tidb_port)?;
  }
  let mut work_dir = match cli.work_dir {
    Some(path) => WorkDir::at(path).map_err(|err| err.to_string())?,
    None => WorkDir::create(&env::temp_dir(), "analytic").map_err(|err| err.to_string())?,
  };
  if cli.keep {
    work_dir.keep();
  }
  let mut report_li = Vec::new();
  if cli.run_tpch {
    let plan = TpchPlan::new(cli.tpch.clone()).map_err(|err| err.to_string())?;
    let result = rt.block_on(run_tpch(&rt, &plan, &work_dir));
    if result.is_err() {
      rt.block_on(cleanup_tpch(&rt, &plan, &work_dir));
    }
    report_li.push(Report::Tpch(result?.with_env(env_info.clone())));
  }
  if cli.run_clickbench {
    let report = run_clickbench(&cli.clickbench)?;
    report_li.push(Report::ClickBench(report.with_env(env_info.clone())));
  }
  let mut stdout = BufWriter::new(io::stdout().lock());
  let mut json_li = Vec::with_capacity(report_li.len());
  let mut failed = false;
  let mut tpch_score = None;
  let mut clickbench_score = None;
  for report in &report_li {
    match report {
      Report::Tpch(report) => {
        let summary = report.summary();
        tpch_score = summary.warm_speedup_geomean;
        let json = report.to_json().map_err(|err| err.to_string())?;
        let markdown = report.to_markdown();
        let (json_path, md_path) = persist(&cli.out, "tpch", &json, &markdown)
          .map_err(|err| format!("write {}: {err}", cli.out))?;
        progress(&format!("wrote {json_path} and {md_path}"));
        progress(&format!("tpch {}", summary.one_line()));
        if cli.json {
          json_li.push(("tpch", json));
        } else {
          write!(stdout, "{markdown}").map_err(|err| format!("stdout: {err}"))?;
        }
        failed |= !report.passed();
      }
      Report::ClickBench(report) => {
        let summary = report.summary();
        clickbench_score = summary.warm_p50_speedup_geomean;
        let json = report.to_json().map_err(|err| err.to_string())?;
        let markdown = report.to_markdown();
        let (json_path, md_path) = persist(&cli.out, "clickbench", &json, &markdown)
          .map_err(|err| format!("write {}: {err}", cli.out))?;
        progress(&format!("wrote {json_path} and {md_path}"));
        progress(&format!("clickbench {}", summary.one_line()));
        if cli.json {
          json_li.push(("clickbench", json));
        } else {
          write!(stdout, "{markdown}").map_err(|err| format!("stdout: {err}"))?;
        }
        failed |= !report.passed();
      }
    }
  }
  if let (Some(tpch), Some(cb)) = (tpch_score, clickbench_score)
    && let Some(overall) = geomean_positive([tpch, cb])
  {
    progress(&format!(
      "olap combined geomean score_vs_tidb={overall:.3}x (tpch={tpch:.3}x, clickbench={cb:.3}x)"
    ));
  }
  if cli.json {
    write_json_object(&mut stdout, &json_li).map_err(|err| format!("stdout: {err}"))?;
  }
  stdout.flush().map_err(|err| format!("stdout: {err}"))?;
  if failed {
    return Err(String::from("analytical benchmark assertions failed"));
  }
  Ok(())
}

fn validate_endpoint(host: &str, port: u16) -> Result<(), String> {
  let address_li = (host, port)
    .to_socket_addrs()
    .map_err(|err| format!("resolve {host}:{port}: {err}"))?;
  let mut last_error = None;
  for address in address_li {
    match TcpStream::connect_timeout(&address, Duration::from_millis(500)) {
      Ok(_) => return Ok(()),
      Err(error) => last_error = Some(error),
    }
  }
  Err(format!(
    "{host}:{port} is not reachable: {}",
    last_error.map_or_else(|| String::from("no address"), |err| err.to_string())
  ))
}

fn main() -> ExitCode {
  match real_main() {
    Ok(()) => ExitCode::SUCCESS,
    Err(message) => {
      let mut out = BufWriter::new(io::stderr());
      let _ = writeln!(out, "analytic: {message}");
      let _ = out.flush();
      ExitCode::FAILURE
    }
  }
}
