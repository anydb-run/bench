//! Top-level scheduling: input validation, section ordering and cleanup.

use std::{
  env,
  io::{self, Write},
};

use anydb_bench::{
  clickbench::client::ClientCfg,
  env_check::EnvInfo,
  persistence::{PgPersistenceProbe, probe_pg_persistence},
  sysbench::{SysPlan, SysTiDbBaseline},
  target::Target,
  tpcc::{TpccPlan, TpccTiDbBaseline},
  work_dir::WorkDir,
};
use hio::{Runtime, RuntimeBuilder};

use super::{
  build::{build_go_tpc, build_sysbench},
  cli::{Cli, CliAction, USAGE, parse_cli},
  proc::{server_start, server_stop},
  report::{progress, report_base, write_report_pair, write_stdout},
  sys_run::{load_baseline_for_plan as load_sys_baseline, run_sysbench},
  tpcc_run::{load_baseline_for_plan as load_tpcc_baseline, run_tpcc},
};

/// Confirms the binaries and sysbench Lua scripts exist before any process
/// starts.
fn validate_input(tpcc_plan: Option<&TpccPlan>, sys_plan: Option<&SysPlan>) -> Result<(), String> {
  if let Some(plan) = tpcc_plan {
    let program = &plan.config().go_tpc;
    if !program.is_file() {
      return Err(format!(
        "go-tpc {} not found; build it with `docker/build_go_tpc.sh` or `--build-go-tpc`",
        program.display()
      ));
    }
  }
  if let Some(plan) = sys_plan {
    let config = plan.config();
    if !config.sysbench.is_file() {
      return Err(format!(
        "sysbench {} not found; build it with `docker/build_sysbench.sh` or `--build-sysbench`",
        config.sysbench.display()
      ));
    }
    for &workload in plan.workload_li() {
      let path = config.lua_dir.join(format!("{}.lua", workload.name()));
      if !path.is_file() {
        return Err(format!(
          "sysbench workload file {} not found; pass --sysbench-lua-dir",
          path.display()
        ));
      }
    }
  }
  Ok(())
}

/// Runs the harness and returns a process-level error message on failure.
pub(crate) fn real_main() -> Result<(), String> {
  match parse_cli()? {
    CliAction::Help => {
      let mut out = io::stdout().lock();
      write!(out, "{USAGE}").map_err(|err| format!("stdout: {err}"))?;
      out.flush().map_err(|err| format!("stdout: {err}"))?;
      Ok(())
    }
    CliAction::BuildGoTpc { src_dir, out_bin } => {
      let rt = RuntimeBuilder::new()
        .build()
        .map_err(|err| format!("runtime: {err}"))?;
      rt.block_on(Box::pin(build_go_tpc(&rt, &src_dir, &out_bin)))
    }
    CliAction::BuildSysbench { out_bin } => {
      let rt = RuntimeBuilder::new()
        .build()
        .map_err(|err| format!("runtime: {err}"))?;
      rt.block_on(Box::pin(build_sysbench(&rt, &out_bin)))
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
  if !cli.needs_live_tidb()
    && cli
      .server_cmd_li
      .iter()
      .any(|cmd| cmd.target == Target::TiDb)
  {
    return Err(String::from(
      "--tidb-cmd cannot be combined with offline TiDB baselines on every enabled section",
    ));
  }
  let tpcc_plan = if cli.run_tpcc {
    Some(TpccPlan::new(cli.tpcc.clone()).map_err(|err| err.to_string())?)
  } else {
    None
  };
  let sys_plan = if cli.run_sysbench {
    Some(SysPlan::new(cli.sys.clone(), cli.sys_workload_li.clone()).map_err(|err| err.to_string())?)
  } else {
    None
  };
  validate_input(tpcc_plan.as_ref(), sys_plan.as_ref())?;
  let tpcc_baseline = tpcc_plan
    .as_ref()
    .map(load_tpcc_baseline)
    .transpose()?
    .flatten();
  let sys_baseline = sys_plan
    .as_ref()
    .map(load_sys_baseline)
    .transpose()?
    .flatten();
  let server_cmd_hint = cli
    .server_cmd_li
    .iter()
    .find(|cmd| cmd.target.is_anydb())
    .map(|cmd| cmd.cmd.as_str());
  let env_info = EnvInfo::run_preflight(rt, None, server_cmd_hint).await;
  progress(&env_info.summary_line());
  for warn in &env_info.warning_li {
    progress(&format!("WARN {warn}"));
  }
  env_info.ensure_ready().map_err(|err| err.to_string())?;
  let mut work_dir = match &cli.work_dir {
    Some(path) => WorkDir::at(path.clone()),
    None => WorkDir::create(&env::temp_dir(), "anydb-tpcc-sysbench"),
  }
  .map_err(|err| err.to_string())?;
  if cli.keep {
    work_dir.keep();
  }

  let mut server_li = Vec::new();
  if let Err(err) = server_start(rt, &cli.server_cmd_li, &cli, &mut server_li).await {
    server_stop(rt, &server_li).await;
    return Err(err);
  }

  let pg_cfg = if let Some(plan) = tpcc_plan.as_ref() {
    let c = plan.config();
    (c.primary == Target::AnyDb).then(|| ClientCfg {
      target: Target::AnyDb,
      host: c.host.clone(),
      port: c.anydb_port,
      db: c.anydb_db.clone(),
      user: c.anydb_user.clone(),
      password: c.anydb_password.clone(),
      timeout_s: 30,
    })
  } else if let Some(plan) = sys_plan.as_ref() {
    let c = plan.config();
    (c.primary == Target::AnyDb).then(|| ClientCfg {
      target: Target::AnyDb,
      host: c.host.clone(),
      port: c.anydb_port,
      db: c.anydb_db.clone(),
      user: c.anydb_user.clone(),
      password: c.anydb_password.clone(),
      timeout_s: 30,
    })
  } else {
    None
  };
  let pers = match pg_cfg {
    Some(cfg) => match probe_pg_persistence(&cfg, cli.persistence_tier) {
      Ok(probe) => {
        progress(&probe.summary_line());
        Some(probe)
      }
      Err(err) => {
        server_stop(rt, &server_li).await;
        return Err(err);
      }
    },
    None => None,
  };

  let base = report_base(&cli.out);
  let result = run_compare(
    rt,
    tpcc_plan.as_ref(),
    sys_plan.as_ref(),
    &work_dir,
    (&base, &env_info, pers.as_ref()),
    (tpcc_baseline, sys_baseline),
  )
  .await;
  server_stop(rt, &server_li).await;
  let failed = result?;

  if cli.keep {
    progress(&format!("kept work dir {}", work_dir.path().display()));
  } else {
    work_dir.finish().map_err(|err| err.to_string())?;
  }
  if failed {
    return Err(String::from(
      "TPC-C or sysbench comparison assertions failed",
    ));
  }
  Ok(())
}

/// Runs every enabled section and persists its reports.
///
/// Returns whether any assertion failed. Server cleanup is the caller's
/// responsibility so a write or parse error cannot leak a spawned process.
async fn run_compare(
  rt: &Runtime,
  tpcc_plan: Option<&TpccPlan>,
  sys_plan: Option<&SysPlan>,
  work_dir: &WorkDir,
  meta: (&str, &EnvInfo, Option<&PgPersistenceProbe>),
  baselines: (Option<TpccTiDbBaseline>, Option<SysTiDbBaseline>),
) -> Result<bool, String> {
  let (base, env_info, pers) = meta;
  let (tpcc_baseline, sys_baseline) = baselines;
  let mut failed = false;
  if let Some(plan) = tpcc_plan {
    let mut report = run_tpcc(rt, plan, work_dir, tpcc_baseline)
      .await?
      .with_env(env_info.clone());
    if let Some(probe) = pers {
      report.check("pg_persistence_tier", probe.verified, probe.summary_line());
    }
    let json = report.to_json().map_err(|err| err.to_string())?;
    write_report_pair(base, "tpcc", &json, &report.to_markdown())?;
    write_stdout(&report.to_markdown())?;
    failed |= !report.passed();
  }
  if let Some(plan) = sys_plan {
    let mut report = run_sysbench(rt, plan, work_dir, sys_baseline)
      .await?
      .with_env(env_info.clone());
    if let Some(probe) = pers {
      report.check("pg_persistence_tier", probe.verified, probe.summary_line());
    }
    let json = report.to_json().map_err(|err| err.to_string())?;
    write_report_pair(base, "sysbench", &json, &report.to_markdown())?;
    write_stdout(&report.to_markdown())?;
    failed |= !report.passed();
  }
  Ok(failed)
}
