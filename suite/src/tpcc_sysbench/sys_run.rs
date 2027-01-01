//! sysbench section: invocation execution, transcript validation and report
//! assembly.

use anydb_bench::{
  sysbench::{
    Phase as SysPhase, SysInvocation, SysParam, SysPlan, SysReport, SysSample, SysStat,
    SysTiDbBaseline, failure_line_li, load_tidb_baseline,
  },
  work_dir::WorkDir,
};
use hio::Runtime;

use super::{
  pair::{PairReport, pair_push},
  proc::{ProcOutcome, run_capture},
};

impl PairReport<SysSample> for SysReport {
  fn pair_store(&mut self, anydb: SysSample, tidb: SysSample) -> Result<(), String> {
    SysReport::push_pair(self, anydb, tidb).map_err(|err| err.to_string())
  }
}

/// Loads and verifies the offline TiDB baseline against `plan` scaling keys.
pub(crate) fn load_baseline_for_plan(plan: &SysPlan) -> Result<Option<SysTiDbBaseline>, String> {
  let Some(path) = &plan.config().tidb_baseline else {
    return Ok(None);
  };
  let loaded = load_tidb_baseline(path).map_err(|err| err.to_string())?;
  loaded.verify_plan(plan).map_err(|err| err.to_string())?;
  Ok(Some(loaded))
}

/// Runs one sysbench section and returns its report.
pub(crate) async fn run_sysbench(
  rt: &Runtime,
  plan: &SysPlan,
  work_dir: &WorkDir,
  mut baseline: Option<SysTiDbBaseline>,
) -> Result<SysReport, String> {
  let config = plan.config();
  let mut report = SysReport::new(
    config.table_cnt,
    config.table_size,
    config.warmup_s,
    config.run_s,
  );
  let parity_err = plan.verify_pair_parity().err();
  report.check(
    "plan_config_parity",
    parity_err.is_none(),
    parity_err.map_or_else(
      || {
        format!(
          "table_cnt={}, table_size={}, thread_li={:?}, warmup_s={}, run_s={}",
          config.table_cnt, config.table_size, config.thread_li, config.warmup_s, config.run_s
        )
      },
      |err| err.to_string(),
    ),
  );
  let lua_path = format!("{}/?.lua;;", config.lua_dir.to_string_lossy());
  let env_li = [(String::from("LUA_PATH"), lua_path)];
  let mut pending = None;
  for inv in plan.invocation_li() {
    let path = work_dir.file(&inv.file_name());
    let outcome = run_capture(rt, &config.sysbench, &inv.arg_li, &path, &env_li).await?;
    match inv.phase {
      SysPhase::Cleanup => {}
      SysPhase::Prepare | SysPhase::WarmUp => {
        require_sys_clean(&outcome, &inv)?;
        require_sys_no_failure(&outcome, &inv)?;
      }
      SysPhase::Run => {
        require_sys_clean(&outcome, &inv)?;
        let stat = SysStat::parse(&outcome.text)
          .map_err(|err| format!("parse {}: {err}", path.display()))?;
        let sample = SysSample::new(
          inv.target,
          inv.workload,
          inv.thread_cnt,
          path.display().to_string(),
          stat,
        )
        .with_param(SysParam {
          table_cnt: config.table_cnt,
          table_size: config.table_size,
          warmup_s: config.warmup_s,
          run_s: config.run_s,
        });
        if let Some(loaded) = baseline.as_mut() {
          let tidb = loaded
            .sample_map
            .remove(&(inv.workload, inv.thread_cnt))
            .ok_or_else(|| {
              format!(
                "sysbench baseline lacks TiDB sample for {} {}T",
                inv.workload.name(),
                inv.thread_cnt
              )
            })?;
          report
            .push_pair(sample, tidb)
            .map_err(|err| err.to_string())?;
        } else {
          pair_push(&mut pending, inv.target, sample, &mut report)?;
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

/// Requires a sysbench process to exit zero.
fn require_sys_clean(outcome: &ProcOutcome, inv: &SysInvocation) -> Result<(), String> {
  if outcome.clean() {
    Ok(())
  } else {
    Err(format!(
      "sysbench {} {} {}T {}",
      inv.phase.name(),
      inv.workload.name(),
      inv.thread_cnt,
      outcome.status_text()
    ))
  }
}

/// Rejects a clean exit whose transcript reports a fatal error.
///
/// The ignored-error counter is only a failure when positive, and only the
/// `FATAL:`, `ALERT:` and `ERROR:` prefixes mark a genuine failure; a healthy
/// summary still prints `ignored errors: 0 (0.00 per sec.)`.
fn require_sys_no_failure(outcome: &ProcOutcome, inv: &SysInvocation) -> Result<(), String> {
  let failure_li = failure_line_li(&outcome.text);
  if let Some(first) = failure_li.first() {
    return Err(format!(
      "sysbench {} {} {}T: {first}",
      inv.phase.name(),
      inv.workload.name(),
      inv.thread_cnt
    ));
  }
  Ok(())
}
