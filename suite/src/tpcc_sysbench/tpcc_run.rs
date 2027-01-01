//! TPC-C section: invocation execution, transcript validation and report
//! assembly.

use anydb_bench::{
  tpcc::{
    Phase as TpccPhase, TpccCheck, TpccInvocation, TpccMeasurement, TpccParam, TpccPlan,
    TpccReport, TpccSample, TpccTiDbBaseline, check::failure_line_li, load_tidb_baseline,
  },
  work_dir::WorkDir,
};
use hio::Runtime;

use super::{
  pair::{PairReport, pair_push},
  proc::{ProcOutcome, run_capture},
};

impl PairReport<TpccSample> for TpccReport {
  fn pair_store(&mut self, anydb: TpccSample, tidb: TpccSample) -> Result<(), String> {
    TpccReport::push_pair(self, anydb, tidb).map_err(|err| err.to_string())
  }
}

/// Loads and verifies the offline TiDB baseline against `plan` scaling keys.
pub(crate) fn load_baseline_for_plan(plan: &TpccPlan) -> Result<Option<TpccTiDbBaseline>, String> {
  let Some(path) = &plan.config().tidb_baseline else {
    return Ok(None);
  };
  let loaded = load_tidb_baseline(path).map_err(|err| err.to_string())?;
  loaded.verify_plan(plan).map_err(|err| err.to_string())?;
  Ok(Some(loaded))
}

/// Runs one TPC-C section and returns its report.
pub(crate) async fn run_tpcc(
  rt: &Runtime,
  plan: &TpccPlan,
  work_dir: &WorkDir,
  mut baseline: Option<TpccTiDbBaseline>,
) -> Result<TpccReport, String> {
  let config = plan.config();
  let mut report = TpccReport::new(config.warehouse_li.clone(), config.warmup_s, config.run_s);
  let parity_err = plan.verify_pair_parity().err();
  report.check(
    "plan_config_parity",
    parity_err.is_none(),
    parity_err.map_or_else(
      || {
        format!(
          "warehouse_li={:?}, thread_li={:?}, warmup_s={}, run_s={}",
          config.warehouse_li, config.thread_li, config.warmup_s, config.run_s
        )
      },
      |err| err.to_string(),
    ),
  );
  let mut pending = None;
  for inv in plan.invocation_li() {
    let path = work_dir.file(&inv.file_name());
    let outcome = run_capture(rt, &config.go_tpc, &inv.arg_li, &path, &[]).await?;
    match inv.phase {
      TpccPhase::Cleanup => {}
      TpccPhase::Prepare => {
        require_clean(&outcome, &inv)?;
        require_no_failure(&outcome, &inv)?;
      }
      // A warm-up transaction error is recorded by the measured run below;
      // only a failed process aborts the pair.
      TpccPhase::WarmUp => {
        require_clean(&outcome, &inv)?;
      }
      TpccPhase::Run => {
        require_clean(&outcome, &inv)?;
        let measurement = TpccMeasurement::parse(&outcome.text)
          .map_err(|err| format!("parse {}: {err}", path.display()))?;
        let sample = TpccSample::new(
          inv.target,
          inv.warehouse_cnt,
          inv.thread_cnt,
          path.display().to_string(),
          measurement,
        )
        .with_param(TpccParam {
          warehouse_cnt: inv.warehouse_cnt,
          thread_cnt: inv.thread_cnt,
          warmup_s: config.warmup_s,
          run_s: config.run_s,
        });
        if let Some(loaded) = baseline.as_mut() {
          let tidb = loaded
            .sample_map
            .remove(&(inv.warehouse_cnt, inv.thread_cnt))
            .ok_or_else(|| {
              format!(
                "tpcc baseline lacks TiDB sample for {}W {}T",
                inv.warehouse_cnt, inv.thread_cnt
              )
            })?;
          report
            .push_pair(sample, tidb)
            .map_err(|err| err.to_string())?;
        } else {
          pair_push(&mut pending, inv.target, sample, &mut report)?;
        }
      }
      TpccPhase::Check => {
        let check = TpccCheck::parse(&outcome.text, "", inv.warehouse_cnt);
        report.check(
          "tpcc_check",
          outcome.clean() && check.passed(),
          format!(
            "{} {}W: {}, process {}",
            inv.target.name(),
            inv.warehouse_cnt,
            check.detail(),
            outcome.status_text()
          ),
        );
      }
    }
  }
  let expected = config.warehouse_li.len() * config.thread_li.len();
  report.check(
    "pair_coverage",
    report.pair_cnt() == expected,
    format!("{} of {expected} pairs", report.pair_cnt()),
  );
  let target_cnt = if baseline.is_some() {
    1
  } else {
    config.pair().len()
  };
  let expected_check = config.warehouse_li.len() * target_cnt;
  let check_cnt = report
    .check_li
    .iter()
    .filter(|check| check.name == "tpcc_check")
    .count();
  report.check(
    "check_coverage",
    check_cnt == expected_check,
    format!("{check_cnt} of {expected_check} strict checks"),
  );
  Ok(report)
}

/// Requires a benchmark process to exit zero.
fn require_clean(outcome: &ProcOutcome, inv: &TpccInvocation) -> Result<(), String> {
  if outcome.clean() {
    Ok(())
  } else {
    Err(format!(
      "go-tpc {} {}W {}T {}",
      inv.phase.name(),
      inv.warehouse_cnt,
      inv.thread_cnt,
      outcome.status_text()
    ))
  }
}

/// Rejects a clean exit whose transcript reports a failed or panicked step.
fn require_no_failure(outcome: &ProcOutcome, inv: &TpccInvocation) -> Result<(), String> {
  let failure_li = failure_line_li(&outcome.text);
  if let Some(first) = failure_li.first() {
    return Err(format!(
      "go-tpc {} {}W {}T: {first}",
      inv.phase.name(),
      inv.warehouse_cnt,
      inv.thread_cnt
    ));
  }
  Ok(())
}
