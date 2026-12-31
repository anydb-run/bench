//! Report aggregation and checks for the multi-host remote idle benchmark.

use super::{push_lat_pair, push_metric, push_rss_metric};
use crate::{
  error::Result,
  idle_remote::{RemoteIdleCfg, RemoteIdleOut, run_remote},
  report::BenchReport,
};

/// Runs the multi-host remote PG v3 idle-connection benchmark against `cfg.target_li`.
pub fn run_remote_explicit(report: &mut BenchReport, cfg: &RemoteIdleCfg) -> Result<RemoteIdleOut> {
  let out = run_remote(cfg)?;
  let round_cnt = out.round_li.len();
  let mut min_established = usize::MAX;
  let mut total_connect_err = 0_usize;
  let mut total_dropped = 0_usize;
  let mut total_wake_ok = 0_usize;
  let mut total_wake_err = 0_usize;
  let mut total_timeout = 0_usize;
  let mut saturated = false;
  for round in &out.round_li {
    min_established = min_established.min(round.established_cnt);
    total_connect_err = total_connect_err.saturating_add(round.connect_err_cnt);
    total_dropped = total_dropped.saturating_add(round.dropped_cnt);
    total_wake_ok = total_wake_ok.saturating_add(round.wake_ok_cnt);
    total_wake_err = total_wake_err.saturating_add(round.wake_err_cnt);
    total_timeout = total_timeout.saturating_add(round.timeout_cnt);
    saturated |= round.generator_saturated;
  }
  if round_cnt == 0 {
    min_established = 0;
  }
  push_metric(report, "remote_round_cnt", round_cnt as f64, "round", "");
  push_metric(
    report,
    "remote_sustain_secs",
    out.sustain.as_secs_f64(),
    "s",
    "hold",
  );
  push_metric(
    report,
    "remote_established_min",
    min_established as f64,
    "conn",
    "min per round",
  );
  push_metric(
    report,
    "remote_connect_err_cnt",
    total_connect_err as f64,
    "conn",
    "connect err",
  );
  push_metric(
    report,
    "remote_dropped_cnt",
    total_dropped as f64,
    "conn",
    "dropped",
  );
  push_metric(
    report,
    "remote_wake_ok_cnt",
    total_wake_ok as f64,
    "conn",
    "SELECT 1 ok",
  );
  push_metric(
    report,
    "remote_wake_err_cnt",
    total_wake_err as f64,
    "conn",
    "wake err",
  );
  push_metric(
    report,
    "remote_timeout_cnt",
    total_timeout as f64,
    "conn",
    "timeout",
  );
  push_metric(
    report,
    "remote_generator_saturated",
    f64::from(saturated),
    "bool",
    "cpu saturation",
  );
  if let Some(last) = out.round_li.last() {
    push_lat_pair(
      report,
      "remote_connect_p50",
      "remote_connect_p99",
      last.connect,
      "connect",
    );
    push_lat_pair(
      report,
      "remote_wake_p50",
      "remote_wake_p99",
      last.wake,
      "wake",
    );
    push_rss_metric(
      report,
      "remote_rss_peak_byte",
      last.rss_peak_byte.map(|b| b as f64),
      "B",
      "peak",
    );
    push_rss_metric(
      report,
      "remote_rss_after_byte",
      last.rss_after_byte.map(|b| b as f64),
      "B",
      "after",
    );
    push_rss_metric(
      report,
      "remote_rss_peak_byte_per_conn",
      last.rss_peak_byte_per_conn,
      "B/conn",
      "peak",
    );
    push_rss_metric(
      report,
      "remote_rss_after_byte_per_conn",
      last.rss_after_byte_per_conn,
      "B/conn",
      "after",
    );
    push_metric(
      report,
      "remote_cpu_util",
      last.cpu_util,
      "core",
      "generator CPU",
    );
  }
  let expected_total_wake = cfg.conn_cnt.saturating_mul(round_cnt);
  report.check(
    "remote_established_all",
    round_cnt > 0 && min_established == cfg.conn_cnt && total_connect_err == 0,
    format!(
      "{min_established}/{} conns across {round_cnt} rounds, {total_connect_err} connect err",
      cfg.conn_cnt
    ),
  );
  report.check(
    "remote_zero_drop",
    total_dropped == 0,
    format!("{total_dropped} dropped"),
  );
  report.check(
    "remote_wake_all_ok",
    total_wake_err == 0 && total_wake_ok == expected_total_wake,
    format!("{total_wake_ok}/{expected_total_wake} ok, {total_wake_err} err"),
  );
  report.check(
    "remote_zero_timeout",
    total_timeout == 0,
    format!("{total_timeout} timed out"),
  );
  report.check(
    "remote_generator_not_saturated",
    !saturated,
    format!(
      "saturated={saturated}, last cpu {:.4} core",
      out.round_li.last().map_or(0.0, |round| round.cpu_util)
    ),
  );
  Ok(out)
}
