//! HDR histogram invariants, open-loop accounting and report serialization.

use std::{
  error::Error,
  time::{Duration, Instant},
};

use anydb_bench::{
  AblationSpec, BenchReport,
  hist::{Hist, OpenLoop},
};
use sonic_rs::{JsonContainerTrait, JsonValueTrait, Value, from_str};

type TestResult = Result<(), Box<dyn Error>>;

#[test]
fn histogram_invariant_holds_for_a_known_distribution() -> TestResult {
  let mut hist = Hist::new()?;
  for sample in 1..=1_000_u64 {
    hist.record_us(sample)?;
  }
  assert_eq!(hist.count(), 1_000);
  let summary = hist.summary();
  assert!(summary.p50_us <= summary.p95_us);
  assert!(summary.p95_us <= summary.p99_us);
  assert!(summary.p99_us <= summary.max_us);
  assert!((summary.max_us - 1_000.0).abs() <= 1.0, "{summary:?}");
  assert!((summary.p50_us - 500.0).abs() <= 1.0);
  Ok(())
}

#[test]
fn open_loop_latency_counts_queueing_delay() -> TestResult {
  let mut hist = Hist::new()?;
  let start = Instant::now();
  let intended = start - Duration::from_millis(10);
  let end = start + Duration::from_millis(5);
  hist.record_observed(intended, start, end)?;
  let summary = hist.summary();
  assert!(
    summary.max_us >= 15_000.0,
    "queueing delay was dropped: {summary:?}"
  );

  let mut schedule = OpenLoop::new(start, 1_000)?;
  let first = schedule.take();
  let second = schedule.take();
  assert_eq!(second - first, Duration::from_millis(1));
  Ok(())
}

#[test]
fn report_renders_markdown_and_parses_back_as_json() -> TestResult {
  let mut report = BenchReport::new("suite", "smoke", false);
  report.push("dim", "metric", 1.5, "us", "note");
  report.push_ablation_variant(AblationSpec {
    dimension: "dim",
    variant: "variant",
    metric: "metric",
    value: 2.0,
    unit: "us",
    baseline: 1.0,
    note: "ablation",
  });
  report.check("always", true, "detail");
  assert!(report.passed());

  let markdown = report.to_markdown();
  assert!(markdown.contains("# suite"));
  assert!(markdown.contains("## Ablation study"));
  assert!(markdown.contains("| dim | metric | 1.5 | us | note |"));
  assert!(markdown.contains("| always | PASS | detail |"));

  let json = report.to_json()?;
  let value: Value = from_str(&json)?;
  assert_eq!(value["title"].as_str(), Some("suite"));
  assert_eq!(value["row_li"].as_array().map(|array| array.len()), Some(1));
  assert_eq!(
    value["ablation_li"].as_array().map(|array| array.len()),
    Some(1)
  );
  assert_eq!(
    value["check_li"].as_array().map(|array| array.len()),
    Some(1)
  );
  assert_eq!(value["check_li"][0]["passed"].as_bool(), Some(true));
  Ok(())
}
