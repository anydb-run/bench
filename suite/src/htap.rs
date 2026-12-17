//! HTAP pushdown, vector TopN and TiKV 9 mechanism ablations.
//!
//! The mock coprocessor executes the same `DagPlan` the real client ships, so
//! switching `TopN`/`Aggregation` off measures the rows and CPU a client-side
//! fallback would pay instead of TiKV.

use std::{cmp::Ordering, collections::BTreeMap, time::Instant};

use anydb_base::{SqlType, TimeoutBudget};
use anydb_copr::{column_ref, order_by, vector_distance, vector_literal};
use anydb_expr::FuncId;
use anydb_kv::{
  CoprBatch, CoprClient, CoprOpt, CoprRun, CoprValue, DagPlan, ReadMode, TxnCfg, field_type,
};
use anydb_kv_mock::{CoprRow, MockCluster, MockTiKvClient, begin_mock};

use crate::{
  alloc::{begin_peak, peak_since},
  error::Result,
  hist::{Hist, LatSummary},
  report::{AblationSpec, BenchReport},
  scale::Scale,
};

/// Report dimension name.
pub const DIM: &str = "htap";

/// Table id holding the partitioned analytics rows.
const TABLE_ANALYTIC: i64 = 1024;
/// Table id holding the vector rows.
const TABLE_VECTOR: i64 = 1025;
/// Partitioned `TopN` limit used by the pushdown/locals comparison.
const TOP_N_LIMIT: u64 = 8;
/// `tipb::ExprType::Sum` on the wire; kept as a constant because the protobuf
/// enum itself is not a direct dependency of this crate.
const EXPR_TYPE_SUM: i32 = 3002;

/// Measured HTAP results shared with the regression tests.
#[derive(Debug, Clone)]
pub struct HtapOut {
  /// Aggregation pushdown latency.
  pub agg_on: LatSummary,
  /// Client-side aggregation latency.
  pub agg_off: LatSummary,
  /// Partitioned TopN pushdown latency.
  pub topn_on: LatSummary,
  /// Client-side partitioned TopN latency.
  pub topn_off: LatSummary,
  /// Vector pushdown latency.
  pub vector_on: LatSummary,
  /// Client-side vector latency.
  pub vector_off: LatSummary,
  /// Rows pulled by the client-side aggregation fallback.
  pub pulled_row_cnt: usize,
  /// Cache-hit flag of the warm coprocessor run.
  pub cache_hit: bool,
  /// Nearest handle selected by the vector pushdown.
  pub vector_nearest: Vec<u8>,
  /// Analytic rows seeded.
  pub analytic_row_cnt: usize,
}

/// A deterministic embedding of `dim` floats.
fn embedding(seed: usize, dim: usize) -> Vec<f32> {
  (0..dim)
    .map(|axis| {
      let mixed = seed
        .wrapping_mul(2_654_435_761)
        .wrapping_add(axis.wrapping_mul(97));
      (mixed % 1_000) as f32 / 1_000.0
    })
    .collect()
}

/// Analytic rows with a controlled group skew.
fn analytic_row_li(row_cnt: usize, group_cnt: usize) -> Vec<CoprRow> {
  let group_total = group_cnt.max(1);
  (0..row_cnt)
    .map(|index| {
      let group = if index % 8 == 0 {
        0
      } else {
        ((index % (group_total.saturating_sub(1)).max(1)) + 1) as i64
      };
      CoprRow::new(
        format!("a{index}").into_bytes(),
        vec![
          CoprValue::Int(group),
          CoprValue::Text(format!("payload-{index}").into()),
          CoprValue::Int((index % 97) as i64),
        ],
      )
    })
    .collect()
}

/// Vector rows.
fn vector_row_li(row_cnt: usize, dim: usize) -> Vec<CoprRow> {
  (0..row_cnt)
    .map(|index| {
      CoprRow::new(
        format!("v{index}").into_bytes(),
        vec![
          CoprValue::Int(index as i64),
          CoprValue::Int((index % 16) as i64),
          CoprValue::Vector(embedding(index, dim)),
        ],
      )
    })
    .collect()
}

/// Builds one coprocessor run over the whole table.
fn run_of<'a>(plan: &'a DagPlan, opt: CoprOpt) -> CoprRun<'a> {
  CoprRun {
    plan,
    begin: b"",
    end: b"",
    start_ts: 1,
    opt,
    out_field_li: plan.out_field_li(),
    budget: TimeoutBudget::empty(),
    now: Instant::now(),
  }
}

/// Aggregation plan that returns one partial row per group.
fn agg_plan() -> Result<DagPlan> {
  let group = column_ref(0, SqlType::Int8);
  let score = column_ref(2, SqlType::Int8);
  let mut sum = column_ref(0, SqlType::Float8);
  sum.tp = EXPR_TYPE_SUM;
  sum.val.clear();
  sum.child_li = vec![score];
  sum.has_distinct = false;
  sum.field_type = Some(field_type(SqlType::Float8));
  Ok(
    DagPlan::table_scan(TABLE_ANALYTIC, Vec::new())
      .with_projection(vec![
        column_ref(0, SqlType::Int8),
        column_ref(1, SqlType::Text),
        column_ref(2, SqlType::Int8),
      ])
      .with_aggregation(vec![group], vec![sum], true),
  )
}

/// Partitioned `TopN` plan: highest score per group.
fn topn_plan() -> Result<DagPlan> {
  Ok(DagPlan::table_scan(TABLE_ANALYTIC, Vec::new()).with_top_n(
    vec![order_by(column_ref(2, SqlType::Int8), true)],
    TOP_N_LIMIT,
    vec![order_by(column_ref(0, SqlType::Int8), false)],
  ))
}

/// Vector `ORDER BY emb <=> $1 LIMIT 10` plan.
fn vector_plan(query: &[f32], limit: u64) -> Result<DagPlan> {
  let distance = vector_distance(
    FuncId::VecL2Distance,
    column_ref(2, SqlType::Vector),
    vector_literal(query)?,
  )?;
  Ok(DagPlan::table_scan(TABLE_VECTOR, Vec::new()).with_top_n(
    vec![order_by(distance, false)],
    limit,
    Vec::new(),
  ))
}

/// Client-side aggregation over pulled rows.
fn local_aggregate(batch: &CoprBatch) -> Vec<(i64, i64)> {
  let mut map: BTreeMap<i64, i64> = BTreeMap::new();
  for row in batch.row_li_iter() {
    let group = row.col_li.first().and_then(CoprValue::as_i64);
    let score = row.col_li.get(2).and_then(CoprValue::as_i64);
    if let (Some(group), Some(score)) = (group, score) {
      *map.entry(group).or_default() += score;
    }
  }
  map.into_iter().collect()
}

/// Client-side partitioned TopN over pulled rows.
///
/// Returns the surviving `(group, score)` pairs so the pushdown result can be
/// compared row-for-row instead of only by count.
fn local_topn(batch: &CoprBatch) -> Vec<(i64, i64)> {
  let mut map: BTreeMap<i64, Vec<i64>> = BTreeMap::new();
  for row in batch.row_li_iter() {
    let group = row.col_li.first().and_then(CoprValue::as_i64);
    let score = row.col_li.get(2).and_then(CoprValue::as_i64);
    if let (Some(group), Some(score)) = (group, score) {
      map.entry(group).or_default().push(score);
    }
  }
  let mut kept = Vec::with_capacity(map.len().saturating_mul(TOP_N_LIMIT as usize));
  for (group, mut score_li) in map {
    score_li.sort_unstable_by(|left, right| right.cmp(left));
    score_li.truncate(TOP_N_LIMIT as usize);
    kept.extend(score_li.into_iter().map(|score| (group, score)));
  }
  kept
}

/// Orders `(group, score)` pairs the way both TopN implementations emit them.
fn sort_key(left: &(i64, i64), right: &(i64, i64)) -> Ordering {
  left.0.cmp(&right.0).then_with(|| right.1.cmp(&left.1))
}

/// Client-side L2 nearest neighbours.
fn local_vector(batch: &CoprBatch, query: &[f32], limit: usize) -> Vec<Vec<u8>> {
  let mut scored: Vec<(f32, &[u8])> = Vec::with_capacity(batch.row_cnt());
  for row in batch.row_li_iter() {
    let Some(CoprValue::Vector(embedding)) = row.col_li.get(2) else {
      continue;
    };
    let mut sum = 0.0_f32;
    for (left, right) in embedding.iter().zip(query) {
      let delta = left - right;
      sum = delta.mul_add(delta, sum);
    }
    scored.push((sum, row.handle));
  }
  scored.sort_by(|left, right| left.0.total_cmp(&right.0));
  scored
    .iter()
    .take(limit)
    .map(|(_, handle)| handle.to_vec())
    .collect()
}

/// Compares the pushdown group sums with the client-side fold.
fn aggregate_matches(batch: &CoprBatch, local_li: &[(i64, i64)]) -> bool {
  if batch.row_cnt() != local_li.len() {
    return false;
  }
  for (group, sum) in local_li {
    let Some(row) = batch
      .row_li_iter()
      .find(|row| row.col_li.first().and_then(CoprValue::as_i64) == Some(*group))
    else {
      return false;
    };
    let Some(pushdown) = row.col_li.get(1).and_then(CoprValue::as_f64) else {
      return false;
    };
    if (pushdown - *sum as f64).abs() > 1e-9 {
      return false;
    }
  }
  true
}

/// Drains every page of one coprocessor stream into a single batch.
async fn drain_batch(copr: &CoprClient<MockTiKvClient>, run: CoprRun<'_>) -> Result<CoprBatch> {
  let mut stream = copr.open_stream(run);
  let mut out: Option<CoprBatch> = None;
  while let Some(page) = stream
    .next_page(TimeoutBudget::empty(), Instant::now())
    .await?
  {
    match out.as_mut() {
      Some(acc) => {
        acc.region_cnt = acc.region_cnt.saturating_add(page.region_cnt);
        acc.merge(page)?;
      }
      None => out = Some(page),
    }
  }
  Ok(out.unwrap_or_default())
}

/// Runs one coprocessor plan and records its latency.
async fn measure_plan(
  copr: &CoprClient<MockTiKvClient>,
  plan: &DagPlan,
  opt: CoprOpt,
  sample_cnt: usize,
  hist: &mut Hist,
) -> Result<CoprBatch> {
  let mut last = CoprBatch::default();
  for _ in 0..sample_cnt {
    let begin = Instant::now();
    let batch = drain_batch(copr, run_of(plan, opt)).await?;
    hist.record_duration(begin.elapsed())?;
    last = batch;
  }
  Ok(last)
}

/// Pull plan used by both client-side fallbacks.
fn pull_plan() -> DagPlan {
  DagPlan::table_scan(TABLE_ANALYTIC, Vec::new()).with_projection(vec![
    column_ref(0, SqlType::Int8),
    column_ref(1, SqlType::Text),
    column_ref(2, SqlType::Int8),
  ])
}

/// Samples per coprocessor plan.
fn sample_cnt(scale: Scale) -> usize {
  if scale.htap_row_cnt <= 1_024 { 8 } else { 32 }
}

/// Runs every HTAP comparison and records the results.
///
/// # Errors
///
/// Returns a mock KV, expression or histogram failure.
pub async fn run(report: &mut BenchReport, scale: Scale) -> Result<HtapOut> {
  let cluster = MockCluster::new();
  let codec = cluster.codec("anydb")?;
  cluster.seed_table(
    TABLE_ANALYTIC,
    analytic_row_li(scale.htap_row_cnt, scale.htap_group_cnt),
  );
  cluster.seed_table(
    TABLE_VECTOR,
    vector_row_li(scale.vector_row_cnt, scale.vector_dim),
  );
  let client = MockTiKvClient::new(cluster.clone(), codec.clone());
  let copr = CoprClient::new(client);
  let sample_total = sample_cnt(scale);

  let mut agg_on_hist = Hist::new()?;
  let agg_on_batch = measure_plan(
    &copr,
    &agg_plan()?,
    CoprOpt::new(),
    sample_total,
    &mut agg_on_hist,
  )
  .await?;

  let pull = pull_plan();
  let mut agg_off_hist = Hist::new()?;
  let base = begin_peak();
  let mut agg_row_cnt = 0_usize;
  let mut pulled_row_cnt = 0_usize;
  let mut local_agg_li = Vec::new();
  for _ in 0..sample_total {
    let begin = Instant::now();
    let batch = drain_batch(&copr, run_of(&pull, CoprOpt::new())).await?;
    pulled_row_cnt = batch.row_cnt();
    local_agg_li = local_aggregate(&batch);
    agg_row_cnt = local_agg_li.len();
    agg_off_hist.record_duration(begin.elapsed())?;
  }
  let agg_off_peak = peak_since(base);

  let mut topn_on_hist = Hist::new()?;
  let topn_on_batch = measure_plan(
    &copr,
    &topn_plan()?,
    CoprOpt::new(),
    sample_total,
    &mut topn_on_hist,
  )
  .await?;

  let mut topn_off_hist = Hist::new()?;
  let base = begin_peak();
  let mut kept_li = Vec::new();
  for _ in 0..sample_total {
    let begin = Instant::now();
    let batch = drain_batch(&copr, run_of(&pull, CoprOpt::new())).await?;
    kept_li = local_topn(&batch);
    topn_off_hist.record_duration(begin.elapsed())?;
  }
  let topn_off_peak = peak_since(base);
  let kept_cnt = kept_li.len();

  let query = embedding(0, scale.vector_dim);
  let mut vector_on_hist = Hist::new()?;
  let vector_on_batch = measure_plan(
    &copr,
    &vector_plan(&query, 10)?,
    CoprOpt::new(),
    sample_total,
    &mut vector_on_hist,
  )
  .await?;

  let vector_pull = DagPlan::table_scan(TABLE_VECTOR, Vec::new()).with_projection(vec![
    column_ref(0, SqlType::Int8),
    column_ref(1, SqlType::Int8),
    column_ref(2, SqlType::Vector),
  ]);
  let mut vector_off_hist = Hist::new()?;
  let base = begin_peak();
  let mut local_nearest = Vec::new();
  for _ in 0..sample_total {
    let begin = Instant::now();
    let batch = drain_batch(&copr, run_of(&vector_pull, CoprOpt::new())).await?;
    local_nearest = local_vector(&batch, &query, 10);
    vector_off_hist.record_duration(begin.elapsed())?;
  }
  let vector_off_peak = peak_since(base);

  let agg_on = agg_on_hist.summary();
  let agg_off = agg_off_hist.summary();
  let topn_on = topn_on_hist.summary();
  let topn_off = topn_off_hist.summary();
  let vector_on = vector_on_hist.summary();
  let vector_off = vector_off_hist.summary();

  report.push(
    DIM,
    "agg_pushdown_p50",
    agg_on.p50_us,
    "us",
    "partial aggregation in TiKV",
  );
  report.push(DIM, "agg_pushdown_p99", agg_on.p99_us, "us", String::new());
  report.push(
    DIM,
    "agg_local_p50",
    agg_off.p50_us,
    "us",
    "full pull + client fold",
  );
  report.push(DIM, "agg_local_p99", agg_off.p99_us, "us", String::new());
  report.push(
    DIM,
    "agg_result_row_cnt",
    agg_row_cnt as f64,
    "row",
    "groups returned",
  );
  report.push(
    DIM,
    "agg_pulled_row_cnt",
    pulled_row_cnt as f64,
    "row",
    "rows crossing the wire",
  );
  report.push(
    DIM,
    "partition_topn_pushdown_p50",
    topn_on.p50_us,
    "us",
    "BatchPartitionTopN",
  );
  report.push(
    DIM,
    "partition_topn_local_p50",
    topn_off.p50_us,
    "us",
    "local window sort",
  );
  report.push(
    DIM,
    "partition_topn_kept",
    kept_cnt as f64,
    "row",
    "rows after local TopN",
  );
  report.push(
    DIM,
    "vector_pushdown_p50",
    vector_on.p50_us,
    "us",
    "1536-dim distance TopN",
  );
  report.push(
    DIM,
    "vector_pushdown_p99",
    vector_on.p99_us,
    "us",
    String::new(),
  );
  report.push(
    DIM,
    "vector_local_p50",
    vector_off.p50_us,
    "us",
    "pull + client distance",
  );
  report.push(
    DIM,
    "vector_dim",
    scale.vector_dim as f64,
    "dim",
    String::new(),
  );
  report.push(
    DIM,
    "vector_row_cnt",
    scale.vector_row_cnt as f64,
    "row",
    String::new(),
  );
  report.push(
    DIM,
    "agg_local_peak_heap",
    agg_off_peak as f64,
    "B",
    String::new(),
  );
  report.push(
    DIM,
    "topn_local_peak_heap",
    topn_off_peak as f64,
    "B",
    String::new(),
  );
  report.push(
    DIM,
    "vector_local_peak_heap",
    vector_off_peak as f64,
    "B",
    String::new(),
  );

  report.push_ablation(AblationSpec {
    dimension: DIM,
    variant: "pushdown_on",
    metric: "agg_p50_us",
    value: agg_on.p50_us,
    unit: "us",
    baseline: agg_on.p50_us,
    note: "baseline",
  });
  report.push_ablation(AblationSpec {
    dimension: DIM,
    variant: "pushdown_off",
    metric: "agg_p50_us",
    value: agg_off.p50_us,
    unit: "us",
    baseline: agg_on.p50_us,
    note: "client-side fold",
  });
  report.push_ablation(AblationSpec {
    dimension: DIM,
    variant: "vector_pushdown_on",
    metric: "p50_us",
    value: vector_on.p50_us,
    unit: "us",
    baseline: vector_on.p50_us,
    note: "baseline",
  });
  report.push_ablation(AblationSpec {
    dimension: DIM,
    variant: "vector_pushdown_off",
    metric: "p50_us",
    value: vector_off.p50_us,
    unit: "us",
    baseline: vector_on.p50_us,
    note: "client-side distance",
  });

  let cache_plan = pull_plan();
  let cold_opt = CoprOpt {
    is_cache_enabled: false,
    paging_size: 64,
    ..CoprOpt::new()
  };
  let cache_opt = CoprOpt {
    is_cache_enabled: true,
    paging_size: 64,
    ..CoprOpt::new()
  };
  let mut cold_hist = Hist::new()?;
  let cold = measure_plan(&copr, &cache_plan, cold_opt, 1, &mut cold_hist).await?;
  let mut warm_hist = Hist::new()?;
  let warm = measure_plan(&copr, &cache_plan, cache_opt, sample_total, &mut warm_hist).await?;
  let cache_hit = warm.is_cache_hit;
  let warm_call_cnt = cluster
    .copr_call_li()
    .iter()
    .rev()
    .take(sample_total)
    .filter(|call| call.is_cache_enabled && call.single_region)
    .count();
  let cache_hit_rate = warm_call_cnt as f64 / sample_total as f64;
  report.push(
    DIM,
    "copcache_hit_rate",
    cache_hit_rate,
    "ratio",
    "mock advertises a hit whenever enabled",
  );
  report.push(
    DIM,
    "copcache_cold_p50",
    cold_hist.summary().p50_us,
    "us",
    "cache disabled",
  );
  report.push(
    DIM,
    "copcache_warm_p50",
    warm_hist.summary().p50_us,
    "us",
    "cache advertised",
  );
  report.push(
    DIM,
    "copcache_cold_rtt",
    cold.rtt_us as f64,
    "us",
    "response RTT details",
  );
  report.push(
    DIM,
    "copcache_hit",
    f64::from(u8::from(cache_hit)),
    "bool",
    String::new(),
  );
  report.check(
    "copcache_hit_rate",
    cache_hit_rate > 0.95,
    format!("{:.1}% warm single-region calls", cache_hit_rate * 100.0),
  );

  let paging_copr = CoprClient::new(MockTiKvClient::new(cluster.clone(), codec.clone()));
  let mut page_small = Hist::new()?;
  let mut page_large = Hist::new()?;
  let call_cnt_before = cluster.copr_call_li().len();
  let small = measure_plan(
    &paging_copr,
    &cache_plan,
    CoprOpt {
      is_cache_enabled: false,
      paging_size: 64,
      ..CoprOpt::new()
    },
    sample_total,
    &mut page_small,
  )
  .await?;
  let large = measure_plan(
    &paging_copr,
    &cache_plan,
    CoprOpt {
      is_cache_enabled: false,
      paging_size: 1_024,
      ..CoprOpt::new()
    },
    sample_total,
    &mut page_large,
  )
  .await?;
  report.push(
    DIM,
    "paging_small_p50",
    page_small.summary().p50_us,
    "us",
    "requested 64 rows",
  );
  report.push(
    DIM,
    "paging_large_p50",
    page_large.summary().p50_us,
    "us",
    "requested 1024; adaptive window may clamp",
  );
  report.push(
    DIM,
    "paging_calls",
    cluster.copr_call_li().len().saturating_sub(call_cnt_before) as f64,
    "call",
    String::new(),
  );
  let mut pushdown_topn_li: Vec<(i64, i64)> = topn_on_batch
    .row_li_iter()
    .filter_map(|row| {
      let group = row.col_li.first().and_then(CoprValue::as_i64)?;
      let score = row.col_li.get(2).and_then(CoprValue::as_i64)?;
      Some((group, score))
    })
    .collect();
  pushdown_topn_li.sort_unstable_by(sort_key);
  kept_li.sort_unstable_by(sort_key);
  report.check(
    "topn_pushdown_prunes",
    !kept_li.is_empty() && pushdown_topn_li == kept_li,
    format!(
      "pushdown {} rows vs local {} rows, partition/score equal {}",
      pushdown_topn_li.len(),
      kept_li.len(),
      pushdown_topn_li == kept_li
    ),
  );
  report.check(
    "paging_requested_size",
    small.paging_size == 64 && large.paging_size > small.paging_size && large.paging_size <= 1_024,
    format!("{} / {}", small.paging_size, large.paging_size),
  );

  let split_key = codec.pack_key(b"h-mid");
  let split = cluster.split_region(&split_key);
  let region_call_cnt_before = cluster.copr_call_li().len();
  let mut region_hist = Hist::new()?;
  let region_batch =
    measure_plan(&copr, &pull, CoprOpt::new(), sample_total, &mut region_hist).await?;
  let region_call_li = cluster.copr_call_li();
  let batched_task_cnt = region_call_li
    .iter()
    .skip(region_call_cnt_before)
    .filter(|call| !call.single_region)
    .map(|call| call.task_cnt)
    .sum::<usize>();
  report.push(
    DIM,
    "region_bucket_region_cnt",
    region_batch.region_cnt as f64,
    "region",
    String::new(),
  );
  report.push(
    DIM,
    "region_bucket_task_cnt",
    batched_task_cnt as f64,
    "task",
    "StoreBatchTask groups",
  );
  report.check(
    "region_bucket_split",
    split.is_some() && region_batch.region_cnt >= 2,
    format!("split={split:?}, regions={}", region_batch.region_cnt),
  );

  let mut read_hist = Hist::new()?;
  let mut read_row_cnt = 0_usize;
  for (index, mode) in [ReadMode::Leader, ReadMode::Follower, ReadMode::RcCheckTs]
    .into_iter()
    .enumerate()
  {
    let key = format!("ablate:{index}").into_bytes();
    let start_ts = cluster.tso_one();
    let commit_ts = cluster.tso_one();
    cluster.commit_write(
      vec![(codec.pack_key(&key), Some(b"v".to_vec()))],
      start_ts,
      commit_ts,
      0,
    );
    let mut cfg = TxnCfg::new();
    cfg.read_mode = mode;
    let txn = begin_mock(cluster.clone(), codec.clone(), cfg, TimeoutBudget::empty()).await?;
    let begin = Instant::now();
    let value = txn.get(&key).await?;
    read_hist.record_duration(begin.elapsed())?;
    read_row_cnt += usize::from(value.is_some());
  }
  report.push(
    DIM,
    "replica_read_modes",
    read_row_cnt as f64,
    "mode",
    "leader/follower/rc-check-ts",
  );
  report.push(
    DIM,
    "replica_read_p50",
    read_hist.summary().p50_us,
    "us",
    String::new(),
  );

  let nearest = vector_on_batch
    .row(0)
    .map(|row| row.handle.to_vec())
    .unwrap_or_default();
  let pushdown_nearest: Vec<Vec<u8>> = vector_on_batch
    .row_li_iter()
    .map(|row| row.handle.to_vec())
    .collect();
  report.check(
    "vector_pushdown_matches_local",
    !pushdown_nearest.is_empty() && pushdown_nearest == local_nearest,
    format!(
      "pushdown {} rows, local {} rows",
      pushdown_nearest.len(),
      local_nearest.len()
    ),
  );
  report.check(
    "htap_pushdown_reduces_rows",
    pulled_row_cnt == scale.htap_row_cnt && agg_on_batch.row_cnt() == local_agg_li.len(),
    format!(
      "pushdown {} rows vs pull {pulled_row_cnt}",
      agg_on_batch.row_cnt()
    ),
  );
  report.check(
    "htap_pushdown_aggregate",
    aggregate_matches(&agg_on_batch, &local_agg_li),
    "pushdown sums equal the client fold",
  );

  Ok(HtapOut {
    agg_on,
    agg_off,
    topn_on,
    topn_off,
    vector_on,
    vector_off,
    pulled_row_cnt,
    cache_hit,
    vector_nearest: nearest,
    analytic_row_cnt: scale.htap_row_cnt,
  })
}
