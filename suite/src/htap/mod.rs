//! HTAP scan pushdown, vector TopN and storage-layer mechanism ablations.
//!
//! Compares projected storage-scan pushdown (`TableScanExec` projecting only
//! referenced columns) against full-row pull (`TableScanExec` materializing all
//! columns before local aggregation / TopN / vector scoring) over [`MockKvCluster`].

mod fixture;

use std::{rc::Rc, time::Instant};

use anydb_base::{ColId, Tso};
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_pg_engine::{AnyDbConfig, AnyDbInstance, EngineCtx, cdc_feed::BackgroundCdcFeed};
use anydb_plugin_core::PluginSet;
use anydb_spi_kv::{KeyRange, KvStore, WriteCond, WriteItem, WriteOp};
use anydb_spi_type::SqlType;
use anydb_store::TableStore;
use anydb_tenant::TenantPlane;
use fixture::{
  aggregate_matches, analytic_meta, diag, embedding, local_aggregate, local_topn,
  nearest_vector_handles, pull_analytic, pull_vector, run_agg_on, run_topn_on, sample_cnt,
  seed_analytic, seed_vector, sort_key, vector_meta,
};

use crate::{
  alloc::{begin_peak, peak_since},
  error::{Error, Result},
  hist::{Hist, LatSummary},
  report::{AblationSpec, BenchReport},
  scale::Scale,
};

/// Report dimension name.
pub const DIM: &str = "htap";

/// Measured HTAP results shared with the regression tests.
#[derive(Debug, Clone)]
pub struct HtapOut {
  /// Projected aggregation pipeline latency.
  pub agg_on: LatSummary,
  /// Full-row client-side aggregation latency.
  pub agg_off: LatSummary,
  /// Projected `SortedExec` + client-side partition limit latency.
  pub topn_on: LatSummary,
  /// Full-row client-side partitioned TopN latency.
  pub topn_off: LatSummary,
  /// Projected vector TopN latency.
  pub vector_on: LatSummary,
  /// Full-row client-side vector latency.
  pub vector_off: LatSummary,
  /// Rows pulled by the full-row aggregation fallback.
  pub pulled_row_cnt: usize,
  /// Whether the plan cache remained populated with the warmed entry across repeated runs.
  pub cache_hit: bool,
  /// Nearest handle selected by the vector TopN.
  pub vector_nearest: Vec<u8>,
  /// Analytic rows seeded.
  pub analytic_row_cnt: usize,
}

/// Runs every HTAP comparison and records the results.
///
/// # Errors
///
/// Returns a mock KV, executor or histogram failure.
pub async fn run(report: &mut BenchReport, scale: Scale) -> Result<HtapOut> {
  let cluster = MockKvCluster::new();
  let store = cluster.scoped_by_name("anydb")?;
  let analytic_store = TableStore::new(analytic_meta()?, ColId::new(1))?;
  let vector_store = TableStore::new(vector_meta()?, ColId::new(1))?;
  seed_analytic(
    &store,
    &analytic_store,
    scale.htap_row_cnt,
    scale.htap_group_cnt,
  )
  .await?;
  seed_vector(
    &store,
    &vector_store,
    scale.vector_row_cnt,
    scale.vector_dim,
  )
  .await?;
  let sample_total = sample_cnt(scale);

  let mut agg_on_hist = Hist::new()?;
  let mut agg_on_rows = Vec::new();
  for _ in 0..sample_total {
    let begin = Instant::now();
    agg_on_rows = run_agg_on(&store, &analytic_store).await?;
    agg_on_hist.record_duration(begin.elapsed())?;
  }

  let mut agg_off_hist = Hist::new()?;
  let base = begin_peak();
  let mut agg_row_cnt = 0_usize;
  let mut pulled_row_cnt = 0_usize;
  let mut local_agg_li = Vec::new();
  let full_analytic_cols = vec![ColId::new(1), ColId::new(2), ColId::new(3), ColId::new(4)];
  let full_analytic_ty = vec![SqlType::Int8, SqlType::Int8, SqlType::Text, SqlType::Float8];
  for _ in 0..sample_total {
    let begin = Instant::now();
    let batch = pull_analytic(
      &store,
      &analytic_store,
      full_analytic_cols.clone(),
      full_analytic_ty.clone(),
    )
    .await?;
    pulled_row_cnt = batch.len();
    local_agg_li = local_aggregate(&batch);
    agg_row_cnt = local_agg_li.len();
    agg_off_hist.record_duration(begin.elapsed())?;
  }
  let agg_off_peak = peak_since(base);

  let mut topn_on_hist = Hist::new()?;
  let mut pushdown_topn_li = Vec::new();
  for _ in 0..sample_total {
    let begin = Instant::now();
    pushdown_topn_li = run_topn_on(&store, &analytic_store).await?;
    topn_on_hist.record_duration(begin.elapsed())?;
  }

  let mut topn_off_hist = Hist::new()?;
  let base = begin_peak();
  let mut kept_li = Vec::new();
  for _ in 0..sample_total {
    let begin = Instant::now();
    let batch = pull_analytic(
      &store,
      &analytic_store,
      full_analytic_cols.clone(),
      full_analytic_ty.clone(),
    )
    .await?;
    kept_li = local_topn(&batch);
    topn_off_hist.record_duration(begin.elapsed())?;
  }
  let topn_off_peak = peak_since(base);
  let kept_cnt = kept_li.len();

  let query = embedding(0, scale.vector_dim);
  let mut vector_on_hist = Hist::new()?;
  let mut pushdown_nearest = Vec::new();
  for _ in 0..sample_total {
    let begin = Instant::now();
    let rows = pull_vector(
      &store,
      &vector_store,
      vec![ColId::new(1), ColId::new(3)],
      vec![SqlType::Int8, SqlType::Vector],
    )
    .await?;
    pushdown_nearest = nearest_vector_handles(&rows, 1, &query, 10);
    vector_on_hist.record_duration(begin.elapsed())?;
  }

  let mut vector_off_hist = Hist::new()?;
  let base = begin_peak();
  let mut local_nearest = Vec::new();
  for _ in 0..sample_total {
    let begin = Instant::now();
    let rows = pull_vector(
      &store,
      &vector_store,
      vec![ColId::new(1), ColId::new(2), ColId::new(3)],
      vec![SqlType::Int8, SqlType::Int8, SqlType::Vector],
    )
    .await?;
    local_nearest = nearest_vector_handles(&rows, 2, &query, 10);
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
    "projected TableScan + AggregateExec",
  );
  report.push(DIM, "agg_pushdown_p99", agg_on.p99_us, "us", String::new());
  report.push(
    DIM,
    "agg_local_p50",
    agg_off.p50_us,
    "us",
    "full-row pull + local fold",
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
    "rows decoded in full pull",
  );
  report.push(
    DIM,
    "partition_topn_sorted_exec_p50",
    topn_on.p50_us,
    "us",
    "projected TableScan + SortedExec + client partition limit",
  );
  report.push(
    DIM,
    "partition_topn_local_p50",
    topn_off.p50_us,
    "us",
    "full-row pull + local sort",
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
    "projected vector TopN",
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
    "full-row pull + client distance",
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

  report.push_ablation_baseline(AblationSpec {
    dimension: DIM,
    variant: "pushdown_on",
    metric: "agg_p50_us",
    value: agg_on.p50_us,
    unit: "us",
    baseline: agg_on.p50_us,
    note: "baseline",
  });
  report.push_ablation_variant(AblationSpec {
    dimension: DIM,
    variant: "pushdown_off",
    metric: "agg_p50_us",
    value: agg_off.p50_us,
    unit: "us",
    baseline: agg_on.p50_us,
    note: "full-row fold",
  });
  report.push_ablation_baseline(AblationSpec {
    dimension: DIM,
    variant: "vector_pushdown_on",
    metric: "p50_us",
    value: vector_on.p50_us,
    unit: "us",
    baseline: vector_on.p50_us,
    note: "baseline",
  });
  report.push_ablation_variant(AblationSpec {
    dimension: DIM,
    variant: "vector_pushdown_off",
    metric: "p50_us",
    value: vector_off.p50_us,
    unit: "us",
    baseline: vector_on.p50_us,
    note: "full-row distance",
  });

  // Plan cache warmup vs repeated hit latency over the embedded engine.
  let cache_cluster = MockKvCluster::new();
  let cache_codec = cache_cluster.register_keyspace("anydb")?;
  let cache_client = cache_cluster.scoped(cache_codec.clone());
  let plane = Rc::new(TenantPlane::new(cache_client.clone())?);
  let engine = EngineCtx::from_backend_with_keyspace_and_plane(
    cache_client,
    cache_codec,
    plane,
    &AnyDbConfig::default(),
  )?;
  let instance: AnyDbInstance<ScopedMemKvStore, TenantPlane<ScopedMemKvStore>, BackgroundCdcFeed> =
    AnyDbInstance::from_engine(AnyDbConfig::default(), engine, &PluginSet::new(), Tso::ZERO).await?;
  let engine_handle = instance.engine_handle();
  let mut session = instance.session()?;
  session
    .execute("CREATE TABLE htap_cache (id int8 PRIMARY KEY, v int8)")
    .await
    .map_err(diag)?;
  session
    .execute("INSERT INTO htap_cache VALUES (1, 42)")
    .await
    .map_err(diag)?;
  let mut cold_hist = Hist::new()?;
  let cold_begin = Instant::now();
  let cold_out = session
    .execute("SELECT v FROM htap_cache WHERE id = 1")
    .await
    .map_err(diag)?;
  cold_hist.record_duration(cold_begin.elapsed())?;
  if cold_out.row_li.len() != 1
    || cold_out.row_li[0].first().and_then(|c| c.as_deref()) != Some(b"42")
  {
    return Err(Error::Input(format!(
      "htap_cache cold query returned unexpected rows: {:?}",
      cold_out.row_li
    )));
  }
  let cached_after_cold = engine_handle.probe().plan_cache_len();
  let mut warm_hist = Hist::new()?;
  for _ in 0..sample_total {
    let begin = Instant::now();
    let warm_out = session
      .execute("SELECT v FROM htap_cache WHERE id = 1")
      .await
      .map_err(diag)?;
    warm_hist.record_duration(begin.elapsed())?;
    if warm_out.row_li.len() != 1
      || warm_out.row_li[0].first().and_then(|c| c.as_deref()) != Some(b"42")
    {
      return Err(Error::Input(format!(
        "htap_cache warm query returned unexpected rows: {:?}",
        warm_out.row_li
      )));
    }
  }
  let cached_after_warm = engine_handle.probe().plan_cache_len();
  let cache_hit = cached_after_cold > 0 && cached_after_warm == cached_after_cold;
  report.push(
    DIM,
    "plan_cache_len",
    cached_after_warm as f64,
    "entry",
    "observable cached plan count after cold/warm pass",
  );
  report.push(
    DIM,
    "plan_cache_cold_p50",
    cold_hist.summary().p50_us,
    "us",
    "first bind + execute",
  );
  report.push(
    DIM,
    "plan_cache_warm_p50",
    warm_hist.summary().p50_us,
    "us",
    "repeated query execution",
  );
  report.push(
    DIM,
    "plan_cache_populated",
    f64::from(u8::from(cache_hit)),
    "bool",
    String::new(),
  );
  report.check(
    "plan_cache_populated",
    cache_hit,
    format!("{cached_after_cold} -> {cached_after_warm} cached plan(s)"),
  );

  let mut page_small = Hist::new()?;
  let mut page_large = Hist::new()?;
  let mut small_cnt = 0_usize;
  let mut large_cnt = 0_usize;
  for _ in 0..sample_total {
    let begin = Instant::now();
    small_cnt = store
      .scan(&KeyRange::forward(Vec::new(), Vec::new(), 64), None, None)
      .await?
      .len();
    page_small.record_duration(begin.elapsed())?;

    let begin = Instant::now();
    large_cnt = store
      .scan(
        &KeyRange::forward(Vec::new(), Vec::new(), 1_024),
        None,
        None,
      )
      .await?
      .len();
    page_large.record_duration(begin.elapsed())?;
  }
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
    "requested 1024 rows",
  );
  pushdown_topn_li.sort_unstable_by(sort_key);
  kept_li.sort_unstable_by(sort_key);
  report.check(
    "sorted_exec_partition_limit",
    !kept_li.is_empty() && pushdown_topn_li == kept_li,
    format!(
      "sorted_exec {} rows vs local {} rows, partition/score equal {}",
      pushdown_topn_li.len(),
      kept_li.len(),
      pushdown_topn_li == kept_li
    ),
  );
  report.check(
    "paging_requested_size",
    small_cnt == 64 && large_cnt > small_cnt && large_cnt <= 1_024,
    format!("{small_cnt} / {large_cnt}"),
  );

  let mut read_hist = Hist::new()?;
  let mut read_row_cnt = 0_usize;
  for index in 0..3 {
    let key = format!("ablate:{index}").into_bytes();
    let fence = store.shard_fence(&key)?;
    let commit_ts = store
      .write_batch(
        &[fence],
        &[WriteItem {
          key: key.clone(),
          op: WriteOp::Put(b"v".to_vec()),
          cond: WriteCond::None,
        }],
        None,
      )
      .await?;
    let begin = Instant::now();
    let value = if index == 0 {
      store.get(&key, Some(commit_ts), None).await?
    } else {
      store.get(&key, None, None).await?
    };
    read_hist.record_duration(begin.elapsed())?;
    read_row_cnt += usize::from(value.is_some());
  }
  report.push(
    DIM,
    "snapshot_read_modes",
    read_row_cnt as f64,
    "mode",
    "explicit ts / latest snapshot",
  );
  report.push(
    DIM,
    "snapshot_read_p50",
    read_hist.summary().p50_us,
    "us",
    String::new(),
  );

  let nearest = pushdown_nearest.first().cloned().unwrap_or_default();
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
    pulled_row_cnt == scale.htap_row_cnt && agg_on_rows.len() == local_agg_li.len(),
    format!(
      "pushdown {} rows vs pull {pulled_row_cnt}",
      agg_on_rows.len()
    ),
  );
  report.check(
    "htap_pushdown_aggregate",
    aggregate_matches(&agg_on_rows, &local_agg_li),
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
