//! Live `ClickBench` comparator orchestration.
//!
//! Both targets receive identical deterministic rows and execute the selected
//! queries in official order (or `anydbd` runs alone against a prior paired
//! TiDB baseline JSON report). The first execution of each query is the cold
//! sample; the remaining repetitions form the warm distribution.

use crate::{
  clickbench::{
    baseline::{ClickBenchTiDbBaseline, load_tidb_baseline},
    client::Client,
    config::ClickBenchConfig,
    measure::measure_query,
    query::catalog,
    report::ClickBenchReport,
    schema,
  },
  error::{Error, Result},
  target::Target,
};

/// Runs the complete comparator against both live endpoints, or against an
/// offline TiDB baseline when `config.tidb_baseline` is set.
///
/// The seeded table is dropped afterwards unless `config.cleanup` is false or
/// `config.reuse_data` is true.
///
/// # Errors
///
/// Returns a connection, seeding, query, histogram or report failure.
pub fn run(config: &ClickBenchConfig) -> Result<ClickBenchReport> {
  config.validate()?;
  if let Some(baseline_path) = &config.tidb_baseline {
    let mut baseline = load_tidb_baseline(baseline_path)?;
    if baseline.row_cnt != config.row_cnt {
      return Err(Error::Input(format!(
        "clickbench baseline {} has row_cnt {}, expected {}",
        baseline_path.display(),
        baseline.row_cnt,
        config.row_cnt
      )));
    }
    let mut anydb = Client::connect(&config.client_cfg(Target::AnyDb))?;
    let result = measure_with_baseline(config, &mut anydb, &mut baseline);
    if config.cleanup && !config.reuse_data {
      let _ = anydb.execute(schema::cleanup_sql());
    }
    anydb.close();
    return result;
  }
  let mut anydb = Client::connect(&config.client_cfg(Target::AnyDb))?;
  let mut tidb = Client::connect(&config.client_cfg(Target::TiDb))?;
  let result = measure_all(config, &mut anydb, &mut tidb);
  if config.cleanup && !config.reuse_data {
    let _ = anydb.execute(schema::cleanup_sql());
    let _ = tidb.execute(schema::cleanup_sql());
  }
  anydb.close();
  tidb.close();
  result
}

/// Seeds `anydbd` when requested and compares every selected query against `baseline`.
fn measure_with_baseline(
  config: &ClickBenchConfig,
  anydb: &mut Client,
  baseline: &mut ClickBenchTiDbBaseline,
) -> Result<ClickBenchReport> {
  if !config.reuse_data {
    seed(anydb, Target::AnyDb, config)?;
  }
  let anydb_query_li = catalog(Target::AnyDb)?;
  let selected_li = config.selected_query_li();
  let mut report = ClickBenchReport::new(config);
  for idx in selected_li {
    let pos = usize::from(idx) - 1;
    let anydb_query = anydb_query_li[pos];
    let tidb_sample = baseline.sample_map.remove(&idx).ok_or_else(|| {
      Error::Input(format!(
        "clickbench baseline lacks TiDB sample for Q{idx}"
      ))
    })?;
    let anydb_sample = measure_query(anydb, Target::AnyDb, anydb_query, config.warm_cnt)?;
    report.push_pair(anydb_sample, tidb_sample)?;
  }
  report.finish();
  Ok(report)
}

/// Seeds both targets when requested and measures every selected query pair.
fn measure_all(
  config: &ClickBenchConfig,
  anydb: &mut Client,
  tidb: &mut Client,
) -> Result<ClickBenchReport> {
  if !config.reuse_data {
    seed(anydb, Target::AnyDb, config)?;
    seed(tidb, Target::TiDb, config)?;
  }
  let anydb_query_li = catalog(Target::AnyDb)?;
  let tidb_query_li = catalog(Target::TiDb)?;
  let selected_li = config.selected_query_li();
  let mut report = ClickBenchReport::new(config);
  for idx in selected_li {
    let pos = usize::from(idx) - 1;
    let anydb_query = anydb_query_li[pos];
    let tidb_query = tidb_query_li[pos];
    let anydb_sample = measure_query(anydb, Target::AnyDb, anydb_query, config.warm_cnt)?;
    let tidb_sample = measure_query(tidb, Target::TiDb, tidb_query, config.warm_cnt)?;
    report.push_pair(anydb_sample, tidb_sample)?;
  }
  report.finish();
  Ok(report)
}

/// Creates the table and loads the deterministic dataset on one target.
fn seed(client: &mut Client, target: Target, config: &ClickBenchConfig) -> Result<()> {
  client.execute(schema::cleanup_sql())?;
  client.execute(schema::schema_sql(target))?;
  let mut row_start = 0_u64;
  while row_start < config.row_cnt {
    let row_cnt = config.chunk_row_cnt.min(config.row_cnt - row_start);
    client.execute(&schema::insert_sql(row_start, row_cnt))?;
    row_start += row_cnt;
  }
  let analyze = if target.is_pg() {
    "ANALYZE hits"
  } else {
    "ANALYZE TABLE hits"
  };
  client.execute(analyze)?;
  Ok(())
}
