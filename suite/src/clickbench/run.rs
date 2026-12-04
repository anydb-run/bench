//! Live `ClickBench` comparator orchestration.
//!
//! Both targets receive identical deterministic rows and execute all 43
//! queries in official order. The first execution of each query is the cold
//! sample; the remaining repetitions form the warm distribution.

use crate::{
  clickbench::{
    client::Client, config::ClickBenchConfig, measure::measure_query, query::catalog,
    report::ClickBenchReport, schema,
  },
  error::Result,
  target::Target,
};

/// Runs the complete comparator against both live endpoints.
///
/// The seeded table is dropped afterwards unless `config.cleanup` is false.
///
/// # Errors
///
/// Returns a connection, seeding, query, histogram or report failure.
pub fn run(config: &ClickBenchConfig) -> Result<ClickBenchReport> {
  config.validate()?;
  let mut anydb = Client::connect(&config.client_cfg(Target::AnyDb))?;
  let mut tidb = Client::connect(&config.client_cfg(Target::TiDb))?;
  let result = measure_all(config, &mut anydb, &mut tidb);
  if config.cleanup {
    let _ = anydb.execute(schema::cleanup_sql());
    let _ = tidb.execute(schema::cleanup_sql());
  }
  anydb.close();
  tidb.close();
  result
}

/// Seeds both targets and measures every query pair.
fn measure_all(
  config: &ClickBenchConfig,
  anydb: &mut Client,
  tidb: &mut Client,
) -> Result<ClickBenchReport> {
  seed(anydb, Target::AnyDb, config)?;
  seed(tidb, Target::TiDb, config)?;
  let anydb_query_li = catalog(Target::AnyDb)?;
  let tidb_query_li = catalog(Target::TiDb)?;
  let mut report = ClickBenchReport::new(config);
  for (anydb_query, tidb_query) in anydb_query_li.iter().zip(tidb_query_li.iter()) {
    let anydb_sample = measure_query(anydb, Target::AnyDb, *anydb_query, config.warm_cnt)?;
    let tidb_sample = measure_query(tidb, Target::TiDb, *tidb_query, config.warm_cnt)?;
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
