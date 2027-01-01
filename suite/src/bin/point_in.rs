//! Live PostgreSQL v3 parameterized point-lookup and `IN`-list benchmark runner.
//!
//! Uses `Parse` / `Bind` / `Execute` / `Sync` over a single authenticated
//! connection to exercise the server's `Prepared` + `PointSelectFastPlan` path.

#[path = "point_in/cli.rs"]
mod cli;
#[path = "point_in/wire.rs"]
mod wire;

use std::{
  io::{self, BufWriter, Write},
  process::ExitCode,
  time::Instant,
};

use anydb_bench::{
  clickbench::client::PgClient,
  hist::Hist,
  persistence::{PgPersistenceProbe, probe_pg_persistence},
  proc_util,
  report::float_value,
};
use cli::{CliAction, CliConfig, USAGE, parse_cli};
use itoa::Buffer;
use sonic_rs::{Array, Object, to_string_pretty};
use wire::{WireBuf, bind_exec_sync, build_lookup_sql, close_stmt, parse_stmt};

/// Target table created and reseeded on every run.
const TABLE_NAME: &str = "point_in_bench";
/// Unique secondary index created when `--unique-idx` is enabled.
const UNIQUE_IDX_NAME: &str = "idx_point_in_u";
/// Rows per batched `INSERT` statement during table seeding.
const SEED_BATCH_ROWS: usize = 256;
/// Fixed seed for repeatable key selection.
const RNG_SEED: u64 = 0x9e37_79b9_7f4a_7c15;

/// Deterministic xorshift64 generator requiring no external crates.
struct XorShift64 {
  state: u64,
}

impl XorShift64 {
  const fn new(seed: u64) -> Self {
    Self {
      state: if seed == 0 { RNG_SEED } else { seed },
    }
  }

  fn next_u64(&mut self) -> u64 {
    let mut val = self.state;
    val ^= val << 13;
    val ^= val >> 7;
    val ^= val << 17;
    self.state = val;
    val
  }
}

/// Measured summary for one `IN`-list size.
struct SizeReport {
  in_size: usize,
  ops: usize,
  warmup: usize,
  elapsed_s: f64,
  qps: f64,
  mean_us: f64,
  p50_us: f64,
  p95_us: f64,
  p99_us: f64,
  p999_us: f64,
  max_us: f64,
  rows_per_op: usize,
}

/// Maps logical row index `id` to the secondary unique-index key value.
#[inline]
fn unique_key_for(id: usize) -> Result<i64, String> {
  let id_i64 = i64::try_from(id).map_err(|err| format!("row id overflow: {err}"))?;
  id_i64
    .checked_mul(2)
    .and_then(|val| val.checked_add(1))
    .ok_or_else(|| format!("unique key overflow for row id {id}"))
}

/// Populates `key_li` with `in_size` keys derived from a random starting slot.
fn fill_keys(
  key_li: &mut [i64],
  rows: usize,
  unique_idx: bool,
  rng: &mut XorShift64,
) -> Result<(), String> {
  let rows_u64 = u64::try_from(rows).map_err(|err| format!("rows overflow: {err}"))?;
  let start = usize::try_from(rng.next_u64() % rows_u64)
    .map_err(|err| format!("key index overflow: {err}"))?;
  for (offset, slot) in key_li.iter_mut().enumerate() {
    let id = (start + offset) % rows;
    *slot = if unique_idx {
      unique_key_for(id)?
    } else {
      i64::try_from(id).map_err(|err| format!("row id overflow: {err}"))?
    };
  }
  Ok(())
}

/// Drops, creates, optionally indexes, and seeds `point_in_bench`.
fn seed_table(client: &mut PgClient, rows: usize, unique_idx: bool) -> Result<(), String> {
  client
    .execute(&format!("DROP TABLE IF EXISTS {TABLE_NAME}"))
    .map_err(|err| err.to_string())?;
  client
    .execute(&format!(
      "CREATE TABLE {TABLE_NAME} (id int8 PRIMARY KEY, u int8 NOT NULL, v text NOT NULL)"
    ))
    .map_err(|err| err.to_string())?;
  if unique_idx {
    client
      .execute(&format!(
        "CREATE UNIQUE INDEX {UNIQUE_IDX_NAME} ON {TABLE_NAME} (u)"
      ))
      .map_err(|err| err.to_string())?;
  }

  let mut sql = String::with_capacity(SEED_BATCH_ROWS * 36);
  let mut itoa_buf = Buffer::new();
  let mut start = 0;
  while start < rows {
    let end = (start + SEED_BATCH_ROWS).min(rows);
    sql.clear();
    sql.push_str("INSERT INTO ");
    sql.push_str(TABLE_NAME);
    sql.push_str(" (id, u, v) VALUES ");
    for id in start..end {
      if id > start {
        sql.push_str(", ");
      }
      let id_i64 = i64::try_from(id).map_err(|err| format!("row id overflow: {err}"))?;
      let u_val = unique_key_for(id)?;
      sql.push('(');
      sql.push_str(itoa_buf.format(id_i64));
      sql.push_str(", ");
      sql.push_str(itoa_buf.format(u_val));
      sql.push_str(", 'row_");
      sql.push_str(itoa_buf.format(id_i64));
      sql.push_str("')");
    }
    client.execute(&sql).map_err(|err| err.to_string())?;
    start = end;
  }
  Ok(())
}

/// Runs warm-up and measurement for a single `in_size`.
fn run_one_size(
  client: &mut PgClient,
  cfg: &CliConfig,
  in_size: usize,
  rng: &mut XorShift64,
) -> Result<SizeReport, String> {
  let col = if cfg.unique_idx { "u" } else { "id" };
  let sql = build_lookup_sql(TABLE_NAME, col, in_size);
  let stmt_name = format!("point_in_{in_size}");
  let expected_rows = in_size.min(cfg.rows);
  let mut buf = WireBuf::new(in_size, expected_rows);

  parse_stmt(client, &stmt_name, &sql, in_size, &mut buf)?;
  if cfg.explicit_txn {
    client.execute("BEGIN").map_err(|err| err.to_string())?;
  }

  let run_res = measure_loop(client, cfg, &stmt_name, &mut buf, rng);

  let commit_res = if cfg.explicit_txn {
    if run_res.is_ok() {
      client
        .execute("COMMIT")
        .map(|_| ())
        .map_err(|err| err.to_string())
    } else {
      let _ = client.execute("ROLLBACK");
      Ok(())
    }
  } else {
    Ok(())
  };
  let _ = close_stmt(client, &stmt_name, &mut buf);
  commit_res?;
  run_res
}

fn measure_loop(
  client: &mut PgClient,
  cfg: &CliConfig,
  stmt_name: &str,
  buf: &mut WireBuf,
  rng: &mut XorShift64,
) -> Result<SizeReport, String> {
  let in_size = buf.key_li.len();
  let expected_rows = in_size.min(cfg.rows);
  for _ in 0..cfg.warmup {
    fill_keys(&mut buf.key_li, cfg.rows, cfg.unique_idx, rng)?;
    let got = bind_exec_sync(client, stmt_name, buf)?;
    if got != expected_rows {
      return Err(format!(
        "in_size={in_size}: warmup expected {expected_rows} rows, got {got}"
      ));
    }
  }

  let mut hist = Hist::new().map_err(|err| err.to_string())?;
  let started = Instant::now();
  for _ in 0..cfg.ops {
    fill_keys(&mut buf.key_li, cfg.rows, cfg.unique_idx, rng)?;
    let begin = Instant::now();
    let got = bind_exec_sync(client, stmt_name, buf)?;
    hist
      .record_duration(begin.elapsed())
      .map_err(|err| err.to_string())?;
    if got != expected_rows {
      return Err(format!(
        "in_size={in_size}: expected {expected_rows} rows, got {got}"
      ));
    }
  }
  let elapsed_s = started.elapsed().as_secs_f64();
  let qps = if elapsed_s <= f64::EPSILON {
    0.0
  } else {
    cfg.ops as f64 / elapsed_s
  };
  let summary = hist.summary();
  let p999_us = hist.quantile_us(0.999);
  Ok(SizeReport {
    in_size,
    ops: cfg.ops,
    warmup: cfg.warmup,
    elapsed_s,
    qps,
    mean_us: summary.mean_us,
    p50_us: summary.p50_us,
    p95_us: summary.p95_us,
    p99_us: summary.p99_us,
    p999_us,
    max_us: summary.max_us,
    rows_per_op: expected_rows,
  })
}

/// Renders the structured JSON report matching `sonic_rs` conventions.
fn render_json(
  cfg: &CliConfig,
  pers: &PgPersistenceProbe,
  report_li: &[SizeReport],
) -> Result<String, String> {
  let mut root = Object::new();
  let endpoint = format!("{}:{}", cfg.pg.host, cfg.pg.port);
  root.insert("benchmark", "point_in");
  root.insert("endpoint", endpoint.as_str());
  root.insert("db", cfg.pg.db.as_str());
  root.insert("rows", cfg.rows as u64);
  root.insert("ops", cfg.ops as u64);
  root.insert("warmup", cfg.warmup as u64);
  root.insert("persistence_tier", pers.tier.as_str());
  root.insert("persistence", pers.to_value());
  root.insert(
    "txn_mode",
    if cfg.explicit_txn {
      "explicit"
    } else {
      "autocommit"
    },
  );
  root.insert(
    "index_mode",
    if cfg.unique_idx {
      "unique_idx"
    } else {
      "primary_key"
    },
  );

  let mut items = Array::new();
  for row in report_li {
    let mut obj = Object::new();
    obj.insert("in_size", row.in_size as u64);
    obj.insert("ops", row.ops as u64);
    obj.insert("warmup", row.warmup as u64);
    obj.insert("rows_per_op", row.rows_per_op as u64);
    obj.insert("elapsed_s", float_value(row.elapsed_s));
    obj.insert("qps", float_value(row.qps));
    obj.insert("mean_us", float_value(row.mean_us));
    obj.insert("p50_us", float_value(row.p50_us));
    obj.insert("p95_us", float_value(row.p95_us));
    obj.insert("p99_us", float_value(row.p99_us));
    obj.insert("p999_us", float_value(row.p999_us));
    obj.insert("max_us", float_value(row.max_us));
    items.push(obj.into_value());
  }
  root.insert("results", items.into_value());
  to_string_pretty(&root.into_value()).map_err(|err| format!("json: {err}"))
}

/// Prints a compact summary table to stdout without using `println!`.
fn write_table(
  cfg: &CliConfig,
  pers: &PgPersistenceProbe,
  report_li: &[SizeReport],
) -> Result<(), String> {
  let mut out = BufWriter::new(io::stdout().lock());
  let txn = if cfg.explicit_txn {
    "explicit"
  } else {
    "autocommit"
  };
  let index = if cfg.unique_idx {
    "unique_idx"
  } else {
    "primary_key"
  };
  writeln!(
    out,
    "point_in endpoint={}:{} db={} rows={} ops={} warmup={} txn={} index={} persistence_tier={} fsync={} synchronous_commit={}",
    cfg.pg.host,
    cfg.pg.port,
    cfg.pg.db,
    cfg.rows,
    cfg.ops,
    cfg.warmup,
    txn,
    index,
    pers.tier.as_str(),
    pers.fsync,
    pers.synchronous_commit
  )
  .map_err(|err| format!("stdout: {err}"))?;
  writeln!(
    out,
    "{:>8} {:>12} {:>10} {:>10} {:>10} {:>10} {:>10} {:>10}",
    "in_size", "QPS", "mean_us", "p50_us", "p95_us", "p99_us", "p999_us", "max_us"
  )
  .map_err(|err| format!("stdout: {err}"))?;
  for row in report_li {
    writeln!(
      out,
      "{:>8} {:>12.1} {:>10.2} {:>10.2} {:>10.2} {:>10.2} {:>10.2} {:>10.2}",
      row.in_size,
      row.qps,
      row.mean_us,
      row.p50_us,
      row.p95_us,
      row.p99_us,
      row.p999_us,
      row.max_us
    )
    .map_err(|err| format!("stdout: {err}"))?;
  }
  out.flush().map_err(|err| format!("stdout: {err}"))
}

fn real_main() -> Result<(), String> {
  let cfg = match parse_cli()? {
    CliAction::Help => {
      let mut out = BufWriter::new(io::stdout().lock());
      out
        .write_all(USAGE.as_bytes())
        .map_err(|err| format!("stdout: {err}"))?;
      out.flush().map_err(|err| format!("stdout: {err}"))?;
      return Ok(());
    }
    CliAction::Run(cfg) => *cfg,
  };
  let pers = probe_pg_persistence(&cfg.pg, cfg.persistence_tier)?;
  proc_util::progress(Some("point_in"), &pers.summary_line());
  let mut client = PgClient::connect(&cfg.pg).map_err(|err| err.to_string())?;
  let res = (|| -> Result<Vec<SizeReport>, String> {
    seed_table(&mut client, cfg.rows, cfg.unique_idx)?;
    let mut rng = XorShift64::new(RNG_SEED);
    let mut report_li = Vec::with_capacity(cfg.in_size_li.len());
    for &in_size in &cfg.in_size_li {
      report_li.push(run_one_size(&mut client, &cfg, in_size, &mut rng)?);
    }
    Ok(report_li)
  })();
  client.close();
  let report_li = res?;
  write_table(&cfg, &pers, &report_li)?;
  if let Some(path) = cfg.json_path.as_deref() {
    let json = render_json(&cfg, &pers, &report_li)?;
    proc_util::write_file(path, json.as_bytes())?;
    proc_util::progress(Some("point_in"), &format!("wrote {path}"));
  }
  Ok(())
}

fn main() -> ExitCode {
  match real_main() {
    Ok(()) => ExitCode::SUCCESS,
    Err(message) => {
      let mut out = BufWriter::new(io::stderr().lock());
      let _ = writeln!(out, "point_in: {message}");
      let _ = out.flush();
      ExitCode::FAILURE
    }
  }
}
