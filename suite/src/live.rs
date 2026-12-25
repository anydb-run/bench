//! Optional live PostgreSQL endpoint path selected by `ANYDB_BENCH_LIVE=1`.
//!
//! The deterministic mock cluster is the default because it isolates client
//! CPU from storage and network noise. When an operator enables
//! `ANYDB_BENCH_LIVE=1` (with optional `ANYDB_BENCH_ENDPOINT`), this module
//! connects over the real PostgreSQL v3 wire protocol using [`PgClient`] and
//! executes live SQL point-get and range-scan queries.

use std::{env, time::Instant};

use crate::{
  clickbench::client::{ClientCfg, PgClient},
  error::{Error, Result},
  hist::{Hist, LatSummary},
  report::BenchReport,
  scale::Scale,
  target::Target,
  tpcc::config::{DEFAULT_ANYDB_DB, DEFAULT_ANYDB_PASSWORD, DEFAULT_ANYDB_USER, DEFAULT_HOST},
};

/// Report dimension name.
pub const DIM: &str = "live_oltp";

/// Live point-get and range-scan results.
#[derive(Debug, Clone)]
pub struct LiveOut {
  /// Autocommit point get.
  pub point_get: LatSummary,
  /// Point gets per second.
  pub point_get_tps: f64,
  /// Range scan.
  pub range_scan: LatSummary,
  /// Rows seeded.
  pub row_cnt: usize,
}

/// Parses an endpoint string (`host`, `host:port`, `[::1]:port`, or `postgres://...`)
/// into `(host, port, user, password, db)` with defaults for live PG runs.
fn resolve_pg_cfg(raw: &str) -> Result<ClientCfg> {
  let trimmed = raw.trim();
  let mut host = String::from(DEFAULT_HOST);
  let mut port = Target::AnyDb.port();
  let mut db = env::var("ANYDB_BENCH_DB").unwrap_or_else(|_| String::from(DEFAULT_ANYDB_DB));
  let mut user = env::var("ANYDB_BENCH_USER").unwrap_or_else(|_| String::from(DEFAULT_ANYDB_USER));
  let mut password = env::var("ANYDB_BENCH_PASSWORD")
    .or_else(|_| env::var("ANYDB_PASSWORD"))
    .unwrap_or_else(|_| String::from(DEFAULT_ANYDB_PASSWORD));

  if !trimmed.is_empty() {
    let body = trimmed
      .strip_prefix("postgresql://")
      .or_else(|| trimmed.strip_prefix("postgres://"))
      .unwrap_or(trimmed);
    let (authority, path_part) = match body.split_once('/') {
      Some((auth, path)) => (auth, Some(path)),
      None => (body, None),
    };
    if let Some(path) = path_part {
      let db_name = path.split('?').next().unwrap_or("").trim();
      if !db_name.is_empty() {
        db = db_name.to_owned();
      }
    }
    let host_port = match authority.rsplit_once('@') {
      Some((creds, hp)) => {
        if let Some((u, p)) = creds.split_once(':') {
          if !u.is_empty() {
            user = u.to_owned();
          }
          password = p.to_owned();
        } else if !creds.is_empty() {
          user = creds.to_owned();
        }
        hp
      }
      None => authority,
    };
    if let Some(rest) = host_port.strip_prefix('[') {
      let Some((ipv6, after)) = rest.split_once(']') else {
        return Err(Error::Input(format!("invalid IPv6 endpoint: {raw}")));
      };
      host = ipv6.to_owned();
      if let Some(port_str) = after.strip_prefix(':') {
        port = port_str
          .parse::<u16>()
          .map_err(|_| Error::Input(format!("invalid port in endpoint: {raw}")))?;
      }
    } else if let Some((h, port_str)) = host_port.rsplit_once(':') {
      if !h.is_empty() {
        host = h.to_owned();
      }
      port = port_str
        .parse::<u16>()
        .map_err(|_| Error::Input(format!("invalid port in endpoint: {raw}")))?;
    } else if !host_port.is_empty() {
      host = host_port.to_owned();
    }
  }

  Ok(ClientCfg {
    target: Target::AnyDb,
    host,
    port,
    db,
    user,
    password,
    timeout_s: 30,
  })
}

/// Runs the live SQL path against a real PostgreSQL wire endpoint.
///
/// # Errors
///
/// Returns a connection, authentication, wire protocol, SQL or histogram failure.
pub async fn run(report: &mut BenchReport, scale: Scale, peer_endpoint: &str) -> Result<LiveOut> {
  let cfg = resolve_pg_cfg(peer_endpoint)?;
  let endpoint_label = format!("{}:{}", cfg.host, cfg.port);
  let mut client = PgClient::connect(&cfg)?;

  client.execute("CREATE TABLE IF NOT EXISTS live_bench (id int8 PRIMARY KEY, v text)")?;
  client.execute("DELETE FROM live_bench")?;
  let row_cnt = scale.oltp_key_cnt.min(4_096);
  for index in 0..row_cnt {
    let sql = format!("INSERT INTO live_bench (id, v) VALUES ({index}, 'payload')");
    client.execute(&sql)?;
  }

  for index in 0..16 {
    let key = index % row_cnt.max(1);
    let sql = format!("SELECT v FROM live_bench WHERE id = {key}");
    client.query(&sql)?;
  }

  let mut point_hist = Hist::new()?;
  let started = Instant::now();
  for index in 0..scale.oltp_op_cnt {
    let key = index % row_cnt.max(1);
    let sql = format!("SELECT v FROM live_bench WHERE id = {key}");
    let begin = Instant::now();
    let out = client.query(&sql)?;
    point_hist.record_duration(begin.elapsed())?;
    if out.row_li.is_empty() {
      client.close();
      return Err(Error::Input(String::from("live point get missed a row")));
    }
  }
  let elapsed = started.elapsed().as_secs_f64();
  let point_get_tps = if elapsed <= f64::EPSILON {
    0.0
  } else {
    scale.oltp_op_cnt as f64 / elapsed
  };

  let mut scan_hist = Hist::new()?;
  let expected_row_cnt = row_cnt.min(32);
  for _ in 0..16 {
    let begin = Instant::now();
    let out = client.query("SELECT id FROM live_bench WHERE id < 32")?;
    scan_hist.record_duration(begin.elapsed())?;
    if out.row_li.len() < expected_row_cnt {
      client.close();
      return Err(Error::Input(String::from("live range scan lost rows")));
    }
  }

  client.close();

  let point_get = point_hist.summary();
  let range_scan = scan_hist.summary();
  report.live = true;
  report.push(
    DIM,
    "point_get_p50",
    point_get.p50_us,
    "us",
    format!("live PG endpoint ({endpoint_label})"),
  );
  report.push(DIM, "point_get_p99", point_get.p99_us, "us", String::new());
  report.push(DIM, "point_get_tps", point_get_tps, "op/s", String::new());
  report.push(
    DIM,
    "range_scan_p50",
    range_scan.p50_us,
    "us",
    String::new(),
  );
  report.push(DIM, "row_cnt", row_cnt as f64, "row", String::new());
  report.check(
    "live_samples",
    point_get.count == scale.oltp_op_cnt as u64,
    format!("{} samples", point_get.count),
  );
  Ok(LiveOut {
    point_get,
    point_get_tps,
    range_scan,
    row_cnt,
  })
}
