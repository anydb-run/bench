//! Three-tier placement boundary accounting and server `/metrics` write-amplification capture.
//!
//! Covers the `16 KiB +/- 1 B` and `1 MiB +/- 1 B` placement edges, `64 KiB`
//! uniform versus repeated payload contrast runs, and optional Prometheus
//! `/metrics` scraping against a live `anydb-srv` admin endpoint.

use std::{fmt::Write, net::SocketAddr, time::Duration};

use hio::{
  buf::{LocalBuf, LocalBufMut, WriteRentExt},
  current_net_core, spawn_local,
  tcp::TcpStream,
  time::timeout,
};
use hio_trait::AsyncReadRent;
use sonic_rs::{Array, Object, Value};

use crate::{
  error::{Error, Result},
  report::{BenchReport, float_value, safe_ratio},
  s3::{
    DIM, INLINE_THRESHOLD_BYTE,
    client::is_success,
    config::{PACK_THRESHOLD_BYTE, RoundPhase, S3BenchConfig, WorkloadMix, payload_seed},
    report::{GroupKey, GroupSummary, MIB},
    run::{
      RoundTarget, client_of, measure_round_with_pattern, pre_read_with_pattern, summarize_group,
    },
  },
};

/// Timeout of one `/metrics` scrape request.
const METRICS_TIMEOUT: Duration = Duration::from_secs(5);
/// Maximum `/metrics` response size accepted by the scraper.
const MAX_METRICS_BYTE: usize = 4 * 1024 * 1024;
/// Read chunk capacity when scraping `/metrics`.
const METRICS_BUF_BYTE: usize = 16 * 1024;

/// Payload byte pattern used during a run or contrast pass.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum PayloadPattern {
  /// Deterministic high-entropy pseudo-random bytes.
  #[default]
  Uniform,
  /// Deterministic 64-byte repeated compressible pattern.
  Repeated,
}

impl PayloadPattern {
  /// Report spelling of this pattern.
  #[must_use]
  pub const fn name(self) -> &'static str {
    match self {
      Self::Uniform => "uniform",
      Self::Repeated => "repeated",
    }
  }
}

/// Expected S3 object placement tier derived from object byte length.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PlacementTier {
  /// Stored inline in KV object metadata (`<= 16 KiB`).
  Inline,
  /// Coalesced into a `BlobPack` volume (`16 KiB + 1 B..=1 MiB`).
  Pack,
  /// Streamed directly as EC/replicated object stripes (`> 1 MiB`).
  Strip,
}

impl PlacementTier {
  /// Returns the placement tier for an unfragmented object of `size_byte`.
  #[must_use]
  pub const fn for_size(size_byte: usize) -> Self {
    if size_byte <= INLINE_THRESHOLD_BYTE {
      Self::Inline
    } else if size_byte <= PACK_THRESHOLD_BYTE {
      Self::Pack
    } else {
      Self::Strip
    }
  }

  /// Report spelling of this placement tier.
  #[must_use]
  pub const fn name(self) -> &'static str {
    match self {
      Self::Inline => "inline",
      Self::Pack => "pack",
      Self::Strip => "strip",
    }
  }
}

/// Optional server-side telemetry and contrast options for [`crate::s3::run_with_opt`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct S3RunOpt {
  /// Admin HTTP port serving Prometheus `/metrics` (disabled when `None`).
  pub admin_port: Option<u16>,
  /// Run `64 KiB` repeated-vs-uniform payload contrast alongside standard groups.
  pub compare_64k_patterns: bool,
}

impl S3RunOpt {
  /// Derives default run options from the selected preset mode.
  #[must_use]
  pub fn for_config(config: &S3BenchConfig) -> Self {
    Self {
      admin_port: None,
      compare_64k_patterns: config.mode == "tier-boundary",
    }
  }
}

/// Point-in-time KV and object-pool counters parsed from `anydb-srv` `/metrics`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ServerMetricsSnapshot {
  /// Total committed KV write transactions.
  pub kv_commit_total: u64,
  /// Net KV table data bytes (`b't'`).
  pub kv_data_bytes: i64,
  /// Net KV catalog metadata bytes (`b'm'`).
  pub kv_catalog_meta_bytes: i64,
  /// Net KV object metadata bytes (`b'o'`).
  pub kv_obj_meta_bytes: i64,
  /// Net KV write rows across namespaces.
  pub kv_write_rows: i64,
  /// Number of live ordinary EC objects tracked by the object pool.
  pub obj_live_cnt: u64,
  /// Logical uncompressed bytes across live ordinary EC objects.
  pub obj_logical_bytes: u64,
  /// Post-compression stored payload bytes before EC striping.
  pub obj_stored_bytes: u64,
  /// Physical shard bytes encoded across data and parity drives.
  pub obj_physical_shard_bytes: u64,
  /// Cumulative physical pack volume bytes across tracked packs.
  pub obj_pack_total_bytes: u64,
  /// Live needle bytes inside tracked pack volumes.
  pub obj_pack_live_bytes: u64,
  /// Total logical bytes referenced across dedup-tracked blobs.
  pub obj_dedup_logical_bytes: u64,
  /// Unique deduplicated blob bytes stored once.
  pub obj_dedup_unique_bytes: u64,
}

impl ServerMetricsSnapshot {
  /// Parses Prometheus exposition text returned by `anydb-srv` `/metrics`.
  #[must_use]
  pub fn parse_prometheus(body: &str) -> Self {
    let mut out = Self::default();
    for raw in body.lines() {
      let line = raw.trim();
      if line.is_empty() || line.starts_with('#') {
        continue;
      }
      let mut parts = line.split_whitespace();
      let Some(metric) = parts.next() else {
        continue;
      };
      let Some(val_str) = parts.next() else {
        continue;
      };
      let name = metric.split('{').next().unwrap_or(metric);
      match name {
        "anydb_kv_commit_total" => {
          if let Ok(v) = val_str.parse::<u64>() {
            out.kv_commit_total = v;
          }
        }
        "anydb_kv_namespace_data_bytes" => {
          if let Ok(v) = val_str.parse::<i64>() {
            out.kv_data_bytes = v;
          }
        }
        "anydb_kv_namespace_catalog_meta_bytes" => {
          if let Ok(v) = val_str.parse::<i64>() {
            out.kv_catalog_meta_bytes = v;
          }
        }
        "anydb_kv_namespace_obj_meta_bytes" => {
          if let Ok(v) = val_str.parse::<i64>() {
            out.kv_obj_meta_bytes = v;
          }
        }
        "anydb_kv_namespace_write_rows" => {
          if let Ok(v) = val_str.parse::<i64>() {
            out.kv_write_rows = v;
          }
        }
        "anydb_obj_pool_live_obj_cnt" => {
          if let Ok(v) = val_str.parse::<u64>() {
            out.obj_live_cnt = v;
          }
        }
        "anydb_obj_pool_logical_bytes" => {
          if let Ok(v) = val_str.parse::<u64>() {
            out.obj_logical_bytes = v;
          }
        }
        "anydb_obj_pool_stored_bytes" => {
          if let Ok(v) = val_str.parse::<u64>() {
            out.obj_stored_bytes = v;
          }
        }
        "anydb_obj_pool_physical_shard_bytes" => {
          if let Ok(v) = val_str.parse::<u64>() {
            out.obj_physical_shard_bytes = v;
          }
        }
        "anydb_obj_pool_pack_total_bytes" => {
          if let Ok(v) = val_str.parse::<u64>() {
            out.obj_pack_total_bytes = v;
          }
        }
        "anydb_obj_pool_pack_live_bytes" => {
          if let Ok(v) = val_str.parse::<u64>() {
            out.obj_pack_live_bytes = v;
          }
        }
        "anydb_obj_pool_dedup_logical_bytes" => {
          if let Ok(v) = val_str.parse::<u64>() {
            out.obj_dedup_logical_bytes = v;
          }
        }
        "anydb_obj_pool_dedup_unique_bytes" => {
          if let Ok(v) = val_str.parse::<u64>() {
            out.obj_dedup_unique_bytes = v;
          }
        }
        _ => {}
      }
    }
    out
  }
}

/// Net server write-amplification delta observed between two `/metrics` snapshots.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct ServerWriteAmpDelta {
  /// Logical payload bytes uploaded by client writes during the span.
  pub client_logical_write_bytes: u64,
  /// Completed client write requests during the span.
  pub client_write_ops: u64,
  /// KV commits recorded by the server during the span.
  pub kv_commit_delta: u64,
  /// Signed KV object-metadata byte delta (`b'o'`).
  pub kv_obj_meta_bytes_delta: i64,
  /// Signed KV catalog-metadata byte delta (`b'm'`).
  pub kv_catalog_meta_bytes_delta: i64,
  /// Signed KV write row delta.
  pub kv_write_rows_delta: i64,
  /// Signed object-pool live object count delta.
  pub obj_live_cnt_delta: i64,
  /// Pool logical bytes growth during the span.
  pub obj_logical_bytes_delta: u64,
  /// Post-compression stored bytes growth during the span.
  pub obj_stored_bytes_delta: u64,
  /// Physical shard bytes written across pool drives during the span.
  pub obj_physical_shard_bytes_delta: u64,
  /// Physical pack volume bytes growth during the span.
  pub obj_pack_total_bytes_delta: u64,
  /// Live needle bytes growth inside pack volumes during the span.
  pub obj_pack_live_bytes_delta: u64,
  /// Combined KV object-meta + physical shard bytes over client logical writes.
  pub gateway_write_amp: f64,
  /// Physical shard bytes over pool logical bytes.
  pub obj_pool_write_amp: f64,
  /// Post-compression stored bytes over pool logical bytes.
  pub compression_ratio: f64,
  /// Pack live needle bytes over pack total volume bytes.
  pub pack_live_ratio: f64,
}

impl ServerWriteAmpDelta {
  /// Computes storage deltas and amplification ratios from two server snapshots.
  #[must_use]
  pub fn from_samples(
    before: &ServerMetricsSnapshot,
    after: &ServerMetricsSnapshot,
    client_logical_write_bytes: u64,
    client_write_ops: u64,
  ) -> Self {
    let kv_commit_delta = after.kv_commit_total.saturating_sub(before.kv_commit_total);
    let kv_obj_meta_bytes_delta = after
      .kv_obj_meta_bytes
      .saturating_sub(before.kv_obj_meta_bytes);
    let kv_catalog_meta_bytes_delta = after
      .kv_catalog_meta_bytes
      .saturating_sub(before.kv_catalog_meta_bytes);
    let kv_write_rows_delta = after.kv_write_rows.saturating_sub(before.kv_write_rows);
    let obj_live_cnt_delta = after.obj_live_cnt as i64 - before.obj_live_cnt as i64;
    let obj_logical_bytes_delta = after
      .obj_logical_bytes
      .saturating_sub(before.obj_logical_bytes);
    let obj_stored_bytes_delta = after
      .obj_stored_bytes
      .saturating_sub(before.obj_stored_bytes);
    let obj_physical_shard_bytes_delta = after
      .obj_physical_shard_bytes
      .saturating_sub(before.obj_physical_shard_bytes);
    let obj_pack_total_bytes_delta = after
      .obj_pack_total_bytes
      .saturating_sub(before.obj_pack_total_bytes);
    let obj_pack_live_bytes_delta = after
      .obj_pack_live_bytes
      .saturating_sub(before.obj_pack_live_bytes);

    let phys_total =
      (kv_obj_meta_bytes_delta.max(0) as u64).saturating_add(obj_physical_shard_bytes_delta);
    let gateway_write_amp = if client_logical_write_bytes > 0 {
      safe_ratio(phys_total as f64, client_logical_write_bytes as f64)
    } else {
      0.0
    };
    let obj_pool_write_amp = if obj_logical_bytes_delta > 0 {
      safe_ratio(
        obj_physical_shard_bytes_delta as f64,
        obj_logical_bytes_delta as f64,
      )
    } else {
      0.0
    };
    let compression_ratio = if obj_logical_bytes_delta > 0 {
      safe_ratio(
        obj_stored_bytes_delta as f64,
        obj_logical_bytes_delta as f64,
      )
    } else {
      0.0
    };
    let pack_live_ratio = if obj_pack_total_bytes_delta > 0 {
      safe_ratio(
        obj_pack_live_bytes_delta as f64,
        obj_pack_total_bytes_delta as f64,
      )
    } else {
      0.0
    };

    Self {
      client_logical_write_bytes,
      client_write_ops,
      kv_commit_delta,
      kv_obj_meta_bytes_delta,
      kv_catalog_meta_bytes_delta,
      kv_write_rows_delta,
      obj_live_cnt_delta,
      obj_logical_bytes_delta,
      obj_stored_bytes_delta,
      obj_physical_shard_bytes_delta,
      obj_pack_total_bytes_delta,
      obj_pack_live_bytes_delta,
      gateway_write_amp,
      obj_pool_write_amp,
      compression_ratio,
      pack_live_ratio,
    }
  }

  /// Renders this delta as a JSON value.
  fn to_value(&self) -> Value {
    let mut obj = Object::new();
    obj.insert(
      "client_logical_write_bytes",
      self.client_logical_write_bytes,
    );
    obj.insert("client_write_ops", self.client_write_ops);
    obj.insert("kv_commit_delta", self.kv_commit_delta);
    obj.insert("kv_obj_meta_bytes_delta", self.kv_obj_meta_bytes_delta);
    obj.insert(
      "kv_catalog_meta_bytes_delta",
      self.kv_catalog_meta_bytes_delta,
    );
    obj.insert("kv_write_rows_delta", self.kv_write_rows_delta);
    obj.insert("obj_live_cnt_delta", self.obj_live_cnt_delta);
    obj.insert("obj_logical_bytes_delta", self.obj_logical_bytes_delta);
    obj.insert("obj_stored_bytes_delta", self.obj_stored_bytes_delta);
    obj.insert(
      "obj_physical_shard_bytes_delta",
      self.obj_physical_shard_bytes_delta,
    );
    obj.insert(
      "obj_pack_total_bytes_delta",
      self.obj_pack_total_bytes_delta,
    );
    obj.insert("obj_pack_live_bytes_delta", self.obj_pack_live_bytes_delta);
    obj.insert("gateway_write_amp", float_value(self.gateway_write_amp));
    obj.insert("obj_pool_write_amp", float_value(self.obj_pool_write_amp));
    obj.insert("compression_ratio", float_value(self.compression_ratio));
    obj.insert("pack_live_ratio", float_value(self.pack_live_ratio));
    obj.into_value()
  }
}

/// Measured tier-boundary or payload-pattern group with optional server metrics.
#[derive(Debug, Clone, PartialEq)]
pub struct TierAmpSample {
  /// Expected placement tier (`inline`, `pack`, or `strip`).
  pub tier: PlacementTier,
  /// Payload byte pattern (`uniform` or `repeated`).
  pub pattern: PayloadPattern,
  /// Measured latency, throughput and bottleneck group summary.
  pub summary: GroupSummary,
  /// Optional server-side KV and object-pool write amplification delta.
  pub server_amp: Option<ServerWriteAmpDelta>,
}

/// Scrapes Prometheus `/metrics` from `http://<host>:<admin_port>/metrics`.
///
/// # Errors
///
/// Returns an input, I/O or HTTP status failure.
pub async fn fetch_server_metrics(host: &str, admin_port: u16) -> Result<ServerMetricsSnapshot> {
  timeout(METRICS_TIMEOUT, fetch_metrics_inner(host, admin_port))
    .await
    .map_err(|_| Error::Wire(format!("metrics scrape {host}:{admin_port} timed out")))?
}

async fn fetch_metrics_inner(host: &str, admin_port: u16) -> Result<ServerMetricsSnapshot> {
  let addr_text = format!("{host}:{admin_port}");
  let addr: SocketAddr = addr_text
    .parse()
    .map_err(|err| Error::Input(format!("metrics endpoint {addr_text}: {err}")))?;
  let core = current_net_core();
  let mut stream = TcpStream::connect(core, addr).await.map_err(Error::Io)?;
  let req = format!("GET /metrics HTTP/1.1\r\nHost: {addr_text}\r\nConnection: close\r\n\r\n");
  let (res, _buf) = stream.write_all(LocalBuf::from_vec(req.into_bytes())).await;
  res.map_err(Error::Io)?;
  let mut raw = Vec::with_capacity(METRICS_BUF_BYTE);
  loop {
    let cap = METRICS_BUF_BYTE.min(MAX_METRICS_BYTE.saturating_sub(raw.len()));
    if cap == 0 {
      return Err(Error::Wire(String::from("metrics response exceeded limit")));
    }
    let buf = LocalBufMut::with_cap(cap);
    let (res, buf) = stream.read(buf).await;
    let n = res.map_err(Error::Io)?;
    if n == 0 {
      break;
    }
    raw.extend_from_slice(&buf.as_slice()[..n]);
  }
  let head_end = raw
    .windows(4)
    .position(|w| w == b"\r\n\r\n")
    .ok_or_else(|| Error::Wire(String::from("malformed /metrics HTTP response")))?;
  let head = String::from_utf8_lossy(&raw[..head_end]);
  let status = head
    .lines()
    .next()
    .and_then(|line| line.split_whitespace().nth(1))
    .and_then(|code| code.parse::<u16>().ok())
    .unwrap_or(0);
  if status != 200 {
    return Err(Error::Wire(format!(
      "metrics endpoint returned status {status}"
    )));
  }
  let body = String::from_utf8_lossy(&raw[head_end + 4..]);
  Ok(ServerMetricsSnapshot::parse_prometheus(&body))
}

/// Estimates client logical write bytes emitted across a group's cold + warm rounds.
#[must_use]
pub(super) fn estimate_group_write_bytes(summary: &GroupSummary) -> (u64, u64) {
  let ops = summary.cold.op_cnt.saturating_add(summary.warm.op_cnt);
  let bytes = summary.cold.byte_cnt.saturating_add(summary.warm.byte_cnt);
  match summary.key.mix {
    WorkloadMix::ReadOnly => (0, 0),
    WorkloadMix::WriteOnly => (bytes, ops),
    WorkloadMix::ReadWrite50 => (bytes / 2, ops / 2),
  }
}

/// Appends repeated `64 KiB` objects under `rep/` and measures repeated contrast groups.
pub(super) async fn run_pattern_contrast(
  config: &S3BenchConfig,
  bucket: &str,
  opt: &S3RunOpt,
  size_idx: usize,
) -> Result<(usize, Vec<TierAmpSample>)> {
  let size = config.size_of(config.class_object_index(size_idx, 0));
  let class_cnt = config.class_cnt();
  let workers = config
    .concurrency_li
    .iter()
    .copied()
    .max()
    .unwrap_or(1)
    .clamp(1, 32);
  let mut handle_li = Vec::with_capacity(workers);
  for worker_idx in 0..workers {
    let cfg = config.clone();
    let bucket = bucket.to_owned();
    handle_li.push(spawn_local(async move {
      let mut client = client_of(&cfg, &bucket)?;
      let mut seeded = 0_usize;
      let mut ordinal = worker_idx as u64;
      while ordinal < class_cnt {
        let index = cfg.class_object_index(size_idx, ordinal);
        let key = format!("rep/{}/{index:06}.bin", size);
        let seed = payload_seed(index);
        let rec = client
          .put_object_streamed_pattern(
            &key,
            size,
            seed,
            cfg.stream_window_bytes,
            PayloadPattern::Repeated,
          )
          .await?;
        if !is_success(rec.status) || !rec.digest_ok {
          return Err(Error::Wire(format!(
            "seed repeated {key} failed status={}",
            rec.status
          )));
        }
        seeded += 1;
        ordinal += workers as u64;
      }
      Ok::<usize, Error>(seeded)
    }));
  }
  let mut seeded_extra = 0_usize;
  for handle in handle_li {
    seeded_extra += handle
      .await
      .map_err(|err| Error::Wire(format!("s3 pattern worker join: {err}")))??;
  }

  let mut out = Vec::new();
  for &dist in &config.dist_li {
    for &mix in &config.mix_li {
      for &concurrency in &config.concurrency_li {
        let before = match opt.admin_port {
          Some(port) => Some(fetch_server_metrics(&config.host, port).await?),
          None => None,
        };
        let key = GroupKey {
          size_byte: size,
          dist,
          mix,
          concurrency,
        };
        let target = RoundTarget {
          size_idx,
          pattern: PayloadPattern::Repeated,
          prefix: "rep",
        };
        let cold =
          measure_round_with_pattern(config, bucket, &key, RoundPhase::Cold, 0, target).await?;
        pre_read_with_pattern(config, bucket, target).await?;
        let mut warm_li = Vec::with_capacity(config.round_cnt);
        let mut tput_li = Vec::with_capacity(config.round_cnt);
        for round_idx in 0..config.round_cnt {
          let sample =
            measure_round_with_pattern(config, bucket, &key, RoundPhase::Warm, round_idx, target)
              .await?;
          tput_li.push(sample.throughput_byte_s);
          warm_li.push(sample);
        }
        let summary = summarize_group(key, cold, warm_li, tput_li);
        let server_amp = match (opt.admin_port, before) {
          (Some(port), Some(ref pre)) => {
            let post = fetch_server_metrics(&config.host, port).await?;
            let (write_b, write_ops) = estimate_group_write_bytes(&summary);
            Some(ServerWriteAmpDelta::from_samples(
              pre, &post, write_b, write_ops,
            ))
          }
          _ => None,
        };
        out.push(TierAmpSample {
          tier: PlacementTier::for_size(size),
          pattern: PayloadPattern::Repeated,
          summary,
          server_amp,
        });
      }
    }
  }
  Ok((seeded_extra, out))
}

/// Pushes tier-boundary and server write-amplification metrics to [`BenchReport`].
pub(super) fn push_tier_bench_metrics(
  report: &mut BenchReport,
  tier_li: &[TierAmpSample],
  server_amp: Option<&ServerWriteAmpDelta>,
) {
  for entry in tier_li {
    if let Some(ref amp) = entry.server_amp {
      let note = format!(
        "{} {} {}",
        entry.tier.name(),
        entry.pattern.name(),
        entry.summary.key.note()
      );
      report.push(
        DIM,
        "gateway_write_amp",
        amp.gateway_write_amp,
        "ratio",
        note.clone(),
      );
      report.push(
        DIM,
        "obj_pool_write_amp",
        amp.obj_pool_write_amp,
        "ratio",
        note,
      );
    }
  }
  if let Some(amp) = server_amp {
    report.push(
      DIM,
      "server_gateway_write_amp",
      amp.gateway_write_amp,
      "ratio",
      format!(
        "kv_commits={} kv_obj_meta_delta={}B obj_phys_shard_delta={}B logical_write={}B",
        amp.kv_commit_delta,
        amp.kv_obj_meta_bytes_delta,
        amp.obj_physical_shard_bytes_delta,
        amp.client_logical_write_bytes
      ),
    );
    report.push(
      DIM,
      "server_obj_pool_write_amp",
      amp.obj_pool_write_amp,
      "ratio",
      format!(
        "obj_logical={}B obj_stored={}B obj_phys_shard={}B pack_total={}B pack_live={}B",
        amp.obj_logical_bytes_delta,
        amp.obj_stored_bytes_delta,
        amp.obj_physical_shard_bytes_delta,
        amp.obj_pack_total_bytes_delta,
        amp.obj_pack_live_bytes_delta
      ),
    );
  }
}

/// Serializes tier-boundary samples and overall server write-amp into JSON.
pub(super) fn insert_tier_json(
  obj: &mut Object,
  tier_li: &[TierAmpSample],
  server_amp: Option<&ServerWriteAmpDelta>,
) {
  let mut arr = Array::new();
  for entry in tier_li {
    let mut item = Object::new();
    item.insert("tier", entry.tier.name());
    item.insert("pattern", entry.pattern.name());
    item.insert("size_byte", entry.summary.key.size_byte as u64);
    item.insert("dist", entry.summary.key.dist.name());
    item.insert("mix", entry.summary.key.mix.name());
    item.insert("concurrency", entry.summary.key.concurrency as u64);
    item.insert(
      "warm_mib_s",
      float_value(entry.summary.median_throughput_byte_s / MIB),
    );
    item.insert("warm_p99_us", float_value(entry.summary.warm.p99_us));
    item.insert(
      "server_amp",
      match entry.server_amp {
        Some(ref amp) => amp.to_value(),
        None => Value::new_null(),
      },
    );
    arr.push(item.into_value());
  }
  obj.insert("tier_amp_li", arr);
  obj.insert(
    "server_write_amp",
    match server_amp {
      Some(amp) => amp.to_value(),
      None => Value::new_null(),
    },
  );
}

/// Writes the Markdown section summarizing tier placement and write amplification.
pub(super) fn write_tier_markdown(
  out: &mut String,
  tier_li: &[TierAmpSample],
  server_amp: Option<&ServerWriteAmpDelta>,
) {
  if tier_li.is_empty() && server_amp.is_none() {
    return;
  }
  let _ = writeln!(out);
  let _ = writeln!(out, "## Tier placement & write amplification");
  let _ = writeln!(out);
  if !tier_li.is_empty() {
    let _ = writeln!(
      out,
      "| size | tier | pattern | mix | conc | warm MiB/s | warm p99 us | kv commits | phys shard B | gw amp |"
    );
    let _ = writeln!(out, "|---:|---|---|---|---:|---:|---:|---:|---:|---:|");
    for entry in tier_li {
      let (commits, phys_b, gw_amp) = match entry.server_amp {
        Some(ref amp) => (
          amp.kv_commit_delta.to_string(),
          amp.obj_physical_shard_bytes_delta.to_string(),
          format!("{:.3}", amp.gateway_write_amp),
        ),
        None => (
          String::from("n/a"),
          String::from("n/a"),
          String::from("n/a"),
        ),
      };
      let _ = writeln!(
        out,
        "| {} | {} | {} | {} | {} | {:.3} | {:.3} | {} | {} | {} |",
        entry.summary.key.size_byte,
        entry.tier.name(),
        entry.pattern.name(),
        entry.summary.key.mix.name(),
        entry.summary.key.concurrency,
        entry.summary.median_throughput_byte_s / MIB,
        entry.summary.warm.p99_us,
        commits,
        phys_b,
        gw_amp
      );
    }
  }
  if let Some(amp) = server_amp {
    let _ = writeln!(out);
    let _ = writeln!(
      out,
      "- client_logical_write_bytes: `{}`\n- kv_commit_delta: `{}`\n- kv_obj_meta_bytes_delta: `{}`\n- obj_logical_bytes_delta: `{}`\n- obj_stored_bytes_delta: `{}`\n- obj_physical_shard_bytes_delta: `{}`\n- obj_pack_total_bytes_delta: `{}`\n- obj_pack_live_bytes_delta: `{}`\n- gateway_write_amp: `{:.3}`\n- obj_pool_write_amp: `{:.3}`\n- compression_ratio: `{:.3}`\n- pack_live_ratio: `{:.3}`",
      amp.client_logical_write_bytes,
      amp.kv_commit_delta,
      amp.kv_obj_meta_bytes_delta,
      amp.obj_logical_bytes_delta,
      amp.obj_stored_bytes_delta,
      amp.obj_physical_shard_bytes_delta,
      amp.obj_pack_total_bytes_delta,
      amp.obj_pack_live_bytes_delta,
      amp.gateway_write_amp,
      amp.obj_pool_write_amp,
      amp.compression_ratio,
      amp.pack_live_ratio,
    );
  }
}
