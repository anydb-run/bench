//! Live SMTP throughput and TLS handshake benchmark (`PF2_04`).

mod client;
pub mod config;
pub mod report;

use std::{
  rc::Rc,
  time::{Duration, Instant},
};

use hio::{spawn_local, tls::TlsConnector};

use crate::{
  error::{Error, Result},
  hist::Hist,
  report::safe_ratio,
};

/// Benchmark dimension identifier.
pub const DIM: &str = "mail_smtp";

pub use client::{build_message_payload, data_terminator, dot_stuff};
pub use config::{MailSmtpConfig, SmtpRole};
pub use report::{GroupSummary, MailSmtpReport};

/// Per-worker results merged at the end of a round.
struct WorkerOut {
  op_cnt: u64,
  err_cnt: u64,
  bytes: u64,
  last_err: Option<String>,
  lat_hist: Hist,
  tls_hist: Hist,
}

/// Runs the full `(role, concurrency)` SMTP benchmark inside the active runtime.
///
/// # Errors
///
/// Returns a configuration, TLS setup, or worker join error.
pub async fn run(config: &MailSmtpConfig) -> Result<MailSmtpReport> {
  config.validate()?;
  let connector = if config.needs_tls() {
    Some(client::build_tls_connector(config.tls_insecure)?)
  } else {
    None
  };
  let payload = Rc::new(client::build_message_payload(
    &config.from,
    &config.to,
    config.msg_bytes,
  ));
  let mut group_li = Vec::with_capacity(config.expected_group_cnt());
  for &role in &config.role_li {
    for &concurrency in &config.concurrency_li {
      let summary = measure_group(config, role, concurrency, connector.as_ref(), &payload).await?;
      group_li.push(summary);
    }
  }
  Ok(MailSmtpReport::from_groups(config, group_li))
}

/// Measures all rounds of one `(role, concurrency)` group.
async fn measure_group(
  config: &MailSmtpConfig,
  role: SmtpRole,
  concurrency: usize,
  connector: Option<&TlsConnector>,
  payload: &Rc<Vec<u8>>,
) -> Result<GroupSummary> {
  let mut lat_hist = Hist::new()?;
  let mut tls_hist = Hist::new()?;
  let mut op_cnt = 0_u64;
  let mut err_cnt = 0_u64;
  let mut bytes = 0_u64;
  let mut elapsed_s = 0.0_f64;
  let mut last_err = None;
  let round_dur = Duration::from_secs(config.round_secs);

  for _round in 0..config.round_cnt {
    let start = Instant::now();
    let mut handle_li = Vec::with_capacity(concurrency);
    for _worker in 0..concurrency {
      let cfg = config.clone();
      let conn = connector.cloned();
      let body = Rc::clone(payload);
      handle_li.push(spawn_local(async move {
        run_worker(&cfg, role, conn.as_ref(), &body, round_dur).await
      }));
    }
    for handle in handle_li {
      let out = handle
        .await
        .map_err(|err| Error::Wire(format!("mail_smtp worker join: {err}")))??;
      op_cnt += out.op_cnt;
      err_cnt += out.err_cnt;
      bytes += out.bytes;
      if last_err.is_none() {
        last_err = out.last_err;
      }
      lat_hist.merge(&out.lat_hist)?;
      tls_hist.merge(&out.tls_hist)?;
    }
    elapsed_s += start.elapsed().as_secs_f64().max(1.0e-9);
  }

  let lat = lat_hist.summary();
  let (tls_p50_us, tls_p95_us, tls_p99_us) = if tls_hist.is_empty() {
    (None, None, None)
  } else {
    let tls = tls_hist.summary();
    (Some(tls.p50_us), Some(tls.p95_us), Some(tls.p99_us))
  };

  Ok(GroupSummary {
    role,
    msg_bytes: config.msg_bytes,
    concurrency,
    op_cnt,
    err_cnt,
    last_err,
    qps: safe_ratio(op_cnt as f64, elapsed_s),
    throughput_byte_s: safe_ratio(bytes as f64, elapsed_s),
    p50_us: lat.p50_us,
    p95_us: lat.p95_us,
    p99_us: lat.p99_us,
    tls_p50_us,
    tls_p95_us,
    tls_p99_us,
    queue_p50_us: None,
    queue_p95_us: None,
    queue_p99_us: None,
  })
}

/// Runs one closed-loop SMTP worker until `duration` elapses.
async fn run_worker(
  config: &MailSmtpConfig,
  role: SmtpRole,
  connector: Option<&TlsConnector>,
  payload: &[u8],
  duration: Duration,
) -> Result<WorkerOut> {
  let deadline = Instant::now() + duration;
  let mut out = WorkerOut {
    op_cnt: 0,
    err_cnt: 0,
    bytes: 0,
    last_err: None,
    lat_hist: Hist::new()?,
    tls_hist: Hist::new()?,
  };
  loop {
    match client::send_one(config, role, connector, payload).await {
      Ok(sample) => {
        out.op_cnt += 1;
        out.bytes += sample.bytes;
        out.lat_hist.record_ns(sample.lat_ns)?;
        if let Some(tls_ns) = sample.tls_ns {
          out.tls_hist.record_ns(tls_ns)?;
        }
      }
      Err(err) => {
        out.err_cnt += 1;
        out.last_err = Some(err.to_string());
      }
    }
    if Instant::now() >= deadline {
      break;
    }
  }
  Ok(out)
}
