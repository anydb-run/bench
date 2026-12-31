//! Report projection matching the `gate.py` `mail` regression schema.

use std::{
  fmt::Write,
  time::{SystemTime, UNIX_EPOCH},
};

use sonic_rs::{Array, Object, Value, to_string_pretty};

use crate::{
  error::Result,
  mail_smtp::config::{MailSmtpConfig, SmtpRole},
  report::{CheckRow, check_value_li, float_value, opt_float_value, write_check_li},
};

/// Measured summary for one `(role, msg_bytes, concurrency)` group.
#[derive(Debug, Clone, PartialEq)]
pub struct GroupSummary {
  /// Exercised SMTP role.
  pub role: SmtpRole,
  /// Message payload size in bytes.
  pub msg_bytes: usize,
  /// Concurrent client workers.
  pub concurrency: usize,
  /// Completed successful transactions.
  pub op_cnt: u64,
  /// Failed transactions.
  pub err_cnt: u64,
  /// Last error detail observed during this group, if any.
  pub last_err: Option<String>,
  /// Transactions per second.
  pub qps: f64,
  /// Payload throughput in bytes per second.
  pub throughput_byte_s: f64,
  /// End-to-end latency median in microseconds.
  pub p50_us: f64,
  /// End-to-end latency 95th percentile in microseconds.
  pub p95_us: f64,
  /// End-to-end latency 99th percentile in microseconds.
  pub p99_us: f64,
  /// TLS handshake median in microseconds (`None` for plaintext port 25).
  pub tls_p50_us: Option<f64>,
  /// TLS handshake 95th percentile in microseconds.
  pub tls_p95_us: Option<f64>,
  /// TLS handshake 99th percentile in microseconds.
  pub tls_p99_us: Option<f64>,
  /// Queue latency median in microseconds (unavailable from client side).
  pub queue_p50_us: Option<f64>,
  /// Queue latency 95th percentile in microseconds.
  pub queue_p95_us: Option<f64>,
  /// Queue latency 99th percentile in microseconds.
  pub queue_p99_us: Option<f64>,
}

impl GroupSummary {
  /// Serializes this group to the `gate.py` `mail` object shape.
  fn to_value(&self) -> Value {
    let mut obj = Object::new();
    obj.insert("role", self.role.name());
    obj.insert("msg_bytes", self.msg_bytes as u64);
    obj.insert("concurrency", self.concurrency as u64);
    obj.insert("qps", float_value(self.qps));
    obj.insert("throughput_byte_s", float_value(self.throughput_byte_s));
    obj.insert("p50_us", float_value(self.p50_us));
    obj.insert("p95_us", float_value(self.p95_us));
    obj.insert("p99_us", float_value(self.p99_us));
    obj.insert("tls_p50_us", opt_float_value(self.tls_p50_us));
    obj.insert("tls_p95_us", opt_float_value(self.tls_p95_us));
    obj.insert("tls_p99_us", opt_float_value(self.tls_p99_us));
    obj.insert("queue_p50_us", opt_float_value(self.queue_p50_us));
    obj.insert("queue_p95_us", opt_float_value(self.queue_p95_us));
    obj.insert("queue_p99_us", opt_float_value(self.queue_p99_us));
    obj.into_value()
  }
}

/// Complete `mail_smtp` benchmark report.
#[derive(Debug, Clone)]
pub struct MailSmtpReport {
  /// Mode label (`smoke` or `full`).
  pub mode: String,
  /// Message payload size in bytes.
  pub msg_bytes: usize,
  /// Rounds executed per group.
  pub round_cnt: usize,
  /// Duration of each round in seconds.
  pub round_secs: u64,
  /// Expected count of `(role, concurrency)` groups.
  pub expected_group_cnt: usize,
  /// Always `true` for live SMTP runs.
  pub live: bool,
  /// Unix timestamp when the report was generated.
  pub generated_unix_s: u64,
  /// Measured groups.
  pub group_li: Vec<GroupSummary>,
  /// Assertions evaluated over `group_li`.
  pub check_li: Vec<CheckRow>,
}

impl MailSmtpReport {
  /// Builds a finalized report and evaluates its assertions.
  #[must_use]
  pub fn from_groups(config: &MailSmtpConfig, group_li: Vec<GroupSummary>) -> Self {
    let generated_unix_s = SystemTime::now()
      .duration_since(UNIX_EPOCH)
      .map(|dur| dur.as_secs())
      .unwrap_or_default();
    let expected_group_cnt = config.expected_group_cnt();
    let total_err: u64 = group_li.iter().map(|group| group.err_cnt).sum();
    let all_nonzero = group_li.iter().all(|group| group.op_cnt > 0);
    let first_err = group_li
      .iter()
      .find_map(|group| group.last_err.as_deref())
      .unwrap_or("none");
    let tls_shape_ok = group_li.iter().all(|group| {
      if group.role.uses_tls() {
        group.tls_p50_us.is_some() && group.tls_p95_us.is_some() && group.tls_p99_us.is_some()
      } else {
        group.tls_p50_us.is_none() && group.tls_p95_us.is_none() && group.tls_p99_us.is_none()
      }
    });
    let check_li = vec![
      CheckRow {
        name: "mail_group_matrix_complete",
        passed: group_li.len() == expected_group_cnt,
        detail: format!("{} of {} groups", group_li.len(), expected_group_cnt),
      },
      CheckRow {
        name: "mail_groups_succeeded",
        passed: !group_li.is_empty() && all_nonzero && total_err == 0,
        detail: format!(
          "groups={} err_cnt={} last_err={}",
          group_li.len(),
          total_err,
          first_err
        ),
      },
      CheckRow {
        name: "mail_tls_handshakes_recorded",
        passed: !group_li.is_empty() && tls_shape_ok,
        detail: String::from("tls_p50/p95/p99_us present on 465/587 and null on 25"),
      },
    ];
    Self {
      mode: config.mode.clone(),
      msg_bytes: config.msg_bytes,
      round_cnt: config.round_cnt,
      round_secs: config.round_secs,
      expected_group_cnt,
      live: true,
      generated_unix_s,
      group_li,
      check_li,
    }
  }

  /// Whether every report assertion passed.
  #[must_use]
  pub fn passed(&self) -> bool {
    self.check_li.iter().all(|check| check.passed)
  }

  /// Serializes the report as pretty JSON matching `gate.py`.
  ///
  /// # Errors
  ///
  /// Returns a serialization failure.
  pub fn to_json(&self) -> Result<String> {
    Ok(to_string_pretty(&self.to_value())?)
  }

  /// Builds the JSON object.
  fn to_value(&self) -> Value {
    let mut obj = Object::new();
    obj.insert("title", "anydb mail smtp benchmark");
    obj.insert("mode", self.mode.as_str());
    obj.insert("msg_bytes", self.msg_bytes as u64);
    obj.insert("round_cnt", self.round_cnt as u64);
    obj.insert("round_secs", self.round_secs);
    obj.insert("expected_group_cnt", self.expected_group_cnt as u64);
    obj.insert("live", self.live);
    obj.insert("generated_unix_s", self.generated_unix_s);
    let mut group_li = Array::new();
    for group in &self.group_li {
      group_li.push(group.to_value());
    }
    obj.insert("group_li", group_li);
    obj.insert("check_li", check_value_li(&self.check_li));
    obj.into_value()
  }

  /// Renders the report as Markdown.
  #[must_use]
  pub fn to_markdown(&self) -> String {
    let mut out = String::new();
    let _ = writeln!(out, "# anydb mail smtp benchmark");
    let _ = writeln!(out);
    let _ = writeln!(
      out,
      "- mode: `{}`\n- live: `{}`\n- msg_bytes: `{}`\n- round_cnt: `{}`\n- round_secs: `{}`\n- generated_unix_s: `{}`",
      self.mode, self.live, self.msg_bytes, self.round_cnt, self.round_secs, self.generated_unix_s
    );
    let _ = writeln!(out);
    let _ = writeln!(out, "## Groups");
    let _ = writeln!(out);
    let _ = writeln!(
      out,
      "| role | msg_bytes | conc | qps | byte/s | p50 us | p95 us | p99 us | tls p50 us | tls p99 us | ops | errs |"
    );
    let _ = writeln!(
      out,
      "|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|"
    );
    for group in &self.group_li {
      let _ = writeln!(
        out,
        "| {} | {} | {} | {:.2} | {:.2} | {:.2} | {:.2} | {:.2} | {} | {} | {} | {} |",
        group.role.name(),
        group.msg_bytes,
        group.concurrency,
        group.qps,
        group.throughput_byte_s,
        group.p50_us,
        group.p95_us,
        group.p99_us,
        fmt_opt_us(group.tls_p50_us),
        fmt_opt_us(group.tls_p99_us),
        group.op_cnt,
        group.err_cnt
      );
    }
    let _ = writeln!(out);
    write_check_li(&mut out, &self.check_li);
    out
  }
}

/// Formats an optional microsecond value for Markdown tables.
fn fmt_opt_us(value: Option<f64>) -> String {
  value.map_or_else(|| String::from("n/a"), |v| format!("{v:.2}"))
}
