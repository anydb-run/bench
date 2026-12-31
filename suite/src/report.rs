//! Structured benchmark report with Markdown and JSON projections.

use std::{
  fmt::Write,
  path::Path,
  time::{SystemTime, UNIX_EPOCH},
};

use sonic_rs::{Array, JsonValueTrait, Object, Value, to_string_pretty};
use zmij::Buffer as FloatBuffer;

use crate::error::{Error, Result};

/// One measured metric.
#[derive(Debug, Clone)]
pub struct BenchRow {
  /// Benchmark dimension.
  pub dimension: &'static str,
  /// Metric name.
  pub metric: &'static str,
  /// Numeric value.
  pub value: f64,
  /// Unit of `value`.
  pub unit: &'static str,
  /// Human-readable qualifier.
  pub note: String,
}

/// One ablation variant compared with a baseline.
#[derive(Debug, Clone)]
pub struct AblationRow {
  /// Benchmark dimension.
  pub dimension: &'static str,
  /// Variant name.
  pub variant: &'static str,
  /// Metric name.
  pub metric: &'static str,
  /// Numeric value.
  pub value: f64,
  /// Unit of `value`.
  pub unit: &'static str,
  /// Ratio against the baseline, or `1.0` for the baseline row.
  pub ratio: f64,
  /// Whether this row is the baseline.
  pub baseline: bool,
  /// Human-readable qualifier.
  pub note: String,
}

/// One ablation row to append to a [`BenchReport`].
#[derive(Debug, Clone, Copy)]
pub struct AblationSpec<'a> {
  /// Benchmark dimension.
  pub dimension: &'static str,
  /// Variant name.
  pub variant: &'static str,
  /// Metric name.
  pub metric: &'static str,
  /// Numeric value.
  pub value: f64,
  /// Unit of `value`.
  pub unit: &'static str,
  /// Value of the baseline variant for the same metric.
  pub baseline: f64,
  /// Human-readable qualifier.
  pub note: &'a str,
}

/// One correctness or budget assertion.
#[derive(Debug, Clone)]
pub struct CheckRow {
  /// Assertion name.
  pub name: &'static str,
  /// Whether the assertion passed.
  pub passed: bool,
  /// Measured evidence.
  pub detail: String,
}

/// Complete run report.
#[derive(Debug, Clone, Default)]
pub struct BenchReport {
  /// Report title.
  pub title: String,
  /// `smoke` or `full`.
  pub mode: String,
  /// Unix timestamp of the run.
  pub generated_unix_s: u64,
  /// Measured metrics.
  pub row_li: Vec<BenchRow>,
  /// Ablation comparison rows.
  pub ablation_li: Vec<AblationRow>,
  /// Assertions executed by the run.
  pub check_li: Vec<CheckRow>,
  /// `true` when the harness used live endpoints instead of the mock.
  pub live: bool,
}

/// Computes `numerator / denominator` when `numerator` is finite and
/// `denominator` is finite and strictly positive, returning `0.0` otherwise.
#[must_use]
pub(crate) fn safe_ratio(numerator: f64, denominator: f64) -> f64 {
  if numerator.is_finite() && denominator.is_finite() && denominator > 0.0 {
    let out = numerator / denominator;
    if out.is_finite() { out } else { 0.0 }
  } else {
    0.0
  }
}

/// Encodes one finite float, keeping the document valid for a non-finite input.
#[must_use]
pub fn float_value(value: f64) -> Value {
  Value::new_f64(value).unwrap_or_else(Value::new_null)
}

/// Encodes an optional finite float as JSON (`null` when absent or non-finite).
pub(crate) fn opt_float_value(value: Option<f64>) -> Value {
  value.map_or_else(Value::new_null, float_value)
}

/// Computes the geometric mean of all finite strictly positive samples.
#[must_use]
pub fn geomean_positive(iter: impl IntoIterator<Item = f64>) -> Option<f64> {
  let mut log_sum = 0.0_f64;
  let mut count = 0_u64;
  for value in iter {
    if value.is_finite() && value > 0.0 {
      log_sum += value.ln();
      count += 1;
    }
  }
  if count == 0 {
    return None;
  }
  let mean = (log_sum / count as f64).exp();
  mean.is_finite().then_some(mean)
}

/// Returns `1.0 / value` when `value` is finite and strictly positive.
#[must_use]
pub fn inverse_positive(value: f64) -> Option<f64> {
  (value.is_finite() && value > 0.0).then_some(1.0 / value)
}

/// Formats an optional geometric-mean value with fixed 3-decimal precision.
pub(crate) fn fmt_geomean(value: Option<f64>) -> String {
  value.map_or_else(|| String::from("n/a"), |v| format!("{v:.3}"))
}

/// Formats an optional geometric-mean multiplier (`1.234x`).
pub(crate) fn fmt_geomean_x(value: Option<f64>) -> String {
  value.map_or_else(|| String::from("n/a"), |v| format!("{v:.3}x"))
}

/// Formats an optional float into a stack buffer, or `n/a` when absent.
pub(crate) fn fmt_opt(fmt: &mut FloatBuffer, value: Option<f64>) -> &str {
  value.map_or("n/a", |value| fmt.format(value))
}

/// Extracts a required string field from a JSON object.
pub(crate) fn req_str<'a>(obj: &'a Value, key: &str, label: &str, path: &Path) -> Result<&'a str> {
  obj
    .get(key)
    .and_then(JsonValueTrait::as_str)
    .ok_or_else(|| Error::Input(format!("{label} {} lacks {key}", path.display())))
}

/// Extracts a required unsigned 64-bit integer field from a JSON object.
pub(crate) fn req_u64(obj: &Value, key: &str, label: &str, path: &Path) -> Result<u64> {
  obj
    .get(key)
    .and_then(JsonValueTrait::as_u64)
    .ok_or_else(|| Error::Input(format!("{label} {} lacks {key}", path.display())))
}

/// Extracts a required unsigned 32-bit integer field from a JSON object.
pub(crate) fn req_u32(obj: &Value, key: &str, label: &str, path: &Path) -> Result<u32> {
  let raw = req_u64(obj, key, label, path)?;
  u32::try_from(raw).map_err(|err| Error::Input(format!("{label} {} {key}: {err}", path.display())))
}

/// Extracts a required unsigned 8-bit integer field from a JSON object.
pub(crate) fn req_u8(obj: &Value, key: &str, label: &str, path: &Path) -> Result<u8> {
  let raw = req_u64(obj, key, label, path)?;
  u8::try_from(raw).map_err(|err| Error::Input(format!("{label} {} {key}: {err}", path.display())))
}

/// Extracts a required finite non-negative float field from a JSON object.
pub(crate) fn req_f64(obj: &Value, key: &str, label: &str, path: &Path) -> Result<f64> {
  let val = obj
    .get(key)
    .and_then(JsonValueTrait::as_f64)
    .ok_or_else(|| Error::Input(format!("{label} {} lacks {key}", path.display())))?;
  if !val.is_finite() || val < 0.0 {
    return Err(Error::Input(format!(
      "{label} {} invalid {key}: {val}",
      path.display()
    )));
  }
  Ok(val)
}

/// Builds the JSON array of assertions.
pub(crate) fn check_value_li(check_li: &[CheckRow]) -> Value {
  let mut out = Array::new();
  for check in check_li {
    out.push(check.to_value());
  }
  out.into_value()
}

/// Writes the Markdown assertion table.
pub(crate) fn write_check_li(out: &mut String, check_li: &[CheckRow]) {
  let _ = writeln!(out, "## Assertions");
  let _ = writeln!(out);
  let _ = writeln!(out, "| assertion | status | detail |");
  let _ = writeln!(out, "|---|---|---|");
  for check in check_li {
    let status = if check.passed { "PASS" } else { "FAIL" };
    let _ = writeln!(out, "| {} | {} | {} |", check.name, status, check.detail);
  }
  let _ = writeln!(out);
}

impl BenchRow {
  /// Builds the JSON object of one metric.
  fn to_value(&self) -> Value {
    let mut obj = Object::new();
    obj.insert("dimension", self.dimension);
    obj.insert("metric", self.metric);
    obj.insert("value", float_value(self.value));
    obj.insert("unit", self.unit);
    obj.insert("note", self.note.as_str());
    obj.into_value()
  }
}

impl AblationRow {
  /// Builds the JSON object of one ablation variant.
  fn to_value(&self) -> Value {
    let mut obj = Object::new();
    obj.insert("dimension", self.dimension);
    obj.insert("variant", self.variant);
    obj.insert("metric", self.metric);
    obj.insert("value", float_value(self.value));
    obj.insert("unit", self.unit);
    obj.insert("ratio", float_value(self.ratio));
    obj.insert("baseline", self.baseline);
    obj.insert("note", self.note.as_str());
    obj.into_value()
  }
}

impl CheckRow {
  /// Builds the JSON object of one assertion.
  pub(crate) fn to_value(&self) -> Value {
    let mut obj = Object::new();
    obj.insert("name", self.name);
    obj.insert("passed", self.passed);
    obj.insert("detail", self.detail.as_str());
    obj.into_value()
  }
}

impl BenchReport {
  /// Builds the JSON document.
  fn to_value(&self) -> Value {
    let mut obj = Object::new();
    obj.insert("title", self.title.as_str());
    obj.insert("mode", self.mode.as_str());
    obj.insert("generated_unix_s", self.generated_unix_s);
    obj.insert("live", self.live);
    let mut row_li = Array::new();
    for row in &self.row_li {
      row_li.push(row.to_value());
    }
    obj.insert("row_li", row_li);
    let mut ablation_li = Array::new();
    for row in &self.ablation_li {
      ablation_li.push(row.to_value());
    }
    obj.insert("ablation_li", ablation_li);
    obj.insert("check_li", check_value_li(&self.check_li));
    obj.into_value()
  }

  /// Builds an empty report stamped with the current time.
  #[must_use]
  pub fn new(title: impl Into<String>, mode: impl Into<String>, live: bool) -> Self {
    let generated_unix_s = SystemTime::now()
      .duration_since(UNIX_EPOCH)
      .map(|dur| dur.as_secs())
      .unwrap_or_default();
    Self {
      title: title.into(),
      mode: mode.into(),
      generated_unix_s,
      live,
      ..Self::default()
    }
  }

  /// Appends one metric.
  pub fn push(
    &mut self,
    dimension: &'static str,
    metric: &'static str,
    value: f64,
    unit: &'static str,
    note: impl Into<String>,
  ) {
    self.row_li.push(BenchRow {
      dimension,
      metric,
      value,
      unit,
      note: note.into(),
    });
  }

  /// Appends one assertion.
  pub fn check(&mut self, name: &'static str, passed: bool, detail: impl Into<String>) {
    self.check_li.push(CheckRow {
      name,
      passed,
      detail: detail.into(),
    });
  }

  /// Appends one ablation row with an explicit baseline marker.
  fn push_ablation_row(&mut self, spec: AblationSpec<'_>, is_baseline: bool) {
    self.ablation_li.push(AblationRow {
      dimension: spec.dimension,
      variant: spec.variant,
      metric: spec.metric,
      value: spec.value,
      unit: spec.unit,
      ratio: safe_ratio(spec.value, spec.baseline),
      baseline: is_baseline,
      note: spec.note.to_owned(),
    });
  }

  /// Appends the baseline row of an ablation study (`baseline == true`).
  pub fn push_ablation_baseline(&mut self, spec: AblationSpec<'_>) {
    self.push_ablation_row(spec, true);
  }

  /// Appends a non-baseline ablation variant (`baseline == false`).
  pub fn push_ablation_variant(&mut self, spec: AblationSpec<'_>) {
    self.push_ablation_row(spec, false);
  }

  /// Whether every assertion passed.
  #[must_use]
  pub fn passed(&self) -> bool {
    self.check_li.iter().all(|check| check.passed)
  }

  /// Renders the report as a Markdown document.
  #[must_use]
  pub fn to_markdown(&self) -> String {
    let mut out = String::new();
    let _ = writeln!(out, "# {}", self.title);
    let _ = writeln!(out);
    let _ = writeln!(
      out,
      "- mode: `{}`\n- live: `{}`\n- generated_unix_s: `{}`\n- assertions: `{}/{}`",
      self.mode,
      self.live,
      self.generated_unix_s,
      self.check_li.iter().filter(|check| check.passed).count(),
      self.check_li.len()
    );
    let _ = writeln!(out);

    let _ = writeln!(out, "## Baseline metrics");
    let _ = writeln!(out);
    let _ = writeln!(out, "| dimension | metric | value | unit | note |");
    let _ = writeln!(out, "|---|---|---:|---|---|");
    let mut fmt = FloatBuffer::new();
    for row in &self.row_li {
      let _ = writeln!(
        out,
        "| {} | {} | {} | {} | {} |",
        row.dimension,
        row.metric,
        fmt.format(row.value),
        row.unit,
        row.note
      );
    }
    let _ = writeln!(out);

    let _ = writeln!(out, "## Ablation study");
    let _ = writeln!(out);
    let _ = writeln!(
      out,
      "| dimension | variant | metric | value | unit | ratio | note |"
    );
    let _ = writeln!(out, "|---|---|---|---:|---|---:|---|");
    let mut fmt_ratio = FloatBuffer::new();
    for row in &self.ablation_li {
      let _ = writeln!(
        out,
        "| {} | {} | {} | {} | {} | {} | {} |",
        row.dimension,
        row.variant,
        row.metric,
        fmt.format(row.value),
        row.unit,
        fmt_ratio.format(row.ratio),
        row.note
      );
    }
    let _ = writeln!(out);

    write_check_li(&mut out, &self.check_li);
    out
  }

  /// Renders the report as pretty JSON.
  ///
  /// # Errors
  ///
  /// Returns a serialization failure.
  pub fn to_json(&self) -> Result<String> {
    Ok(to_string_pretty(&self.to_value())?)
  }
}
