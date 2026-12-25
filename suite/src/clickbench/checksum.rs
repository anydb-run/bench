//! Order-independent result checksums for cross-engine comparison.
//!
//! SQL engines legitimately differ in numeric formatting (`1` versus `1.0`)
//! and in the order they emit rows that tie on an `ORDER BY`. The checksum
//! therefore canonicalizes every cell before hashing and folds row digests
//! with wrapping addition, so two targets match when they returned the same
//! multiset of rows regardless of formatting or tie order.

use core::str::from_utf8;

use itoa::Buffer;

use crate::error::{Error, Result};

/// Number of 64-bit lanes of one multiset checksum.
const LANE_CNT: usize = 4;

/// Semantic kind of one canonicalized cell.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CellKind {
  /// SQL NULL.
  Null,
  /// Empty or whitespace-only text.
  Empty,
  /// Integer or integral float.
  Int,
  /// Non-integral finite float.
  Float,
  /// Date or timestamp.
  Temporal,
  /// Ordinary UTF-8 text.
  Text,
  /// Non-UTF-8 raw bytes, kept verbatim by the checksum.
  Raw,
}

/// Canonicalized result-set digest.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Checksum {
  /// Number of rows folded into the digest.
  pub row_cnt: u64,
  /// Commutative digest lanes.
  lane_li: [u64; LANE_CNT],
}

impl Checksum {
  /// Folds one row into the digest.
  pub fn push_row(&mut self, row: &[Option<Vec<u8>>]) {
    let digest = row_digest(row);
    self.row_cnt += 1;
    for (lane, chunk) in self
      .lane_li
      .iter_mut()
      .zip(digest.as_slice().as_chunks::<8>().0)
    {
      *lane = lane.wrapping_add(u64::from_be_bytes(*chunk));
    }
  }

  /// Folds another digest into this one.
  pub fn merge(&mut self, other: &Self) {
    self.row_cnt += other.row_cnt;
    for (lane, other_lane) in self.lane_li.iter_mut().zip(other.lane_li) {
      *lane = lane.wrapping_add(other_lane);
    }
  }

  /// Whether two checksums describe the same row multiset.
  #[inline]
  #[must_use]
  pub fn matches(&self, other: &Self) -> bool {
    self.row_cnt == other.row_cnt && self.lane_li == other.lane_li
  }

  /// Parses a hexadecimal rendering emitted by [`Self::hex`].
  ///
  /// # Errors
  ///
  /// Returns an input error when the format does not match `<64 hex>/<rows>`.
  pub fn from_hex(text: &str) -> Result<Self> {
    let (digest_hex, rows_str) = text
      .split_once('/')
      .ok_or_else(|| Error::Input(format!("invalid checksum `{text}`: missing `/`")))?;
    if digest_hex.len() != LANE_CNT * 16 {
      return Err(Error::Input(format!(
        "invalid checksum `{text}`: expected {} hex digits",
        LANE_CNT * 16
      )));
    }
    let mut lane_li = [0_u64; LANE_CNT];
    for (idx, lane) in lane_li.iter_mut().enumerate() {
      let part = &digest_hex[idx * 16..(idx + 1) * 16];
      *lane = u64::from_str_radix(part, 16)
        .map_err(|err| Error::Input(format!("invalid checksum lane `{part}`: {err}")))?;
    }
    let row_cnt = rows_str
      .parse::<u64>()
      .map_err(|err| Error::Input(format!("invalid checksum row count `{rows_str}`: {err}")))?;
    Ok(Self { row_cnt, lane_li })
  }

  /// Stable hexadecimal rendering used by the reports.
  #[must_use]
  pub fn hex(&self) -> String {
    format!(
      "{:016x}{:016x}{:016x}{:016x}/{}",
      self.lane_li[0], self.lane_li[1], self.lane_li[2], self.lane_li[3], self.row_cnt
    )
  }
}

/// Digest of one canonicalized row.
#[must_use]
pub fn row_digest(row: &[Option<Vec<u8>>]) -> [u8; 32] {
  let mut buffer = Vec::with_capacity(row.len() * 16);
  for cell in row {
    let value = canonical_cell(cell.as_deref());
    buffer.extend_from_slice(&(value.len() as u64).to_be_bytes());
    buffer.extend_from_slice(&value);
  }
  // The shared non-cryptographic digest detects the accidental result
  // differences this benchmark compares; it never guards untrusted input.
  ihash::hash256(&buffer)
}

/// Canonical byte form of one cell.
#[must_use]
pub fn canonical_cell(cell: Option<&[u8]>) -> Vec<u8> {
  canonical_parts(cell).1
}

/// Human-readable rendering of the canonical checksum encoding of one cell.
///
/// The leading kind label matches [`canonical_cell`] so diagnostic evidence
/// shows the exact bytes that participate in the row digest.
#[must_use]
pub fn canonical_cell_display(cell: Option<&[u8]>) -> String {
  let (kind, bytes) = canonical_parts(cell);
  match kind {
    CellKind::Null => String::from("null"),
    CellKind::Empty => String::from("empty"),
    CellKind::Raw => format!("raw_hex:{}", hex_lower(&bytes)),
    CellKind::Int => tagged_cell("int", &bytes[1..]),
    CellKind::Float => tagged_cell("float", &bytes[1..]),
    CellKind::Temporal => tagged_cell("temporal", &bytes[1..]),
    CellKind::Text => tagged_cell("text", &bytes[1..]),
  }
}

/// Renders a tagged canonical payload, falling back to hex for invalid UTF-8.
fn tagged_cell(label: &str, payload: &[u8]) -> String {
  match from_utf8(payload) {
    Ok(text) => format!("{label}:{text}"),
    Err(_) => format!("raw_hex:{}", hex_lower(payload)),
  }
}

/// Encodes `bytes` as lowercase hexadecimal.
pub(crate) fn hex_lower(bytes: &[u8]) -> String {
  const DIGIT_LI: &[u8; 16] = b"0123456789abcdef";
  let mut out = String::with_capacity(bytes.len() * 2);
  for byte in bytes {
    out.push(char::from(DIGIT_LI[usize::from(byte >> 4)]));
    out.push(char::from(DIGIT_LI[usize::from(byte & 0x0f)]));
  }
  out
}

/// Largest integer magnitude exactly representable in IEEE 754 `f64` (`2^53`).
const EXACT_F64_INT_MAX: f64 = 9_007_199_254_740_992.0;

/// Parses exact decimal integers, stripping trailing `.0+` fractions without
/// routing through lossy `f64` conversion.
fn parse_exact_int(text: &str) -> Option<i64> {
  if let Ok(value) = text.parse::<i64>() {
    return Some(value);
  }
  let (whole, frac) = text.split_once('.')?;
  if !frac.is_empty() && frac.bytes().all(|b| b == b'0') {
    return whole.parse::<i64>().ok();
  }
  None
}

/// Returns the canonical cell kind and its canonical byte form.
fn canonical_parts(cell: Option<&[u8]>) -> (CellKind, Vec<u8>) {
  let Some(raw) = cell else {
    return (CellKind::Null, vec![0]);
  };
  let raw = raw.trim_ascii();
  if raw.is_empty() {
    return (CellKind::Empty, vec![1]);
  }
  let Ok(text) = from_utf8(raw) else {
    return (CellKind::Raw, raw.to_vec());
  };
  if let Some(value) = parse_exact_int(text) {
    let mut out = Vec::with_capacity(20);
    out.push(2);
    out.extend_from_slice(Buffer::new().format(value).as_bytes());
    return (CellKind::Int, out);
  }
  if let Ok(value) = text.parse::<f64>()
    && value.is_finite()
  {
    // Only integral floats within f64's exact 53-bit integer range normalize to
    // CellKind::Int; values above 2^53 keep float formatting so i64::MAX and
    // 2^63 cannot collide via saturation or mantissa rounding.
    if value.fract() == 0.0 && (-EXACT_F64_INT_MAX..=EXACT_F64_INT_MAX).contains(&value) {
      let value = value as i64;
      let mut out = Vec::with_capacity(20);
      out.push(2);
      out.extend_from_slice(Buffer::new().format(value).as_bytes());
      return (CellKind::Int, out);
    }
    let value = if value == 0.0 { 0.0 } else { value };
    // Nine significant digits absorb the last-bit differences between a
    // PostgreSQL numeric average and a MySQL double average.
    let mut out = Vec::with_capacity(16);
    out.push(3);
    out.extend_from_slice(format!("{value:.9e}").as_bytes());
    return (CellKind::Float, out);
  }
  if let Some(normalized) = normalize_temporal(text) {
    let mut out = Vec::with_capacity(normalized.len() + 1);
    out.push(4);
    out.extend_from_slice(normalized.as_bytes());
    return (CellKind::Temporal, out);
  }
  let mut out = Vec::with_capacity(raw.len() + 1);
  out.push(5);
  out.extend_from_slice(raw);
  (CellKind::Text, out)
}

/// Normalizes a date or timestamp to its 19-character `YYYY-MM-DD HH:MM:SS`
/// prefix, dropping fractional seconds and a trailing time-zone offset.
fn normalize_temporal(text: &str) -> Option<String> {
  let bytes = text.as_bytes();
  if bytes.len() < 10 || bytes[4] != b'-' || bytes[7] != b'-' {
    return None;
  }
  if !bytes[..10]
    .iter()
    .enumerate()
    .all(|(index, byte)| matches!(index, 4 | 7) || byte.is_ascii_digit())
  {
    return None;
  }
  let head = from_utf8(&bytes[..10]).ok()?;
  if bytes.len() == 10 {
    return Some(String::from(head));
  }
  if bytes.len() < 19 || !matches!(bytes[10], b' ' | b'T') {
    return None;
  }
  let clock_bytes = &bytes[11..19];
  if clock_bytes[2] != b':' || clock_bytes[5] != b':' {
    return None;
  }
  if !clock_bytes
    .iter()
    .enumerate()
    .all(|(index, byte)| matches!(index, 2 | 5) || byte.is_ascii_digit())
  {
    return None;
  }
  let clock = from_utf8(clock_bytes).ok()?;
  Some(format!("{head} {clock}"))
}
