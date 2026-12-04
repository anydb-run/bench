//! Order-independent result checksums for cross-engine comparison.
//!
//! SQL engines legitimately differ in numeric formatting (`1` versus `1.0`)
//! and in the order they emit rows that tie on an `ORDER BY`. The checksum
//! therefore canonicalizes every cell before hashing and folds row digests
//! with wrapping addition, so two targets match when they returned the same
//! multiset of rows regardless of formatting or tie order.

use core::str::from_utf8;

use itoa::Buffer;

/// Number of 64-bit lanes of one multiset checksum.
const LANE_CNT: usize = 4;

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
  hash256(&buffer)
}

/// Non-cryptographic 256-bit digest used by the comparison checksums.
///
/// Four independently seeded FNV-1a lanes are enough to detect the accidental
/// result differences this benchmark compares; the digest never guards
/// untrusted input.
#[must_use]
fn hash256(input: &[u8]) -> [u8; 32] {
  const SEED_LI: [u64; LANE_CNT] = [
    0xcbf2_9ce4_8422_2325,
    0x9e37_79b9_7f4a_7c15,
    0xd6e8_feb8_6659_fd93,
    0x85eb_ca6b_1b87_3593,
  ];
  let len = input.len() as u64;
  let mut out = [0_u8; 32];
  for (index, seed) in SEED_LI.iter().enumerate() {
    let digest = fnv1a(*seed ^ len, input);
    out[index * 8..index * 8 + 8].copy_from_slice(&digest.to_le_bytes());
  }
  out
}

/// One avalanche-mixed FNV-1a lane.
fn fnv1a(seed: u64, input: &[u8]) -> u64 {
  let mut hash = seed;
  for &byte in input {
    hash ^= u64::from(byte);
    hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
  }
  hash ^= hash >> 33;
  hash = hash.wrapping_mul(0xff51_afd7_ed55_8ccd);
  hash ^= hash >> 33;
  hash
}

/// Canonical byte form of one cell.
#[must_use]
pub fn canonical_cell(cell: Option<&[u8]>) -> Vec<u8> {
  let Some(raw) = cell else {
    return vec![0];
  };
  let raw = raw.trim_ascii();
  if raw.is_empty() {
    return vec![1];
  }
  let Ok(text) = from_utf8(raw) else {
    return raw.to_vec();
  };
  if let Ok(value) = text.parse::<i64>() {
    let mut out = Vec::with_capacity(20);
    out.push(2);
    out.extend_from_slice(Buffer::new().format(value).as_bytes());
    return out;
  }
  if let Ok(value) = text.parse::<f64>()
    && value.is_finite()
  {
    // Integral floats share the integer encoding, so `1`, `1.0` and `1.000`
    // produce one canonical form.
    if value.fract() == 0.0 && value >= i64::MIN as f64 && value <= i64::MAX as f64 {
      let value = value as i64;
      let mut out = Vec::with_capacity(20);
      out.push(2);
      out.extend_from_slice(Buffer::new().format(value).as_bytes());
      return out;
    }
    let value = if value == 0.0 { 0.0 } else { value };
    // Nine significant digits absorb the last-bit differences between a
    // PostgreSQL numeric average and a MySQL double average.
    let mut out = Vec::with_capacity(16);
    out.push(3);
    out.extend_from_slice(format!("{value:.9e}").as_bytes());
    return out;
  }
  if let Some(normalized) = normalize_temporal(text) {
    let mut out = Vec::with_capacity(normalized.len() + 1);
    out.push(4);
    out.extend_from_slice(normalized.as_bytes());
    return out;
  }
  let mut out = Vec::with_capacity(raw.len() + 1);
  out.push(5);
  out.extend_from_slice(raw);
  out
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
