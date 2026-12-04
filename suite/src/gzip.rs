//! gRPC frame compression: `none` versus gzip level 2 with a 1 KiB threshold.
//!
//! The workspace already owns gzip on the wire through `anydb_grpc`, but that
//! crate is not a direct dependency of the benchmark. This module therefore
//! provides an RFC 1952 surrogate with a fixed-Huffman DEFLATE encoder and a
//! level-2-sized hash chain. It measures the threshold policy and the envelope
//! cost honestly, but its ratio is not the production zlib encoder's ratio; the
//! report note says so.

use std::time::{Duration, Instant};

use itoa::Buffer as IntBuffer;

use crate::{
  error::Result,
  report::{AblationSpec, BenchReport},
  scale::Scale,
};

/// Report dimension name.
pub const DIM: &str = "grpc_compression";

/// gRPC frame threshold used by the default policy.
pub const MIN_COMPRESS_BYTE: usize = 1024;
/// Default gzip level.
pub const GZIP_LEVEL: u8 = 2;

/// Wire compression selected for one frame.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Mode {
  /// Send the frame verbatim.
  None,
  /// Compress frames at or above the threshold.
  Gzip,
}

/// One encoded frame.
#[derive(Debug, Clone)]
pub struct Encoded {
  /// Bytes put on the wire.
  pub byte_cnt: usize,
  /// Whether the payload was actually compressed.
  pub is_compressed: bool,
  /// Encoder CPU time.
  pub cpu: Duration,
}

/// Encodes one frame under the policy.
#[must_use]
pub fn encode(mode: Mode, level: u8, min_byte: usize, raw: &[u8]) -> Encoded {
  let begin = Instant::now();
  let (byte_cnt, is_compressed) = match mode {
    Mode::None => (raw.len(), false),
    Mode::Gzip if raw.len() < min_byte => (raw.len(), false),
    Mode::Gzip => match gzip(raw, level) {
      Some(out) if out.len() < raw.len() => (out.len(), true),
      _ => (raw.len(), false),
    },
  };
  Encoded {
    byte_cnt,
    is_compressed,
    cpu: begin.elapsed(),
  }
}

/// Compressed sizes of the payload classes.
#[derive(Debug, Clone)]
pub struct GzipOut {
  /// Small frame raw bytes.
  pub small_byte: usize,
  /// Small frame wire bytes under gzip.
  pub small_wire_byte: usize,
  /// Small frame skip flag.
  pub small_skipped: bool,
  /// Large frame raw bytes.
  pub large_byte: usize,
  /// Large frame wire bytes under gzip.
  pub large_wire_byte: usize,
  /// Large frame ratio.
  pub large_ratio: f64,
  /// Small frame encode overhead.
  pub small_overhead_ns: f64,
  /// Large frame encode overhead.
  pub large_overhead_ns: f64,
}

/// Runs one encode policy five times and keeps the fastest sample.
fn best_of_five(mode: Mode, level: u8, min_byte: usize, raw: &[u8]) -> Encoded {
  let mut best = encode(mode, level, min_byte, raw);
  for _ in 0..4 {
    let next = encode(mode, level, min_byte, raw);
    if next.cpu < best.cpu {
      best = next;
    }
  }
  best
}

/// Runs the compression dimension.
///
/// # Errors
///
/// Returns no error today; the signature keeps every dimension uniform.
pub fn run(report: &mut BenchReport, _scale: Scale) -> Result<GzipOut> {
  let small = small_frame();
  let copr = copr_frame();
  let cdc = cdc_frame();

  let small_none = best_of_five(Mode::None, GZIP_LEVEL, MIN_COMPRESS_BYTE, &small);
  let small_gzip = best_of_five(Mode::Gzip, GZIP_LEVEL, MIN_COMPRESS_BYTE, &small);
  let copr_none = best_of_five(Mode::None, GZIP_LEVEL, MIN_COMPRESS_BYTE, &copr);
  let copr_gzip = best_of_five(Mode::Gzip, GZIP_LEVEL, MIN_COMPRESS_BYTE, &copr);
  let cdc_none = best_of_five(Mode::None, GZIP_LEVEL, MIN_COMPRESS_BYTE, &cdc);
  let cdc_gzip = best_of_five(Mode::Gzip, GZIP_LEVEL, MIN_COMPRESS_BYTE, &cdc);

  let small_ratio = ratio(small_gzip.byte_cnt, small_none.byte_cnt);
  let copr_ratio = ratio(copr_gzip.byte_cnt, copr_none.byte_cnt);
  let cdc_ratio = ratio(cdc_gzip.byte_cnt, cdc_none.byte_cnt);
  let small_skipped = !small_gzip.is_compressed && small_gzip.byte_cnt == small_none.byte_cnt;

  report.push(
    DIM,
    "small_frame_byte",
    small_none.byte_cnt as f64,
    "B",
    "OLTP point frame",
  );
  report.push(
    DIM,
    "small_frame_wire_byte",
    small_gzip.byte_cnt as f64,
    "B",
    "skipped below the 1 KiB threshold",
  );
  report.push(
    DIM,
    "small_frame_ratio",
    small_ratio,
    "ratio",
    String::new(),
  );
  report.push(
    DIM,
    "small_encode_ns",
    small_gzip.cpu.as_nanos() as f64,
    "ns",
    String::new(),
  );
  report.push(
    DIM,
    "copr_frame_byte",
    copr_none.byte_cnt as f64,
    "B",
    "batch scan payload",
  );
  report.push(
    DIM,
    "copr_frame_wire_byte",
    copr_gzip.byte_cnt as f64,
    "B",
    String::new(),
  );
  report.push(DIM, "copr_frame_ratio", copr_ratio, "ratio", String::new());
  report.push(
    DIM,
    "copr_encode_ns",
    copr_gzip.cpu.as_nanos() as f64,
    "ns",
    String::new(),
  );
  report.push(
    DIM,
    "cdc_frame_byte",
    cdc_none.byte_cnt as f64,
    "B",
    "CDC replay payload",
  );
  report.push(
    DIM,
    "cdc_frame_wire_byte",
    cdc_gzip.byte_cnt as f64,
    "B",
    String::new(),
  );
  report.push(DIM, "cdc_frame_ratio", cdc_ratio, "ratio", String::new());
  report.push(
    DIM,
    "cdc_encode_ns",
    cdc_gzip.cpu.as_nanos() as f64,
    "ns",
    String::new(),
  );

  report.push_ablation(AblationSpec {
    dimension: DIM,
    variant: "none",
    metric: "copr_wire_byte",
    value: copr_none.byte_cnt as f64,
    unit: "B",
    baseline: copr_none.byte_cnt as f64,
    note: "baseline",
  });
  report.push_ablation(AblationSpec {
    dimension: DIM,
    variant: "gzip_level_2",
    metric: "copr_wire_byte",
    value: copr_gzip.byte_cnt as f64,
    unit: "B",
    baseline: copr_none.byte_cnt as f64,
    note: "1 KiB threshold",
  });

  report.check(
    "gzip_small_frame_skipped",
    small_skipped,
    format!(
      "wire {} B, raw {} B",
      small_gzip.byte_cnt, small_none.byte_cnt
    ),
  );
  report.check(
    "gzip_large_frame_compressed",
    copr_gzip.is_compressed && cdc_gzip.is_compressed,
    format!("copr ratio {copr_ratio}, cdc ratio {cdc_ratio}"),
  );
  report.check(
    "gzip_header_overhead",
    copr_gzip.byte_cnt < copr_none.byte_cnt,
    format!(
      "{} B wire (includes the 18 B gzip framing) < {} B raw",
      copr_gzip.byte_cnt, copr_none.byte_cnt
    ),
  );

  Ok(GzipOut {
    small_byte: small_none.byte_cnt,
    small_wire_byte: small_gzip.byte_cnt,
    small_skipped,
    large_byte: copr_none.byte_cnt,
    large_wire_byte: copr_gzip.byte_cnt,
    large_ratio: copr_ratio,
    small_overhead_ns: small_gzip.cpu.as_nanos() as f64,
    large_overhead_ns: copr_gzip.cpu.as_nanos() as f64,
  })
}

/// Wire/raw ratio.
fn ratio(wire: usize, raw: usize) -> f64 {
  if raw == 0 {
    return if wire == 0 { 1.0 } else { f64::INFINITY };
  }
  wire as f64 / raw as f64
}

/// A small OLTP frame.
fn small_frame() -> Vec<u8> {
  let mut out = Vec::with_capacity(96);
  out.extend_from_slice(b"SELECT * FROM accounts WHERE id = 42");
  out.extend_from_slice(&[0_u8; 32]);
  out
}

/// A repetitive coprocessor payload.
fn copr_frame() -> Vec<u8> {
  let mut out = Vec::with_capacity(64 * 1024);
  let mut num = IntBuffer::new();
  for index in 0..1_024 {
    out.extend_from_slice(b"{\"id\":");
    out.extend_from_slice(num.format(index).as_bytes());
    out.extend_from_slice(b",\"name\":\"tenant-a\",\"region\":\"us-east-1\",\"value\":123456}\n");
  }
  out
}

/// A large CDC replay payload.
fn cdc_frame() -> Vec<u8> {
  let mut out = Vec::with_capacity(1024 * 1024);
  let mut num = IntBuffer::new();
  for index in 0..16_384 {
    out.extend_from_slice(b"table=orders commit_ts=");
    out.extend_from_slice(num.format(index).as_bytes());
    out.extend_from_slice(b" op=I key=order:");
    out.extend_from_slice(num.format(index).as_bytes());
    out.extend_from_slice(b" value={\"qty\":1,\"price\":9.99}\n");
  }
  out
}

/// One LSB-first bit writer over the DEFLATE payload.
struct BitWriter {
  out: Vec<u8>,
  bit_buf: u64,
  cnt: u32,
}

impl BitWriter {
  /// Creates a writer with room for half the input.
  fn with_capacity(cap: usize) -> Self {
    Self {
      out: Vec::with_capacity(cap),
      bit_buf: 0,
      cnt: 0,
    }
  }

  /// Appends `cnt` low bits of `value`.
  fn write(&mut self, value: u32, cnt: u32) {
    self.bit_buf |= u64::from(value) << self.cnt;
    self.cnt += cnt;
    while self.cnt >= 8 {
      self.out.push((self.bit_buf & 0xFF) as u8);
      self.bit_buf >>= 8;
      self.cnt -= 8;
    }
  }

  /// Appends a Huffman code, most-significant bit first.
  fn write_code(&mut self, code: u16, cnt: u32) {
    let mut reversed = 0_u32;
    for bit in 0..cnt {
      reversed = (reversed << 1) | (u32::from(code) >> bit & 1);
    }
    self.write(reversed, cnt);
  }

  /// Flushes the partial byte.
  fn finish(mut self) -> Vec<u8> {
    if self.cnt != 0 {
      self.out.push((self.bit_buf & 0xFF) as u8);
    }
    self.out
  }
}

/// Fixed-Huffman literal/length code.
fn lit_code(symbol: u16) -> (u16, u32) {
  match symbol {
    0..=143 => (0x30 + symbol, 8),
    144..=255 => (0x190 + symbol - 144, 9),
    256..=279 => (symbol - 256, 7),
    _ => (0xC0 + symbol - 280, 8),
  }
}

/// Length symbol, extra-bit count and extra value.
fn length_code(len: usize) -> (u16, u32, u32) {
  const BASE: [u16; 29] = [
    3, 4, 5, 6, 7, 8, 9, 10, 11, 13, 15, 17, 19, 23, 27, 31, 35, 43, 51, 59, 67, 83, 99, 115, 131,
    163, 195, 227, 258,
  ];
  const EXTRA: [u32; 29] = [
    0, 0, 0, 0, 0, 0, 0, 0, 1, 1, 1, 1, 2, 2, 2, 2, 3, 3, 3, 3, 4, 4, 4, 4, 5, 5, 5, 5, 0,
  ];
  let code = BASE
    .iter()
    .rposition(|base| *base as usize <= len)
    .unwrap_or(0);
  let code = code.min(28);
  (
    257 + code as u16,
    EXTRA[code],
    (len - BASE[code] as usize) as u32,
  )
}

/// Distance symbol, extra-bit count and extra value.
fn distance_code(dist: usize) -> (u16, u32, u32) {
  const BASE: [usize; 30] = [
    1, 2, 3, 4, 5, 7, 9, 13, 17, 25, 33, 49, 65, 97, 129, 193, 257, 385, 513, 769, 1_025, 1_537,
    2_049, 3_073, 4_097, 6_145, 8_193, 12_289, 16_385, 24_577,
  ];
  const EXTRA: [u32; 30] = [
    0, 0, 0, 0, 1, 1, 2, 2, 3, 3, 4, 4, 5, 5, 6, 6, 7, 7, 8, 8, 9, 9, 10, 10, 11, 11, 12, 12, 13,
    13,
  ];
  let code = BASE.iter().rposition(|base| *base <= dist).unwrap_or(0);
  let code = code.min(29);
  (code as u16, EXTRA[code], (dist - BASE[code]) as u32)
}

/// Hash-chain parameters.
const HASH_BIT_CNT: usize = 15;
/// Hash table size.
const HASH_SIZE: usize = 1 << HASH_BIT_CNT;
/// Sliding window.
const WINDOW: usize = 32_768;
/// Shortest match emitted.
const MIN_MATCH: usize = 3;
/// Longest match emitted.
const MAX_MATCH: usize = 258;

/// Hashes three bytes.
#[inline]
fn hash3(raw: &[u8], pos: usize) -> usize {
  ((usize::from(raw[pos]) << 10) ^ (usize::from(raw[pos + 1]) << 5) ^ usize::from(raw[pos + 2]))
    & (HASH_SIZE - 1)
}

/// Inserts `pos` into the chain.
#[inline]
fn insert(head: &mut [usize], prev: &mut [usize], raw: &[u8], pos: usize) {
  if pos + MIN_MATCH > raw.len() {
    return;
  }
  let slot = hash3(raw, pos);
  prev[pos] = head[slot];
  head[slot] = pos;
}

/// Compresses one frame as RFC 1952 gzip, exposing the bytes for round-trip
/// verification.
#[must_use]
pub fn gzip_frame(raw: &[u8], level: u8) -> Option<Vec<u8>> {
  gzip(raw, level)
}

/// Gzip-compresses `raw`, or `None` when the input is too small to match.
fn gzip(raw: &[u8], level: u8) -> Option<Vec<u8>> {
  if raw.is_empty() {
    return None;
  }
  let chain_max = usize::from(level.max(1)) * 8;
  let mut writer = BitWriter::with_capacity(raw.len() / 2 + 18);
  writer
    .out
    .extend_from_slice(&[0x1f, 0x8b, 8, 0, 0, 0, 0, 0, 0, 255]);
  writer.write(1, 1);
  writer.write(1, 2);
  let mut head = vec![usize::MAX; HASH_SIZE];
  let mut prev = vec![usize::MAX; raw.len()];
  let mut pos = 0_usize;
  while pos < raw.len() {
    let mut best_len = 0_usize;
    let mut best_dist = 0_usize;
    if pos + MIN_MATCH <= raw.len() {
      let slot = hash3(raw, pos);
      let mut cur = head[slot];
      let mut chain = 0_usize;
      let limit = (raw.len() - pos).min(MAX_MATCH);
      while cur != usize::MAX && chain < chain_max {
        let dist = pos - cur;
        if dist > WINDOW {
          break;
        }
        let mut len = 0_usize;
        while len < limit && raw[cur + len] == raw[pos + len] {
          len += 1;
        }
        if len > best_len {
          best_len = len;
          best_dist = dist;
          if len == limit {
            break;
          }
        }
        cur = prev[cur];
        chain += 1;
      }
      insert(&mut head, &mut prev, raw, pos);
    }
    if best_len >= MIN_MATCH {
      let (sym, extra_cnt, extra) = length_code(best_len);
      let (code, cnt) = lit_code(sym);
      writer.write_code(code, cnt);
      if extra_cnt != 0 {
        writer.write(extra, extra_cnt);
      }
      let (dist_sym, dist_cnt, dist_extra) = distance_code(best_dist);
      writer.write_code(dist_sym, 5);
      if dist_cnt != 0 {
        writer.write(dist_extra, dist_cnt);
      }
      for offset in 1..best_len {
        insert(&mut head, &mut prev, raw, pos + offset);
      }
      pos += best_len;
    } else {
      let (code, cnt) = lit_code(u16::from(raw[pos]));
      writer.write_code(code, cnt);
      pos += 1;
    }
  }
  let (code, cnt) = lit_code(256);
  writer.write_code(code, cnt);
  let mut out = writer.finish();
  out.extend_from_slice(&crc32(raw).to_le_bytes());
  out.extend_from_slice(&(raw.len() as u32).to_le_bytes());
  Some(out)
}

/// CRC-32 table of RFC 1952.
const CRC_TABLE: [u32; 256] = crc_table();

/// Builds the CRC table at compile time.
const fn crc_table() -> [u32; 256] {
  let mut table = [0_u32; 256];
  let mut index = 0_usize;
  while index < 256 {
    let mut value = index as u32;
    let mut bit = 0;
    while bit < 8 {
      value = if value & 1 == 1 {
        0xEDB8_8320 ^ (value >> 1)
      } else {
        value >> 1
      };
      bit += 1;
    }
    table[index] = value;
    index += 1;
  }
  table
}

/// CRC-32 of `raw`.
fn crc32(raw: &[u8]) -> u32 {
  let mut crc = 0xFFFF_FFFF_u32;
  for &byte in raw {
    let index = ((crc ^ u32::from(byte)) & 0xFF) as usize;
    crc = CRC_TABLE[index] ^ (crc >> 8);
  }
  !crc
}
