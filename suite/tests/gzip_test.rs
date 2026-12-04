//! Compression policy thresholds and a fixed-Huffman inflate round trip.

use std::error::Error;

use anydb_bench::gzip::{Mode, encode, gzip_frame};

/// One fixed-Huffman lit/len code.
fn lit_code(symbol: u16) -> (u16, u32) {
  match symbol {
    0..=143 => (0x30 + symbol, 8),
    144..=255 => (0x190 + symbol - 144, 9),
    256..=279 => (symbol - 256, 7),
    _ => (0xC0 + symbol - 280, 8),
  }
}

/// Length base and extra bits.
const LEN_BASE: [usize; 29] = [
  3, 4, 5, 6, 7, 8, 9, 10, 11, 13, 15, 17, 19, 23, 27, 31, 35, 43, 51, 59, 67, 83, 99, 115, 131,
  163, 195, 227, 258,
];
/// Length extra bits.
const LEN_EXTRA: [u32; 29] = [
  0, 0, 0, 0, 0, 0, 0, 0, 1, 1, 1, 1, 2, 2, 2, 2, 3, 3, 3, 3, 4, 4, 4, 4, 5, 5, 5, 5, 0,
];
/// Distance base.
const DIST_BASE: [usize; 30] = [
  1, 2, 3, 4, 5, 7, 9, 13, 17, 25, 33, 49, 65, 97, 129, 193, 257, 385, 513, 769, 1_025, 1_537,
  2_049, 3_073, 4_097, 6_145, 8_193, 12_289, 16_385, 24_577,
];
/// Distance extra bits.
const DIST_EXTRA: [u32; 30] = [
  0, 0, 0, 0, 1, 1, 2, 2, 3, 3, 4, 4, 5, 5, 6, 6, 7, 7, 8, 8, 9, 9, 10, 10, 11, 11, 12, 12, 13, 13,
];

/// LSB-first bit reader.
struct BitReader<'a> {
  data: &'a [u8],
  byte: usize,
  bit: u32,
}

impl<'a> BitReader<'a> {
  fn new(data: &'a [u8]) -> Self {
    Self {
      data,
      byte: 0,
      bit: 0,
    }
  }

  fn bit(&mut self) -> Result<u32, &'static str> {
    let byte = *self.data.get(self.byte).ok_or("truncated deflate stream")?;
    let value = u32::from((byte >> self.bit) & 1);
    self.bit += 1;
    if self.bit == 8 {
      self.bit = 0;
      self.byte += 1;
    }
    Ok(value)
  }

  fn read_bit_li(&mut self, cnt: u32) -> Result<u32, &'static str> {
    let mut value = 0_u32;
    for shift in 0..cnt {
      value |= self.bit()? << shift;
    }
    Ok(value)
  }

  fn huffman(&mut self, table: &[(u16, u8, u16)]) -> Result<u16, &'static str> {
    let mut code = 0_u16;
    for len in 1..=9_u8 {
      code = (code << 1) | self.bit()? as u16;
      for (candidate, candidate_len, symbol) in table {
        if *candidate_len == len && *candidate == code {
          return Ok(*symbol);
        }
      }
    }
    Err("invalid fixed Huffman code")
  }
}

/// Decodes a gzip stream produced by the benchmark encoder.
fn inflate(gzip: &[u8]) -> Result<Vec<u8>, &'static str> {
  if gzip.len() < 18 || gzip[0] != 0x1f || gzip[1] != 0x8b || gzip[2] != 8 {
    return Err("bad gzip header");
  }
  let body = &gzip[10..gzip.len() - 8];
  let mut reader = BitReader::new(body);
  let final_block = reader.bit()?;
  let block_type = reader.read_bit_li(2)?;
  if final_block != 1 || block_type != 1 {
    return Err("expected one final fixed-Huffman block");
  }
  let mut lit_table = Vec::with_capacity(288);
  for symbol in 0..288_u16 {
    let (code, len) = lit_code(symbol);
    lit_table.push((code, len as u8, symbol));
  }
  let dist_table: Vec<(u16, u8, u16)> = (0..30_u16).map(|symbol| (symbol, 5_u8, symbol)).collect();

  let mut out = Vec::new();
  loop {
    let symbol = reader.huffman(&lit_table)?;
    match symbol {
      0..=255 => out.push(symbol as u8),
      256 => break,
      _ => {
        let index = usize::from(symbol - 257);
        let base = *LEN_BASE.get(index).ok_or("bad length symbol")?;
        let extra_cnt = *LEN_EXTRA.get(index).ok_or("bad length symbol")?;
        let len = base + reader.read_bit_li(extra_cnt)? as usize;
        let dist_symbol = reader.huffman(&dist_table)?;
        let dist_index = usize::from(dist_symbol);
        let dist = *DIST_BASE.get(dist_index).ok_or("bad distance symbol")?
          + reader.read_bit_li(*DIST_EXTRA.get(dist_index).ok_or("bad distance symbol")?)? as usize;
        if dist == 0 || dist > out.len() {
          return Err("distance escaped the output window");
        }
        for _ in 0..len {
          let byte = out[out.len() - dist];
          out.push(byte);
        }
      }
    }
  }
  Ok(out)
}

/// CRC-32 of RFC 1952.
fn crc32(raw: &[u8]) -> u32 {
  let mut crc = 0xFFFF_FFFF_u32;
  for &byte in raw {
    crc ^= u32::from(byte);
    for _ in 0..8 {
      crc = if crc & 1 == 1 {
        0xEDB8_8320 ^ (crc >> 1)
      } else {
        crc >> 1
      };
    }
  }
  !crc
}

/// Repetitive payload that exercises long matches.
fn payload() -> Vec<u8> {
  let mut out = Vec::new();
  for index in 0..4_096 {
    out.extend_from_slice(b"{\"tenant\":\"a\",\"region\":\"us-east-1\",\"row\":");
    out.extend_from_slice(index.to_string().as_bytes());
    out.extend_from_slice(b"}\n");
  }
  out
}

#[test]
fn small_frame_skips_compression() {
  let raw = b"SELECT 1".to_vec();
  let out = encode(Mode::Gzip, 2, 1_024, &raw);
  assert!(!out.is_compressed);
  assert_eq!(out.byte_cnt, raw.len());
}

#[test]
fn large_frame_shrinks_and_round_trips() -> Result<(), Box<dyn Error>> {
  let raw = payload();
  let out = encode(Mode::Gzip, 2, 1_024, &raw);
  assert!(out.is_compressed);
  assert!(out.byte_cnt < raw.len());
  let frame = gzip_frame(&raw, 2).ok_or("encoder refused a non-empty frame")?;
  assert_eq!(frame.len(), out.byte_cnt);

  let decoded = inflate(&frame)?;
  assert_eq!(decoded, raw);
  let size = u32::from_le_bytes(frame[frame.len() - 4..].try_into().map_err(|_| "isize")?);
  assert_eq!(size as usize, raw.len());
  let crc = u32::from_le_bytes(
    frame[frame.len() - 8..frame.len() - 4]
      .try_into()
      .map_err(|_| "crc")?,
  );
  assert_eq!(crc, crc32(&raw));
  Ok(())
}

#[test]
fn incompressible_payload_is_left_on_the_wire() {
  let mut state = 0x1234_5678_u32;
  let mut raw = Vec::with_capacity(4_096);
  for _ in 0..4_096 {
    state = state.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
    raw.push((state >> 24) as u8);
  }
  let out = encode(Mode::Gzip, 2, 1_024, &raw);
  assert_eq!(out.byte_cnt, raw.len());
  assert!(!out.is_compressed);
}
