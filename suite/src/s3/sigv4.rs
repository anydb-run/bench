//! Pure AWS SigV4 header signing and deterministic payload generation.
//!
//! The signer needs no HTTP stack: it builds the canonical request from the
//! method, path, query and the three signed headers (`host`, `x-amz-date`,
//! `x-amz-content-sha256`), then derives the signing key with the standard
//! HMAC chain. Timestamps use integer civil-date math, so no locale or time
//! zone state leaks into the benchmark. Payload bytes and their stream digest
//! are pure functions of `(seed, offset)`, which lets multi-megabyte objects
//! verify byte-for-byte in `O(1)` memory.

use core::hash::Hasher;

use anydb_base::crypto::{hmac_sha256, sha256};
use ihash::IHasher;

use crate::s3::tier_amp::PayloadPattern;

/// `x-amz-content-sha256` marker of an unsigned request body.
pub const UNSIGNED_PAYLOAD: &str = "UNSIGNED-PAYLOAD";
/// Service name of every SigV4 credential scope.
const SERVICE: &str = "s3";
/// Signing algorithm tag of the authorization header.
const ALGORITHM: &str = "AWS4-HMAC-SHA256";
/// Seconds of one UTC day.
const SECS_PER_DAY: i64 = 86_400;
/// Stack buffer size of the streaming expected digest.
const EXPECTED_CHUNK_BYTE: usize = 4_096;
/// Lowercase hex digits, as SigV4 signatures and payload hashes require.
const HEX_DIGIT: &[u8; 16] = b"0123456789abcdef";
/// Uppercase hex digits, as RFC 3986 / SigV4 percent-encoding requires.
const URI_HEX_DIGIT: &[u8; 16] = b"0123456789ABCDEF";

/// Inputs of one SigV4 header signature.
#[derive(Debug, Clone, Copy)]
pub struct SignInput<'a> {
  /// HTTP method (`GET`, `PUT`, `POST`, `DELETE`, `HEAD`).
  pub method: &'a str,
  /// `Host` header value, including a non-default port.
  pub host: &'a str,
  /// Request path without a query string.
  pub path: &'a str,
  /// Raw query string without the leading `?`.
  pub query: &'a str,
  /// Access key identifier.
  pub access_key: &'a str,
  /// Secret access key bytes.
  pub secret: &'a [u8],
  /// Signing region.
  pub region: &'a str,
  /// Unix timestamp in seconds.
  pub now_secs: i64,
  /// `x-amz-content-sha256` value (a digest or [`UNSIGNED_PAYLOAD`]).
  pub payload_sha256: &'a str,
}

/// Headers produced by [`sign_headers`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SignedHeaders {
  /// Complete `Authorization` header value.
  pub authorization: String,
  /// `x-amz-date` value formatted as `YYYYMMDDTHHMMSSZ`.
  pub amz_date: String,
  /// `x-amz-content-sha256` value copied from the input.
  pub content_sha256: String,
}

/// Signs one request with AWS SigV4 and returns the three signed headers.
#[must_use]
pub fn sign_headers(input: &SignInput<'_>) -> SignedHeaders {
  let (date, amz_date) = format_amz_date(input.now_secs);
  let canonical_hdr = format!(
    "host:{}\nx-amz-content-sha256:{}\nx-amz-date:{amz_date}\n",
    collapse_ows(input.host),
    input.payload_sha256
  );
  let signed_hdr = "host;x-amz-content-sha256;x-amz-date";
  let canonical_req = format!(
    "{}\n{}\n{}\n{canonical_hdr}\n{signed_hdr}\n{}",
    input.method,
    canonical_uri(input.path),
    canonical_query(input.query),
    input.payload_sha256
  );
  let scope = format!("{date}/{}/{SERVICE}/aws4_request", input.region);
  let string_to_sign = format!(
    "{ALGORITHM}\n{amz_date}\n{scope}\n{}",
    sha256_hex(canonical_req.as_bytes())
  );
  let key = signing_key(input.secret, &date, input.region);
  let signature = hex_encode(&hmac_sha256(&key, string_to_sign.as_bytes()));
  let authorization = format!(
    "{ALGORITHM} Credential={}/{scope}, SignedHeaders={signed_hdr}, Signature={signature}",
    input.access_key
  );
  SignedHeaders {
    authorization,
    amz_date,
    content_sha256: input.payload_sha256.to_owned(),
  }
}

/// Derives the SigV4 signing key for one date, region and service.
fn signing_key(secret: &[u8], date: &str, region: &str) -> [u8; 32] {
  let mut first = Vec::with_capacity(4 + secret.len());
  first.extend_from_slice(b"AWS4");
  first.extend_from_slice(secret);
  let k_date = hmac_sha256(&first, date.as_bytes());
  let k_region = hmac_sha256(&k_date, region.as_bytes());
  let k_service = hmac_sha256(&k_region, SERVICE.as_bytes());
  hmac_sha256(&k_service, b"aws4_request")
}

/// Lowercase hexadecimal SHA-256 digest of `data`.
#[must_use]
pub fn sha256_hex(data: &[u8]) -> String {
  hex_encode(&sha256(data))
}

/// Lowercase hexadecimal encoding of `bytes`.
#[must_use]
pub fn hex_encode(bytes: &[u8]) -> String {
  let mut out = String::with_capacity(bytes.len() * 2);
  for &byte in bytes {
    out.push(HEX_DIGIT[(byte >> 4) as usize] as char);
    out.push(HEX_DIGIT[(byte & 0x0f) as usize] as char);
  }
  out
}

/// Formats Unix seconds as `(YYYYMMDD, YYYYMMDDTHHMMSSZ)` in UTC.
#[must_use]
pub fn format_amz_date(unix_secs: i64) -> (String, String) {
  let days = unix_secs.div_euclid(SECS_PER_DAY);
  let rem = unix_secs.rem_euclid(SECS_PER_DAY) as u32;
  let hour = rem / 3_600;
  let minute = (rem % 3_600) / 60;
  let second = rem % 60;
  let (year, month, day) = civil_from_days(days);
  let date = format!("{year:04}{month:02}{day:02}");
  let amz_date = format!("{date}T{hour:02}{minute:02}{second:02}Z");
  (date, amz_date)
}

/// Converts days since `1970-01-01` into a proleptic Gregorian date.
///
/// Howard Hinnant's `civil_from_days` integer algorithm: shift to the March
/// based year, split the 400-year era, and recover the month from the day of
/// year without a table.
fn civil_from_days(days: i64) -> (i64, u8, u8) {
  let shifted = days + 719_468;
  let era = shifted.div_euclid(146_097);
  let doe = shifted - era * 146_097;
  let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
  let year = yoe + era * 400;
  let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
  let month_pos = (5 * doy + 2) / 153;
  let day = doy - (153 * month_pos + 2) / 5 + 1;
  let month = if month_pos < 10 {
    month_pos + 3
  } else {
    month_pos - 9
  };
  let year = year + i64::from(month <= 2);
  (year, month as u8, day as u8)
}

/// Normalizes a request path into a SigV4 `CanonicalURI`.
///
/// Every segment is percent-decoded and re-encoded with the unreserved set of
/// the specification, so an already encoded path signs identically to its raw
/// spelling while `/` separators stay literal.
#[must_use]
pub fn canonical_uri(raw_path: &str) -> String {
  if raw_path.is_empty() || raw_path == "/" {
    return String::from("/");
  }
  let normalized = raw_path.strip_prefix('/').unwrap_or(raw_path);
  let mut out = String::with_capacity(normalized.len() + 1);
  for segment in normalized.split('/') {
    out.push('/');
    out.push_str(&uri_encode(&percent_decode(segment), true));
  }
  out
}

/// Builds the sorted SigV4 `CanonicalQueryString` from a raw query string.
#[must_use]
pub fn canonical_query(raw_query: &str) -> String {
  if raw_query.is_empty() {
    return String::new();
  }
  let mut pair_li: Vec<(String, String)> = Vec::new();
  for pair in raw_query.split('&') {
    if pair.is_empty() {
      continue;
    }
    let (key_raw, value_raw) = pair.split_once('=').unwrap_or((pair, ""));
    pair_li.push((
      uri_encode(&percent_decode(key_raw), true),
      uri_encode(&percent_decode(value_raw), true),
    ));
  }
  pair_li.sort();
  let mut out = String::new();
  for (idx, (key, value)) in pair_li.iter().enumerate() {
    if idx > 0 {
      out.push('&');
    }
    out.push_str(key);
    out.push('=');
    out.push_str(value);
  }
  out
}

/// Percent-encodes `raw` with the SigV4 unreserved set and uppercase hex digits.
#[must_use]
pub fn uri_encode(raw: &str, encode_slash: bool) -> String {
  let mut out = String::with_capacity(raw.len());
  for &byte in raw.as_bytes() {
    let keep = byte.is_ascii_alphanumeric()
      || matches!(byte, b'-' | b'_' | b'.' | b'~')
      || (!encode_slash && byte == b'/');
    if keep {
      out.push(byte as char);
    } else {
      out.push('%');
      out.push(URI_HEX_DIGIT[(byte >> 4) as usize] as char);
      out.push(URI_HEX_DIGIT[(byte & 0x0f) as usize] as char);
    }
  }
  out
}

/// Percent-decodes `%XX` escapes; malformed input is kept verbatim.
fn percent_decode(raw: &str) -> String {
  if !raw.as_bytes().contains(&b'%') {
    return raw.to_owned();
  }
  let bytes = raw.as_bytes();
  let mut out = Vec::with_capacity(bytes.len());
  let mut idx = 0;
  while idx < bytes.len() {
    if bytes[idx] == b'%'
      && let (Some(&hi), Some(&lo)) = (bytes.get(idx + 1), bytes.get(idx + 2))
      && let (Some(hi_val), Some(lo_val)) = (hex_value(hi), hex_value(lo))
    {
      out.push((hi_val << 4) | lo_val);
      idx += 3;
      continue;
    }
    out.push(bytes[idx]);
    idx += 1;
  }
  String::from_utf8_lossy(&out).into_owned()
}

/// Value of one hexadecimal digit.
fn hex_value(byte: u8) -> Option<u8> {
  match byte {
    b'0'..=b'9' => Some(byte - b'0'),
    b'a'..=b'f' => Some(byte - b'a' + 10),
    b'A'..=b'F' => Some(byte - b'A' + 10),
    _ => None,
  }
}

/// Trims `raw` and collapses runs of spaces and tabs into one space.
fn collapse_ows(raw: &str) -> String {
  let trimmed = raw.trim();
  let mut out = String::with_capacity(trimmed.len());
  let mut in_space = false;
  for ch in trimmed.chars() {
    if ch == ' ' || ch == '\t' {
      if !in_space {
        out.push(' ');
        in_space = true;
      }
    } else {
      out.push(ch);
      in_space = false;
    }
  }
  out
}

/// Fills `out` with the payload bytes of `[offset, offset + out.len())`.
pub fn fill_payload_chunk(seed: u64, offset: u64, out: &mut [u8]) {
  fill_payload_chunk_pattern(PayloadPattern::Uniform, seed, offset, out);
}

/// Fills `out` using the requested [`PayloadPattern`].
pub fn fill_payload_chunk_pattern(pattern: PayloadPattern, seed: u64, offset: u64, out: &mut [u8]) {
  for (idx, slot) in out.iter_mut().enumerate() {
    *slot = pattern_byte(pattern, seed, offset.wrapping_add(idx as u64));
  }
}

/// Whether `data` matches the payload bytes of `[offset, offset + data.len())`.
#[must_use]
pub fn verify_payload_chunk(seed: u64, offset: u64, data: &[u8]) -> bool {
  verify_payload_chunk_pattern(PayloadPattern::Uniform, seed, offset, data)
}

/// Whether `data` matches the deterministic payload for `pattern`.
#[must_use]
pub fn verify_payload_chunk_pattern(
  pattern: PayloadPattern,
  seed: u64,
  offset: u64,
  data: &[u8],
) -> bool {
  data
    .iter()
    .enumerate()
    .all(|(idx, byte)| *byte == pattern_byte(pattern, seed, offset.wrapping_add(idx as u64)))
}

/// One byte of the deterministic payload of `pattern` and `seed` at `index`.
fn pattern_byte(pattern: PayloadPattern, seed: u64, index: u64) -> u8 {
  let effective_idx = match pattern {
    PayloadPattern::Uniform => index,
    PayloadPattern::Repeated => index & 63,
  };
  payload_byte(seed, effective_idx)
}

/// One byte of the deterministic payload of `seed` at `index`.
fn payload_byte(seed: u64, index: u64) -> u8 {
  let mixed = index.wrapping_mul(0x9E37_79B9_7F4A_7C15)
    ^ seed.wrapping_mul(0xBF58_476D_1CE4_E5B9)
    ^ (index >> 7);
  (mixed ^ (mixed >> 32)) as u8
}

/// Incremental 64-bit digest of a received or generated byte stream.
///
/// Bytes are folded in fixed [`EXPECTED_CHUNK_BYTE`] blocks, so the result
/// depends only on the byte stream and never on how the caller split it.
#[derive(Debug, Clone)]
pub struct StreamDigest {
  /// Folded state of every completed block.
  state: u64,
  /// Bytes of the block that is still being filled.
  block: [u8; EXPECTED_CHUNK_BYTE],
  /// Bytes held in `block`.
  fill: usize,
  /// Bytes fed into the digest.
  byte_cnt: u64,
}

impl StreamDigest {
  /// Creates an empty digest.
  #[must_use]
  pub fn new() -> Self {
    Self {
      state: 0,
      block: [0_u8; EXPECTED_CHUNK_BYTE],
      fill: 0,
      byte_cnt: 0,
    }
  }

  /// Feeds one received chunk.
  pub fn update(&mut self, data: &[u8]) {
    self.byte_cnt = self.byte_cnt.saturating_add(data.len() as u64);
    let mut rest = data;
    while !rest.is_empty() {
      let room = EXPECTED_CHUNK_BYTE - self.fill;
      let take = room.min(rest.len());
      self.block[self.fill..self.fill + take].copy_from_slice(&rest[..take]);
      self.fill += take;
      rest = &rest[take..];
      if self.fill == EXPECTED_CHUNK_BYTE {
        self.state = fold(self.state, hash_block(&self.block[..self.fill]));
        self.fill = 0;
      }
    }
  }

  /// Finalizes the 64-bit digest without consuming the state.
  #[must_use]
  pub fn digest(&self) -> u64 {
    let state = if self.fill == 0 {
      self.state
    } else {
      fold(self.state, hash_block(&self.block[..self.fill]))
    };
    fold(state, self.byte_cnt)
  }

  /// Bytes fed into the digest.
  #[must_use]
  pub fn byte_cnt(&self) -> u64 {
    self.byte_cnt
  }
}

/// Hashes one block of `data` in a single `ihash` call.
fn hash_block(data: &[u8]) -> u64 {
  let mut hasher = IHasher::new();
  hasher.write(data);
  hasher.finish()
}

/// Chains one completed block hash into the running state.
fn fold(state: u64, block: u64) -> u64 {
  let mut hasher = IHasher::new();
  hasher.write(&state.to_le_bytes());
  hasher.write(&block.to_le_bytes());
  hasher.finish()
}

impl Default for StreamDigest {
  fn default() -> Self {
    Self::new()
  }
}

/// Digest of the first `len` generated payload bytes of `seed`.
///
/// The data never leaves a fixed stack buffer, so a multi-megabyte object
/// costs `O(1)` memory to compare against a streamed read.
#[must_use]
pub fn expected_digest(seed: u64, len: u64) -> u64 {
  expected_digest_pattern(PayloadPattern::Uniform, seed, len)
}

/// Digest of the first `len` generated payload bytes for `pattern` and `seed`.
#[must_use]
pub fn expected_digest_pattern(pattern: PayloadPattern, seed: u64, len: u64) -> u64 {
  let mut digest = StreamDigest::new();
  let mut buf = [0_u8; EXPECTED_CHUNK_BYTE];
  let mut offset = 0_u64;
  while offset < len {
    let take = ((len - offset) as usize).min(EXPECTED_CHUNK_BYTE);
    fill_payload_chunk_pattern(pattern, seed, offset, &mut buf[..take]);
    digest.update(&buf[..take]);
    offset += take as u64;
  }
  digest.digest()
}
