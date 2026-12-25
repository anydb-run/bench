//! Wire-protocol parsers shared by the PostgreSQL and MySQL clients.
//!
//! The clients only need the simple-query text protocol: one SQL string in,
//! text cells out. These helpers decode exactly those messages and are public
//! so the integration tests can exercise them without a live server.

use crate::error::{Error, Result};

/// Largest accepted logical wire frame, keeping a corrupt length or unbounded
/// MySQL continuation from exhausting the harness process.
pub const MAX_FRAME_LEN: usize = 256 << 20;

/// Default MySQL client capability set requested during the handshake.
pub const MY_CLIENT_CAPABILITY: u32 = MY_CLIENT_LONG_PASSWORD
  | MY_CLIENT_LONG_FLAG
  | MY_CLIENT_CONNECT_WITH_DB
  | MY_CLIENT_PROTOCOL_41
  | MY_CLIENT_TRANSACTIONS
  | MY_CLIENT_SECURE_CONNECTION
  | MY_CLIENT_PLUGIN_AUTH;

/// `CLIENT_LONG_PASSWORD`.
pub const MY_CLIENT_LONG_PASSWORD: u32 = 0x0000_0001;
/// `CLIENT_LONG_FLAG`.
pub const MY_CLIENT_LONG_FLAG: u32 = 0x0000_0004;
/// `CLIENT_CONNECT_WITH_DB`.
pub const MY_CLIENT_CONNECT_WITH_DB: u32 = 0x0000_0008;
/// `CLIENT_PROTOCOL_41`.
pub const MY_CLIENT_PROTOCOL_41: u32 = 0x0000_0200;
/// `CLIENT_TRANSACTIONS`.
pub const MY_CLIENT_TRANSACTIONS: u32 = 0x0000_2000;
/// `CLIENT_SECURE_CONNECTION`.
pub const MY_CLIENT_SECURE_CONNECTION: u32 = 0x0000_8000;
/// `CLIENT_PLUGIN_AUTH`.
pub const MY_CLIENT_PLUGIN_AUTH: u32 = 0x0008_0000;

/// Parsed MySQL initial handshake.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MyHandshake {
  /// Server version string.
  pub server_version: String,
  /// Connection id.
  pub connection_id: u32,
  /// Server capability flags.
  pub capability: u32,
  /// Server default character set.
  pub charset: u8,
  /// Authentication plugin requested by the server.
  pub plugin: String,
  /// Authentication salt.
  pub salt: Vec<u8>,
}

/// One column announced by a PostgreSQL `RowDescription` frame.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PgColumnDesc {
  /// Result column name.
  pub name: String,
  /// PostgreSQL type OID.
  pub type_oid: u32,
}

/// One column announced by a MySQL `ColumnDefinition41` packet.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MyColumnDesc {
  /// Result column name.
  pub name: String,
  /// MySQL protocol column type byte.
  pub column_type: u8,
  /// Character set id.
  pub charset: u16,
  /// Column flags.
  pub flags: u16,
  /// Number of decimals.
  pub decimals: u8,
}

/// Reads one PostgreSQL `DataRow` body.
///
/// # Errors
///
/// Returns a wire error when the field count, a cell length or the trailing
/// cursor is malformed.
pub fn pg_data_row(body: &[u8]) -> Result<Vec<Option<Vec<u8>>>> {
  let mut pos = 0;
  let count = read_i16(body, &mut pos)?;
  if count < 0 {
    return Err(Error::Wire(String::from("negative PostgreSQL field count")));
  }
  let mut row = Vec::with_capacity(count as usize);
  for _ in 0..count {
    let len = read_i32(body, &mut pos)?;
    if len == -1 {
      row.push(None);
      continue;
    }
    if len < 0 {
      return Err(Error::Wire(String::from("negative PostgreSQL cell length")));
    }
    let len = len as usize;
    let end = pos
      .checked_add(len)
      .ok_or_else(|| Error::Wire(String::from("PostgreSQL cell length overflow")))?;
    if end > body.len() {
      return Err(Error::Wire(String::from(
        "PostgreSQL cell exceeds the frame",
      )));
    }
    row.push(Some(body[pos..end].to_vec()));
    pos = end;
  }
  if pos != body.len() {
    return Err(Error::Wire(String::from(
      "PostgreSQL DataRow has trailing bytes",
    )));
  }
  Ok(row)
}

/// Reads one PostgreSQL `RowDescription` body.
///
/// # Errors
///
/// Returns a wire error when the field count or any column descriptor is
/// truncated or when trailing bytes remain.
pub fn pg_row_description(body: &[u8]) -> Result<Vec<PgColumnDesc>> {
  let mut pos = 0;
  let count = read_i16(body, &mut pos)?;
  if count < 0 {
    return Err(Error::Wire(String::from("negative PostgreSQL field count")));
  }
  let mut column_li = Vec::with_capacity(count as usize);
  for _ in 0..count {
    let start = pos;
    while pos < body.len() && body[pos] != 0 {
      pos += 1;
    }
    if pos >= body.len() {
      return Err(Error::Wire(String::from(
        "unterminated PostgreSQL column name",
      )));
    }
    let name = String::from_utf8_lossy(&body[start..pos]).into_owned();
    pos += 1;
    // table oid, column attribute number
    take(body, &mut pos, 4 + 2)?;
    let raw = take(body, &mut pos, 4)?;
    let type_oid = u32::from_be_bytes([raw[0], raw[1], raw[2], raw[3]]);
    // type size, type modifier, format code
    take(body, &mut pos, 2 + 4 + 2)?;
    column_li.push(PgColumnDesc { name, type_oid });
  }
  if pos != body.len() {
    return Err(Error::Wire(String::from(
      "PostgreSQL RowDescription has trailing bytes",
    )));
  }
  Ok(column_li)
}

/// Reads one MySQL `ColumnDefinition41` packet.
///
/// # Errors
///
/// Returns a wire error when the packet is truncated or when the fixed-length
/// trailer is shorter than the mandatory `ColumnDefinition41` fields.
pub fn my_column_desc(payload: &[u8]) -> Result<MyColumnDesc> {
  let mut pos = 0;
  // catalog, schema, table, org_table
  for _ in 0..4 {
    my_lenenc_bytes(payload, &mut pos).map(|_| ())?;
  }
  let name = match my_lenenc_bytes(payload, &mut pos)? {
    Some(raw) => String::from_utf8_lossy(raw).into_owned(),
    None => String::new(),
  };
  // org_name
  my_lenenc_bytes(payload, &mut pos).map(|_| ())?;
  let fixed_len = my_lenenc_int(payload, &mut pos)?
    .ok_or_else(|| Error::Wire(String::from("MySQL column definition has no fixed length")))?;
  let fixed_len = usize::try_from(fixed_len)
    .map_err(|err| Error::Wire(format!("MySQL column fixed length: {err}")))?;
  const MANDATORY_LEN: usize = 2 + 4 + 1 + 2 + 1;
  if fixed_len < MANDATORY_LEN {
    return Err(Error::Wire(String::from(
      "MySQL column definition fixed fields are truncated",
    )));
  }
  let charset_raw = take(payload, &mut pos, 2)?;
  let charset = u16::from_le_bytes([charset_raw[0], charset_raw[1]]);
  take(payload, &mut pos, 4)?;
  let column_type = take(payload, &mut pos, 1)?[0];
  let flags_raw = take(payload, &mut pos, 2)?;
  let flags = u16::from_le_bytes([flags_raw[0], flags_raw[1]]);
  let decimals = take(payload, &mut pos, 1)?[0];
  take(payload, &mut pos, fixed_len - MANDATORY_LEN)?;
  if pos != payload.len() {
    return Err(Error::Wire(String::from(
      "MySQL column definition has trailing bytes",
    )));
  }
  Ok(MyColumnDesc {
    name,
    column_type,
    charset,
    flags,
    decimals,
  })
}

/// Decodes a PostgreSQL `ErrorResponse` into `(sqlstate, message)`.
#[must_use]
pub fn pg_error(body: &[u8]) -> (String, String) {
  let mut sqlstate = String::from("XX000");
  let mut message = String::new();
  let mut pos = 0;
  while pos < body.len() {
    let field = body[pos];
    pos += 1;
    if field == 0 {
      break;
    }
    let value = read_cstr(body, &mut pos);
    match field {
      b'C' => sqlstate = value,
      b'M' => message = value,
      _ => {}
    }
  }
  if message.is_empty() {
    message = String::from("server reported an error without a message");
  }
  (sqlstate, message)
}

/// Decodes a MySQL `ERR` packet into `(code, sqlstate, message)`.
#[must_use]
pub fn my_error(payload: &[u8]) -> (u16, String, String) {
  if payload.len() < 3 {
    return (
      0,
      String::from("HY000"),
      String::from("truncated ERR packet"),
    );
  }
  let code = u16::from_le_bytes([payload[1], payload[2]]);
  if payload.get(3) == Some(&b'#') && payload.len() >= 9 {
    let sqlstate = String::from_utf8_lossy(&payload[4..9]).into_owned();
    let message = String::from_utf8_lossy(&payload[9..]).into_owned();
    return (code, sqlstate, message);
  }
  let message = String::from_utf8_lossy(&payload[3..]).into_owned();
  (code, String::from("HY000"), message)
}

/// Parses the MySQL initial handshake packet.
///
/// # Errors
///
/// Returns a wire error when the packet is truncated or starts with an
/// unsupported protocol version.
pub fn my_handshake(payload: &[u8]) -> Result<MyHandshake> {
  if payload.first() != Some(&0x0a) {
    return Err(Error::Wire(String::from(
      "MySQL server sent no protocol 10 handshake",
    )));
  }
  let mut pos = 1;
  let server_version = read_cstr(payload, &mut pos);
  let connection_id = read_u32_le(payload, &mut pos)?;
  if payload.len() < pos + 9 {
    return Err(Error::Wire(String::from("truncated MySQL handshake")));
  }
  let mut salt = payload[pos..pos + 8].to_vec();
  pos += 9;
  let capability_lower = u16::from_le_bytes([payload[pos], payload[pos + 1]]) as u32;
  pos += 2;
  if pos >= payload.len() {
    return Ok(MyHandshake {
      server_version,
      connection_id,
      capability: capability_lower,
      charset: 0,
      plugin: String::new(),
      salt,
    });
  }
  let charset = payload[pos];
  pos += 1;
  if payload.len() < pos + 2 + 2 + 1 + 10 {
    return Err(Error::Wire(String::from("truncated MySQL handshake tail")));
  }
  pos += 2;
  let capability_upper = u16::from_le_bytes([payload[pos], payload[pos + 1]]) as u32;
  pos += 2;
  let capability = capability_lower | (capability_upper << 16);
  let auth_len = usize::from(payload[pos]);
  pos += 1;
  pos += 10;
  let tail_len = auth_len.saturating_sub(8).max(13);
  let tail_end = pos.saturating_add(tail_len).min(payload.len());
  salt.extend_from_slice(&payload[pos..tail_end]);
  while salt.last() == Some(&0) {
    salt.pop();
  }
  pos = tail_end;
  let plugin = if capability & MY_CLIENT_PLUGIN_AUTH != 0 && pos < payload.len() {
    read_cstr(payload, &mut pos)
  } else {
    String::new()
  };
  Ok(MyHandshake {
    server_version,
    connection_id,
    capability,
    charset,
    plugin,
    salt,
  })
}

/// Reads one length-encoded MySQL integer.
///
/// # Errors
///
/// Returns a wire error for an invalid prefix or a truncated payload.
pub fn my_lenenc_int(input: &[u8], pos: &mut usize) -> Result<Option<u64>> {
  let first = *input
    .get(*pos)
    .ok_or_else(|| Error::Wire(String::from("missing length-encoded integer")))?;
  *pos += 1;
  match first {
    0xfb => Ok(None),
    0xfc => {
      let raw = take(input, pos, 2)?;
      Ok(Some(u64::from(u16::from_le_bytes([raw[0], raw[1]]))))
    }
    0xfd => {
      let raw = take(input, pos, 3)?;
      Ok(Some(
        u64::from(raw[0]) | (u64::from(raw[1]) << 8) | (u64::from(raw[2]) << 16),
      ))
    }
    0xfe => {
      let raw = take(input, pos, 8)?;
      let [first, second, third, fourth, fifth, sixth, seventh, eighth] = raw else {
        return Err(Error::Wire(String::from(
          "truncated length-encoded integer",
        )));
      };
      Ok(Some(u64::from_le_bytes([
        *first, *second, *third, *fourth, *fifth, *sixth, *seventh, *eighth,
      ])))
    }
    0xff => Err(Error::Wire(String::from(
      "invalid length-encoded integer prefix",
    ))),
    value => Ok(Some(u64::from(value))),
  }
}

/// Reads one length-encoded MySQL string, or `None` for SQL NULL.
///
/// # Errors
///
/// Returns a wire error when the length prefix is truncated or exceeds the
/// remaining payload.
pub fn my_lenenc_bytes<'a>(input: &'a [u8], pos: &mut usize) -> Result<Option<&'a [u8]>> {
  let Some(len) = my_lenenc_int(input, pos)? else {
    return Ok(None);
  };
  let len =
    usize::try_from(len).map_err(|err| Error::Wire(format!("length-encoded string: {err}")))?;
  Ok(Some(take(input, pos, len)?))
}

/// Decodes one MySQL text-protocol row with `column_cnt` columns.
///
/// # Errors
///
/// Returns a wire error when a cell is truncated or the row holds more cells
/// than the result-set description announced.
pub fn my_row(payload: &[u8], column_cnt: usize) -> Result<Vec<Option<Vec<u8>>>> {
  let mut pos = 0;
  let mut row = Vec::with_capacity(column_cnt);
  for _ in 0..column_cnt {
    row.push(my_lenenc_bytes(payload, &mut pos)?.map(<[u8]>::to_vec));
  }
  if pos != payload.len() {
    return Err(Error::Wire(String::from("MySQL row has trailing bytes")));
  }
  Ok(row)
}

/// Whether `payload` is a legacy MySQL EOF packet.
#[inline]
#[must_use]
pub fn my_eof(payload: &[u8]) -> bool {
  payload.first() == Some(&0xfe) && payload.len() < 9
}

/// Reads one PostgreSQL `i16`.
fn read_i16(input: &[u8], pos: &mut usize) -> Result<i16> {
  let raw = take(input, pos, 2)?;
  Ok(i16::from_be_bytes([raw[0], raw[1]]))
}

/// Reads one PostgreSQL `i32`.
fn read_i32(input: &[u8], pos: &mut usize) -> Result<i32> {
  let raw = take(input, pos, 4)?;
  Ok(i32::from_be_bytes([raw[0], raw[1], raw[2], raw[3]]))
}

/// Reads one little-endian `u32`.
fn read_u32_le(input: &[u8], pos: &mut usize) -> Result<u32> {
  let raw = take(input, pos, 4)?;
  Ok(u32::from_le_bytes([raw[0], raw[1], raw[2], raw[3]]))
}

/// Reads a null-terminated UTF-8 string and advances `pos`.
fn read_cstr(input: &[u8], pos: &mut usize) -> String {
  let start = *pos;
  while *pos < input.len() && input[*pos] != 0 {
    *pos += 1;
  }
  let text = String::from_utf8_lossy(&input[start..*pos]).into_owned();
  if *pos < input.len() {
    *pos += 1;
  }
  text
}

/// Borrows `len` bytes and advances `pos`.
fn take<'a>(input: &'a [u8], pos: &mut usize, len: usize) -> Result<&'a [u8]> {
  let end = pos
    .checked_add(len)
    .ok_or_else(|| Error::Wire(String::from("length overflow")))?;
  if end > input.len() {
    return Err(Error::Wire(String::from("truncated wire payload")));
  }
  let out = &input[*pos..end];
  *pos = end;
  Ok(out)
}
