//! PostgreSQL v3 extended-protocol frame builders and response draining.

use anydb_bench::clickbench::client::{PgClient, proto};
use itoa::Buffer;

/// PostgreSQL type OID for `int8` (`bigint`).
const INT8_OID: u32 = 20;
/// PostgreSQL binary format code.
const FORMAT_BINARY: i16 = 1;
/// PostgreSQL `Bind` length of one `int8` parameter in binary format.
const INT8_WIRE_LEN: i32 = 8;

/// Appends one length-prefixed PostgreSQL frontend frame into `out`.
fn append_frame(
  out: &mut Vec<u8>,
  tag: u8,
  write_body: impl FnOnce(&mut Vec<u8>),
) -> Result<(), String> {
  out.push(tag);
  let len_pos = out.len();
  out.extend_from_slice(&0_i32.to_be_bytes());
  write_body(out);
  let total = i32::try_from(out.len() - len_pos)
    .map_err(|err| format!("frontend frame length overflow: {err}"))?;
  out[len_pos..len_pos + 4].copy_from_slice(&total.to_be_bytes());
  Ok(())
}

/// Appends a NUL-terminated UTF-8 string.
fn push_cstr(out: &mut Vec<u8>, text: &str) {
  out.extend_from_slice(text.as_bytes());
  out.push(0);
}

/// Builds the parameterized lookup SQL for `col` and `in_size`.
pub(super) fn build_lookup_sql(table: &str, col: &str, in_size: usize) -> String {
  if in_size == 1 {
    return format!("SELECT v FROM {table} WHERE {col} = $1");
  }
  let mut sql = String::with_capacity(64 + in_size * 7);
  sql.push_str("SELECT v FROM ");
  sql.push_str(table);
  sql.push_str(" WHERE ");
  sql.push_str(col);
  sql.push_str(" IN (");
  let mut itoa_buf = Buffer::new();
  for idx in 1..=in_size {
    if idx > 1 {
      sql.push_str(", ");
    }
    sql.push('$');
    sql.push_str(itoa_buf.format(idx));
  }
  sql.push(')');
  sql
}

/// Reusable frame and key buffers shared across one `IN`-size measurement loop.
pub(super) struct WireBuf {
  pub(super) tx: Vec<u8>,
  pub(super) rx: Vec<u8>,
  pub(super) key_li: Vec<i64>,
}

impl WireBuf {
  /// Preallocates buffers for `in_size` parameters and `expected_rows` result rows.
  pub(super) fn new(in_size: usize, expected_rows: usize) -> Self {
    Self {
      tx: Vec::with_capacity(64 + in_size * 12),
      rx: Vec::with_capacity(1_024 + expected_rows * 32),
      key_li: vec![0_i64; in_size],
    }
  }
}

/// Sends `Parse` + `Sync` for a prepared statement taking `param_cnt` `int8` parameters.
pub(super) fn parse_stmt(
  client: &mut PgClient,
  stmt_name: &str,
  sql: &str,
  param_cnt: usize,
  buf: &mut WireBuf,
) -> Result<(), String> {
  let count_i16 = i16::try_from(param_cnt)
    .map_err(|_| format!("parameter count {param_cnt} exceeds i16::MAX"))?;
  buf.tx.clear();
  append_frame(&mut buf.tx, b'P', |body| {
    push_cstr(body, stmt_name);
    push_cstr(body, sql);
    body.extend_from_slice(&count_i16.to_be_bytes());
    for _ in 0..param_cnt {
      body.extend_from_slice(&INT8_OID.to_be_bytes());
    }
  })?;
  append_frame(&mut buf.tx, b'S', |_| {})?;
  client.write_raw(&buf.tx).map_err(|err| err.to_string())?;
  client.flush().map_err(|err| err.to_string())?;
  let outcome = drain_until_ready(client, &mut buf.rx)?;
  if !outcome.parse_complete {
    return Err(format!("missing ParseComplete for statement {stmt_name}"));
  }
  Ok(())
}

/// Executes one `Bind` + `Execute` + `Sync` round trip using binary `int8` parameters.
///
/// Uses the unnamed portal and `max_row = 0` so autocommit point lookups stay
/// eligible for the server's `ro_point` fast path.
pub(super) fn bind_exec_sync(
  client: &mut PgClient,
  stmt_name: &str,
  buf: &mut WireBuf,
) -> Result<usize, String> {
  let param_cnt = i16::try_from(buf.key_li.len())
    .map_err(|_| format!("parameter count {} exceeds i16::MAX", buf.key_li.len()))?;
  let key_li = &buf.key_li;
  buf.tx.clear();
  append_frame(&mut buf.tx, b'B', |body| {
    // Unnamed portal.
    body.push(0);
    push_cstr(body, stmt_name);
    // Single format code applies binary encoding to every parameter.
    body.extend_from_slice(&1_i16.to_be_bytes());
    body.extend_from_slice(&FORMAT_BINARY.to_be_bytes());
    body.extend_from_slice(&param_cnt.to_be_bytes());
    for &key in key_li {
      body.extend_from_slice(&INT8_WIRE_LEN.to_be_bytes());
      body.extend_from_slice(&key.to_be_bytes());
    }
    // Keep text result format so existing protocol expectations match.
    body.extend_from_slice(&0_i16.to_be_bytes());
  })?;
  append_frame(&mut buf.tx, b'E', |body| {
    // Unnamed portal, unlimited rows (0).
    body.push(0);
    body.extend_from_slice(&0_i32.to_be_bytes());
  })?;
  append_frame(&mut buf.tx, b'S', |_| {})?;
  client.write_raw(&buf.tx).map_err(|err| err.to_string())?;
  client.flush().map_err(|err| err.to_string())?;
  let outcome = drain_until_ready(client, &mut buf.rx)?;
  if !outcome.bind_complete {
    return Err(format!("missing BindComplete for statement {stmt_name}"));
  }
  Ok(outcome.row_cnt)
}

/// Closes a named prepared statement and synchronizes the connection.
pub(super) fn close_stmt(
  client: &mut PgClient,
  stmt_name: &str,
  buf: &mut WireBuf,
) -> Result<(), String> {
  buf.tx.clear();
  append_frame(&mut buf.tx, b'C', |body| {
    body.push(b'S');
    push_cstr(body, stmt_name);
  })?;
  append_frame(&mut buf.tx, b'S', |_| {})?;
  client.write_raw(&buf.tx).map_err(|err| err.to_string())?;
  client.flush().map_err(|err| err.to_string())?;
  let _ = drain_until_ready(client, &mut buf.rx)?;
  Ok(())
}

/// Summary of backend frames drained up to `ReadyForQuery`.
struct SyncOutcome {
  row_cnt: usize,
  parse_complete: bool,
  bind_complete: bool,
}

/// Reads backend frames until `ReadyForQuery` (`'Z'`), surfacing the first server error.
fn drain_until_ready(client: &mut PgClient, rx_buf: &mut Vec<u8>) -> Result<SyncOutcome, String> {
  let mut outcome = SyncOutcome {
    row_cnt: 0,
    parse_complete: false,
    bind_complete: false,
  };
  let mut server_err = None;
  loop {
    let tag = client
      .read_frame_into(rx_buf)
      .map_err(|err| err.to_string())?;
    match tag {
      b'1' => outcome.parse_complete = true,
      b'2' => outcome.bind_complete = true,
      b'D' => outcome.row_cnt += 1,
      b'E' => {
        if server_err.is_none() {
          server_err = Some(proto::pg_error(rx_buf));
        }
      }
      b'Z' => break,
      _ => {}
    }
  }
  if let Some((sqlstate, message)) = server_err {
    return Err(format!("{sqlstate}: {message}"));
  }
  Ok(outcome)
}
