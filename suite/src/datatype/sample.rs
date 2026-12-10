//! Realistic PostgreSQL sample values shared by the codec and ablation benchmarks.

use core::str::FromStr;

use anydb_base::{JsonbDoc, OwnedDatum, SqlArray, SqlDecimal, SqlInterval};
use ipnet::IpNet;
use jiff::Timestamp;
use uuid::Uuid;

use super::input_err;
use crate::Result;

/// Sample value per PostgreSQL type exercised by the dimension.
pub(super) struct SampleSet {
  pub(super) int2: i16,
  pub(super) int4: i32,
  pub(super) int8: i64,
  pub(super) float4: f32,
  pub(super) float8: f64,
  pub(super) num_small: SqlDecimal,
  pub(super) num_big: SqlDecimal,
  pub(super) text: String,
  pub(super) bytea: Vec<u8>,
  pub(super) uuid: Uuid,
  pub(super) date: i32,
  pub(super) ts: Timestamp,
  pub(super) tz: Timestamp,
  pub(super) interval: SqlInterval,
  pub(super) inet: IpNet,
  pub(super) cidr: IpNet,
  pub(super) jsonb_raw: String,
  pub(super) jsonb_doc: JsonbDoc,
  pub(super) int4_arr: SqlArray,
  pub(super) text_arr: SqlArray,
  pub(super) int4_vec_datum: Vec<OwnedDatum>,
  pub(super) text_vec_datum: Vec<OwnedDatum>,
  pub(super) vector: Vec<f32>,
  pub(super) tsv_text: String,
}

impl SampleSet {
  pub(super) fn build() -> Result<Self> {
    let num_small = SqlDecimal::small(12_345_678_901_234, 4);
    let num_big = SqlDecimal::from_str("9876543210987654321098765432109876543210.0123456789")
      .map_err(input_err)?;
    let mut json_raw = String::from("{");
    for idx in 0..32 {
      if idx != 0 {
        json_raw.push(',');
      }
      json_raw.push_str(&format!("\"field_{idx:02}\":{idx}"));
    }
    json_raw.push_str(",\"target_user\":{\"id\":42,\"role\":\"admin\",\"tier\":\"pro\"}}");
    let jsonb_doc = JsonbDoc::from_json_str(&json_raw).map_err(input_err)?;

    let int_val_li: Vec<i32> = (1..=64).collect();
    let int4_arr = SqlArray::from_i32_slice(&int_val_li).map_err(input_err)?;
    let int4_vec_datum = int_val_li.iter().map(|&v| OwnedDatum::Int4(v)).collect();

    let text_item_li: Vec<String> = (0..64)
      .map(|i| format!("tenant_tag_{i:03}_alpha"))
      .collect();
    let text_slice_li: Vec<&str> = text_item_li.iter().map(String::as_str).collect();
    let text_arr = SqlArray::from_text_slice(&text_slice_li).map_err(input_err)?;
    let text_vec_datum = text_slice_li
      .iter()
      .map(|&s| OwnedDatum::Text(s.into()))
      .collect();

    let vector: Vec<f32> = (0..1536).map(|i| ((i % 97) as f32) * 0.01).collect();
    let ts = Timestamp::from_microsecond(1_735_689_600_123_456).unwrap_or(Timestamp::UNIX_EPOCH);
    let inet = IpNet::from_str("10.42.19.7/24").unwrap_or_default();
    let cidr = IpNet::from_str("192.168.0.0/16").unwrap_or_default();
    let uuid = Uuid::from_bytes([
      0x12, 0x34, 0x56, 0x78, 0x9a, 0xbc, 0x4d, 0xef, 0x80, 0x11, 0x22, 0x33, 0x44, 0x55, 0x66,
      0x77,
    ]);

    Ok(Self {
      int2: 42_i16,
      int4: 1_234_567_i32,
      int8: 9_876_543_210_987_i64,
      float4: 3.25_f32,
      float8: 2.75_f64,
      num_small,
      num_big,
      text: String::from("postgresql_tikv_oltp_payload_sample_0001"),
      bytea: vec![0xDE, 0xAD, 0xBE, 0xEF, 0x01, 0x02, 0x03, 0x04, 0x55, 0xAA],
      uuid,
      date: 20_000_i32,
      ts,
      tz: ts,
      interval: SqlInterval {
        month: 3,
        day: 14,
        micro: 3_600_000_000,
      },
      inet,
      cidr,
      jsonb_raw: json_raw,
      jsonb_doc,
      int4_arr,
      text_arr,
      int4_vec_datum,
      text_vec_datum,
      vector,
      tsv_text: String::from(
        "Distributed PostgreSQL transactional SQL engine with TiKV storage and vectorized execution",
      ),
    })
  }
}
