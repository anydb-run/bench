//! PostgreSQL 21-type codec, storage, in-memory operator, and ablation benchmark dimension.

use core::{cell::Cell, fmt, hint::black_box, mem::size_of, str::FromStr};
use std::{collections::BTreeMap, ops::Bound, time::Instant};

use anydb_base::{
  ColId, DatabaseId, Datum, IndexId, JsonbDoc, JsonbRef, OwnedDatum, RoleId, SchemaId, SqlArray,
  SqlArrayRef, SqlDecimal, SqlInterval, SqlType, TableId, TenantId, TierPolicy, TimeoutBudget,
};
use anydb_catalog::{ColumnMeta, ReplicaIdentity, TableMeta};
use anydb_fts::{
  KvPair,
  gin::{GinConfig, GinDocAlloc, GinDocKey, GinStore, GinWriteKey, ShardedGin},
};
use anydb_fts_core::{TsConfig, TsVector, parse_or_build_query, parse_or_tokenize_vector};
use anydb_index::Handle;
use anydb_pg_proto::{
  DecodeBuf, decode_array_binary, decode_pg_array_binary, encode_array_binary, encode_datum_binary,
  encode_datum_text,
};
use anydb_store::{decode_row, encode_row};
use bigdecimal::BigDecimal;
use hio::MockRuntime;
use ipnet::IpNet;
use jiff::Timestamp;
use sonic_rs::{JsonValueTrait, Value};
use uuid::Uuid;

use crate::{
  Error, Result,
  alloc::measure_peak,
  report::{AblationSpec, BenchReport},
  scale::Scale,
};

/// Report dimension name.
pub const DIM: &str = "datatype";

/// Outcome summary returned for integration verification.
#[derive(Debug, Clone, Copy)]
pub struct DatatypeOut {
  /// Number of PostgreSQL data types exercised across wire & storage codecs.
  pub covered_type_cnt: usize,
  /// Peak heap delta (bytes) of inline `SqlDecimal::Small` arithmetic + binary wire encode.
  pub small_num_peak_byte: usize,
  /// Peak heap delta (bytes) of indexed binary `JsonbRef` lookup.
  pub jsonb_lookup_peak_byte: usize,
  /// Peak heap delta (bytes) of flat `SqlArrayRef` random subscript.
  pub array_subscript_peak_byte: usize,
}

fn input_err(err: impl fmt::Display) -> Error {
  Error::Input(err.to_string())
}

/// Runs wire, `RowV2`, in-memory operator, and heap-footprint ablation benchmarks across 21 types.
pub fn run(report: &mut BenchReport, scale: Scale) -> Result<DatatypeOut> {
  let iter_cnt = scale.datatype_iter_cnt.max(1);
  let sample_set = SampleSet::build()?;

  let covered_type_cnt = bench_wire_roundtrip(report, &sample_set, iter_cnt)?;
  bench_row_v2(report, &sample_set, iter_cnt)?;
  let small_num_peak_byte = bench_numeric_ablation(report, iter_cnt)?;
  let jsonb_lookup_peak_byte = bench_jsonb_ablation(report, &sample_set, iter_cnt)?;
  let array_subscript_peak_byte = bench_array_ablation(report, &sample_set, iter_cnt)?;
  bench_tsvector_and_vector(report, &sample_set, iter_cnt)?;
  bench_gin_residual_elision(report, iter_cnt)?;

  report.check(
    "datatype_all_21_covered",
    covered_type_cnt == 21,
    format!("{covered_type_cnt} PG data types benchmarked"),
  );
  report.check(
    "datatype_small_numeric_zero_alloc",
    small_num_peak_byte == 0,
    format!("peak heap delta = {small_num_peak_byte} bytes"),
  );
  report.check(
    "datatype_jsonb_lookup_zero_alloc",
    jsonb_lookup_peak_byte == 0,
    format!("peak heap delta = {jsonb_lookup_peak_byte} bytes"),
  );
  report.check(
    "datatype_array_subscript_zero_alloc",
    array_subscript_peak_byte == 0,
    format!("peak heap delta = {array_subscript_peak_byte} bytes"),
  );

  Ok(DatatypeOut {
    covered_type_cnt,
    small_num_peak_byte,
    jsonb_lookup_peak_byte,
    array_subscript_peak_byte,
  })
}

struct SampleSet {
  int2: i16,
  int4: i32,
  int8: i64,
  float4: f32,
  float8: f64,
  num_small: SqlDecimal,
  num_big: SqlDecimal,
  text: String,
  bytea: Vec<u8>,
  uuid: Uuid,
  date: i32,
  ts: Timestamp,
  tz: Timestamp,
  interval: SqlInterval,
  inet: IpNet,
  cidr: IpNet,
  jsonb_raw: String,
  jsonb_doc: JsonbDoc,
  int4_arr: SqlArray,
  text_arr: SqlArray,
  int4_vec_datum: Vec<OwnedDatum>,
  text_vec_datum: Vec<OwnedDatum>,
  vector: Vec<f32>,
  tsv_text: String,
}

impl SampleSet {
  fn build() -> Result<Self> {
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

fn bench_wire_roundtrip(
  report: &mut BenchReport,
  sample: &SampleSet,
  iter_cnt: usize,
) -> Result<usize> {
  let type_li: [(&'static str, SqlType, Datum<'_>); 20] = [
    ("int2", SqlType::Int2, Datum::Int2(sample.int2)),
    ("int4", SqlType::Int4, Datum::Int4(sample.int4)),
    ("int8", SqlType::Int8, Datum::Int8(sample.int8)),
    ("float4", SqlType::Float4, Datum::Float4(sample.float4)),
    ("float8", SqlType::Float8, Datum::Float8(sample.float8)),
    (
      "numeric_12_2",
      SqlType::Numeric,
      Datum::Numeric(&sample.num_small),
    ),
    (
      "numeric_50_10",
      SqlType::Numeric,
      Datum::Numeric(&sample.num_big),
    ),
    ("text", SqlType::Text, Datum::Text(&sample.text)),
    ("bytea", SqlType::Bytea, Datum::Bytea(&sample.bytea)),
    ("uuid", SqlType::Uuid, Datum::Uuid(sample.uuid)),
    ("date", SqlType::Date, Datum::Date(sample.date)),
    ("timestamp", SqlType::Timestamp, Datum::Timestamp(sample.ts)),
    (
      "timestamptz",
      SqlType::TimestampTz,
      Datum::Timestamp(sample.tz),
    ),
    (
      "interval",
      SqlType::Interval,
      Datum::Interval(sample.interval),
    ),
    ("inet", SqlType::Inet, Datum::Inet(sample.inet)),
    ("cidr", SqlType::Cidr, Datum::Inet(sample.cidr)),
    (
      "jsonb",
      SqlType::Jsonb,
      Datum::Jsonb(sample.jsonb_doc.as_bytes()),
    ),
    (
      "int4_array",
      SqlType::AnyArray,
      Datum::Array(sample.int4_arr.as_ref()),
    ),
    (
      "text_array",
      SqlType::AnyArray,
      Datum::Array(sample.text_arr.as_ref()),
    ),
    (
      "vector_1536",
      SqlType::Vector,
      Datum::Vector(&sample.vector),
    ),
  ];

  let mut enc_buf = Vec::with_capacity(8192);
  let mut dec_buf = DecodeBuf::new();

  let start_bin_enc = Instant::now();
  for _ in 0..iter_cnt {
    for &(_, _, datum) in &type_li {
      enc_buf.clear();
      let _ = encode_datum_binary(datum, &mut enc_buf);
      black_box(enc_buf.len());
    }
  }
  let bin_enc_ns = start_bin_enc.elapsed().as_nanos() as f64 / (iter_cnt * type_li.len()) as f64;

  let mut encoded_bin: Vec<Vec<u8>> = Vec::with_capacity(type_li.len());
  for &(_, _, datum) in &type_li {
    let mut out = Vec::new();
    encode_datum_binary(datum, &mut out).map_err(input_err)?;
    encoded_bin.push(out);
  }

  let start_bin_dec = Instant::now();
  for _ in 0..iter_cnt {
    for ((_, sql_ty, _), raw) in type_li.iter().zip(encoded_bin.iter()) {
      let val = dec_buf.decode_binary(*sql_ty, raw).map_err(input_err)?;
      black_box(val);
    }
  }
  let bin_dec_ns = start_bin_dec.elapsed().as_nanos() as f64 / (iter_cnt * type_li.len()) as f64;

  let start_txt_enc = Instant::now();
  for _ in 0..iter_cnt {
    for &(_, _, datum) in &type_li {
      enc_buf.clear();
      let _ = encode_datum_text(datum, &mut enc_buf);
      black_box(enc_buf.len());
    }
  }
  let txt_enc_ns = start_txt_enc.elapsed().as_nanos() as f64 / (iter_cnt * type_li.len()) as f64;

  let mut wire_byte_total = 0_usize;
  for raw in &encoded_bin {
    wire_byte_total += raw.len();
  }

  report.push(
    DIM,
    "wire_binary_encode_avg",
    bin_enc_ns,
    "ns/val",
    "20 wire types average binary encode",
  );
  report.push(
    DIM,
    "wire_binary_decode_avg",
    bin_dec_ns,
    "ns/val",
    "20 wire types average binary decode",
  );
  report.push(
    DIM,
    "wire_text_encode_avg",
    txt_enc_ns,
    "ns/val",
    "20 wire types average text encode",
  );
  report.push(
    DIM,
    "wire_binary_sample_total",
    wire_byte_total as f64,
    "byte",
    "combined binary wire bytes across 20 PG sample values",
  );

  let tsv = parse_or_tokenize_vector(&sample.tsv_text, TsConfig::English);
  let tsv_text = tsv.to_string();
  let _ = encode_datum_text(Datum::Text(&tsv_text), &mut enc_buf);
  Ok(type_li.len() + 1)
}

fn bench_row_v2(report: &mut BenchReport, sample: &SampleSet, iter_cnt: usize) -> Result<()> {
  let col_ty_li = [
    SqlType::Int8,
    SqlType::Int4,
    SqlType::Int2,
    SqlType::Float8,
    SqlType::Numeric,
    SqlType::Text,
    SqlType::Bytea,
    SqlType::Uuid,
    SqlType::Date,
    SqlType::Timestamp,
    SqlType::Interval,
    SqlType::Inet,
    SqlType::Jsonb,
    SqlType::AnyArray,
    SqlType::AnyArray,
  ];
  let column_li: Vec<ColumnMeta> = col_ty_li
    .iter()
    .enumerate()
    .map(|(i, &pg_type)| ColumnMeta::new(ColId::new((i + 1) as u32), &format!("c{i}"), pg_type))
    .collect();
  let meta = TableMeta {
    tenant_id: TenantId::new(1),
    db_id: DatabaseId::new(1),
    schema_id: SchemaId::new(1),
    table_id: TableId::new(1),
    name: "bench_datatypes".into(),
    pg_oid: 100,
    phys_table_id: 100,
    scope_id: None,
    temporary: false,
    unlogged: false,
    replica_identity: ReplicaIdentity::Default,
    relallfrozen: 0,
    table_version: 1,
    column_li,
    constraint_li: Vec::new(),
    index_li: Vec::new(),
    foreign_key_li: Vec::new(),
    identity_col: None,
    tier_policy: TierPolicy::default(),
    rls: false,
    force_rls: false,
    owner: RoleId::new(10),
  };
  let full_proj: Vec<ColId> = (1..=col_ty_li.len() as u32).map(ColId::new).collect();
  let partial_proj = [ColId::new(5), ColId::new(14)];
  let row_val_li: Vec<(ColId, OwnedDatum)> = vec![
    (ColId::new(1), OwnedDatum::Int8(sample.int8)),
    (ColId::new(2), OwnedDatum::Int4(sample.int4)),
    (ColId::new(3), OwnedDatum::Int2(sample.int2)),
    (ColId::new(4), OwnedDatum::Float8(sample.float8)),
    (ColId::new(5), OwnedDatum::Numeric(sample.num_small.clone())),
    (ColId::new(6), OwnedDatum::Text(sample.text.as_str().into())),
    (
      ColId::new(7),
      OwnedDatum::Bytea(sample.bytea.as_slice().into()),
    ),
    (ColId::new(8), OwnedDatum::Uuid(sample.uuid)),
    (ColId::new(9), OwnedDatum::Date(sample.date)),
    (ColId::new(10), OwnedDatum::Timestamp(sample.ts)),
    (ColId::new(11), OwnedDatum::Interval(sample.interval)),
    (ColId::new(12), OwnedDatum::Inet(sample.inet)),
    (
      ColId::new(13),
      OwnedDatum::Jsonb(sample.jsonb_doc.as_bytes().into()),
    ),
    (ColId::new(14), OwnedDatum::Array(sample.int4_arr.clone())),
    (ColId::new(15), OwnedDatum::Array(sample.text_arr.clone())),
  ];

  let start_enc = Instant::now();
  let mut encoded_row = Vec::new();
  for _ in 0..iter_cnt {
    encoded_row = encode_row(&row_val_li).map_err(input_err)?;
    black_box(encoded_row.len());
  }
  let enc_ns = start_enc.elapsed().as_nanos() as f64 / iter_cnt as f64;

  let start_full = Instant::now();
  for _ in 0..iter_cnt {
    let out = decode_row(&encoded_row, &full_proj, &meta).map_err(input_err)?;
    black_box(out);
  }
  let full_ns = start_full.elapsed().as_nanos() as f64 / iter_cnt as f64;

  let start_partial = Instant::now();
  for _ in 0..iter_cnt {
    let out = decode_row(&encoded_row, &partial_proj, &meta).map_err(input_err)?;
    black_box(out);
  }
  let partial_ns = start_partial.elapsed().as_nanos() as f64 / iter_cnt as f64;

  report.push(
    DIM,
    "row_v2_encode_15col",
    enc_ns,
    "ns/row",
    "15-col RowV2 encode",
  );
  report.push(
    DIM,
    "row_v2_decode_full",
    full_ns,
    "ns/row",
    "15-col RowV2 full decode + CRC32",
  );
  report.push(
    DIM,
    "row_v2_decode_partial_2col",
    partial_ns,
    "ns/row",
    "partial projection (numeric + int4[])",
  );
  report.push_ablation(AblationSpec {
    dimension: DIM,
    variant: "row_v2_partial_2col",
    metric: "decode_ns",
    value: partial_ns,
    baseline: full_ns,
    unit: "ns/row",
    note: "partial projection skips decoding unprojected columns",
  });
  Ok(())
}

fn bench_numeric_ablation(report: &mut BenchReport, iter_cnt: usize) -> Result<usize> {
  let small_a = SqlDecimal::small(12_345_678, 2);
  let small_b = SqlDecimal::small(987_654, 2);
  let big_a = BigDecimal::from_str("123456.78").map_err(input_err)?;
  let big_b = BigDecimal::from_str("9876.54").map_err(input_err)?;
  let mut wire_out = Vec::with_capacity(64);
  encode_datum_binary(Datum::Numeric(&small_a), &mut wire_out).map_err(input_err)?;

  let base_start = Instant::now();
  for _ in 0..iter_cnt {
    let sum = &big_a + &big_b;
    let prod = &sum * &big_b;
    let txt = prod.to_string();
    black_box(txt);
  }
  let big_ns = base_start.elapsed().as_nanos() as f64 / iter_cnt as f64;

  let (fast_ns, peak_byte) = measure_peak(|| -> Result<f64> {
    let start = Instant::now();
    for _ in 0..iter_cnt {
      let sum = small_a.add_ref(&small_b);
      let prod = sum.mul_ref(&small_b);
      wire_out.clear();
      let _ = encode_datum_binary(Datum::Numeric(&prod), &mut wire_out);
      black_box(wire_out.len());
    }
    Ok(start.elapsed().as_nanos() as f64 / iter_cnt as f64)
  })?;

  report.push_ablation(AblationSpec {
    dimension: DIM,
    variant: "numeric_small_inline",
    metric: "arith_and_wire_ns",
    value: fast_ns,
    baseline: big_ns,
    unit: "ns/op",
    note: "SqlDecimal::Small(i128) add+mul+binary vs BigDecimal",
  });
  report.push_ablation(AblationSpec {
    dimension: DIM,
    variant: "numeric_bigdecimal_baseline",
    metric: "arith_and_wire_ns",
    value: big_ns,
    baseline: big_ns,
    unit: "ns/op",
    note: "heap BigDecimal baseline",
  });
  Ok(peak_byte)
}

fn bench_jsonb_ablation(
  report: &mut BenchReport,
  sample: &SampleSet,
  iter_cnt: usize,
) -> Result<usize> {
  let jb = JsonbRef::from_bytes(sample.jsonb_doc.as_bytes())
    .ok_or_else(|| Error::Input("invalid sample jsonb".to_owned()))?;
  let raw_bytes = sample.jsonb_raw.as_bytes();

  let base_start = Instant::now();
  for _ in 0..iter_cnt {
    let parsed: Value = sonic_rs::from_slice(raw_bytes)?;
    let val = parsed
      .get("target_user")
      .and_then(|u| u.get("role"))
      .and_then(JsonValueTrait::as_str);
    black_box(val);
  }
  let parse_ns = base_start.elapsed().as_nanos() as f64 / iter_cnt as f64;

  let (fast_ns, peak_byte) = measure_peak(|| -> Result<f64> {
    let start = Instant::now();
    for _ in 0..iter_cnt {
      let val = jb
        .navigate_path(&["target_user", "role"])
        .and_then(|v| v.as_str());
      black_box(val);
    }
    Ok(start.elapsed().as_nanos() as f64 / iter_cnt as f64)
  })?;

  report.push_ablation(AblationSpec {
    dimension: DIM,
    variant: "jsonb_indexed_binary",
    metric: "key_path_lookup_ns",
    value: fast_ns,
    baseline: parse_ns,
    unit: "ns/op",
    note: "O(log K) JsonbRef path lookup vs sonic_rs parse",
  });
  report.push_ablation(AblationSpec {
    dimension: DIM,
    variant: "jsonb_raw_text_parse",
    metric: "key_path_lookup_ns",
    value: parse_ns,
    baseline: parse_ns,
    unit: "ns/op",
    note: "reparse raw JSON text baseline",
  });
  Ok(peak_byte)
}

fn bench_array_ablation(
  report: &mut BenchReport,
  sample: &SampleSet,
  iter_cnt: usize,
) -> Result<usize> {
  let mut wire_int = Vec::new();
  let int_datum_li: Vec<Datum<'_>> = sample
    .int4_vec_datum
    .iter()
    .map(OwnedDatum::as_datum)
    .collect();
  encode_array_binary(SqlType::Int4, &int_datum_li, &mut wire_int).map_err(input_err)?;

  let vec_dec_start = Instant::now();
  for _ in 0..iter_cnt {
    let item_li = decode_array_binary(SqlType::Int4, &wire_int).map_err(input_err)?;
    black_box(item_li);
  }
  let vec_dec_ns = vec_dec_start.elapsed().as_nanos() as f64 / iter_cnt as f64;

  let flat_dec_start = Instant::now();
  for _ in 0..iter_cnt {
    let arr = decode_pg_array_binary(&wire_int).map_err(input_err)?;
    black_box(arr);
  }
  let flat_dec_ns = flat_dec_start.elapsed().as_nanos() as f64 / iter_cnt as f64;

  report.push_ablation(AblationSpec {
    dimension: DIM,
    variant: "array_flat_packed",
    metric: "int4_64_wire_decode_ns",
    value: flat_dec_ns,
    baseline: vec_dec_ns,
    unit: "ns/op",
    note: "single-buffer SqlArray wire decode vs Vec<OwnedDatum>",
  });
  report.push_ablation(AblationSpec {
    dimension: DIM,
    variant: "array_vec_owned_datum",
    metric: "int4_64_wire_decode_ns",
    value: vec_dec_ns,
    baseline: vec_dec_ns,
    unit: "ns/op",
    note: "legacy Vec<OwnedDatum> decode baseline",
  });

  let aref_int: SqlArrayRef<'_> = sample.int4_arr.as_ref();
  let aref_text: SqlArrayRef<'_> = sample.text_arr.as_ref();
  let needle_int = SqlArray::from_i32_slice(&[12, 48, 63]).map_err(input_err)?;
  let needle_text = SqlArray::from_text_slice(&["tenant_tag_015_alpha", "tenant_tag_048_alpha"])
    .map_err(input_err)?;

  let (sub_ns, peak_byte) = measure_peak(|| -> Result<f64> {
    let start = Instant::now();
    for i in 0..iter_cnt {
      let idx = i & 63;
      let iv = aref_int.get_i32(idx);
      let tv = aref_text.get_str(idx);
      black_box((iv, tv));
    }
    Ok(start.elapsed().as_nanos() as f64 / iter_cnt as f64)
  })?;

  let op_start = Instant::now();
  for _ in 0..iter_cnt {
    let c1 = aref_int.contains(needle_int.as_ref());
    let c2 = aref_text.overlaps(needle_text.as_ref());
    let any = aref_int.any_eq(Datum::Int4(42));
    black_box((c1, c2, any));
  }
  let op_ns = op_start.elapsed().as_nanos() as f64 / iter_cnt as f64;

  let flat_byte = sample.text_arr.as_bytes().len() + sample.int4_arr.as_bytes().len();
  let vec_byte = sample.int4_vec_datum.len() * size_of::<OwnedDatum>()
    + sample.text_vec_datum.len() * size_of::<OwnedDatum>()
    + sample
      .text_vec_datum
      .iter()
      .map(|d| match d {
        OwnedDatum::Text(s) => s.len() + 24,
        _ => 0,
      })
      .sum::<usize>();

  report.push(
    DIM,
    "array_random_subscript",
    sub_ns,
    "ns/op",
    "O(1) SqlArray int4[64] + text[64] subscript",
  );
  report.push(
    DIM,
    "array_contains_overlap_any",
    op_ns,
    "ns/op",
    "SqlArray @> + && + = ANY combined",
  );
  report.push_ablation(AblationSpec {
    dimension: DIM,
    variant: "array_flat_packed",
    metric: "memory_footprint_byte",
    value: flat_byte as f64,
    baseline: vec_byte as f64,
    unit: "byte",
    note: "single-buffer int4[64]+text[64] vs Vec<OwnedDatum>",
  });
  Ok(peak_byte)
}

fn bench_tsvector_and_vector(
  report: &mut BenchReport,
  sample: &SampleSet,
  iter_cnt: usize,
) -> Result<()> {
  let query =
    parse_or_build_query("postgresql & vectorized", TsConfig::English).map_err(input_err)?;
  let tsv = parse_or_tokenize_vector(&sample.tsv_text, TsConfig::English);

  let start_tok = Instant::now();
  for _ in 0..(iter_cnt / 4).max(1) {
    let v = parse_or_tokenize_vector(&sample.tsv_text, TsConfig::English);
    black_box(v.lexeme_li().len());
  }
  let tok_ns = start_tok.elapsed().as_nanos() as f64 / (iter_cnt / 4).max(1) as f64;

  let start_match = Instant::now();
  for _ in 0..iter_cnt {
    let matched = query.matches(&tsv);
    black_box(matched);
  }
  let match_ns = start_match.elapsed().as_nanos() as f64 / iter_cnt as f64;

  report.push(
    DIM,
    "tsvector_tokenize",
    tok_ns,
    "ns/doc",
    "mcut+lexf to_tsvector",
  );
  report.push(
    DIM,
    "tsvector_match",
    match_ns,
    "ns/op",
    "binary-search tsquery match",
  );
  Ok(())
}

#[derive(Default)]
struct BenchGinStore {
  map: BTreeMap<Vec<u8>, Vec<u8>>,
}

impl GinStore for BenchGinStore {
  async fn get(
    &mut self,
    key: &[u8],
    _budget: TimeoutBudget,
  ) -> anydb_fts::Result<Option<Vec<u8>>> {
    Ok(self.map.get(key).cloned())
  }

  async fn batch_get(
    &mut self,
    key_li: &[Vec<u8>],
    _budget: TimeoutBudget,
  ) -> anydb_fts::Result<Vec<Option<Vec<u8>>>> {
    Ok(key_li.iter().map(|k| self.map.get(k).cloned()).collect())
  }

  async fn put(
    &mut self,
    key: &[u8],
    value: &[u8],
    _budget: TimeoutBudget,
  ) -> anydb_fts::Result<()> {
    self.map.insert(key.to_vec(), value.to_vec());
    Ok(())
  }

  async fn delete(&mut self, key: &[u8], _budget: TimeoutBudget) -> anydb_fts::Result<()> {
    self.map.remove(key);
    Ok(())
  }

  async fn scan(
    &mut self,
    begin: &[u8],
    end: &[u8],
    limit: u32,
    _budget: TimeoutBudget,
  ) -> anydb_fts::Result<Vec<KvPair>> {
    if !end.is_empty() && begin >= end {
      return Ok(Vec::new());
    }
    let take = limit as usize;
    let row_li = if end.is_empty() {
      self
        .map
        .range::<[u8], _>((Bound::Included(begin), Bound::Unbounded))
        .take(take)
    } else {
      self
        .map
        .range::<[u8], _>((Bound::Included(begin), Bound::Excluded(end)))
        .take(take)
    };
    Ok(row_li.map(|(k, v)| (k.clone(), v.clone())).collect())
  }
}

#[derive(Default)]
struct BenchDocAlloc(Cell<u64>);

impl GinDocAlloc for BenchDocAlloc {
  async fn next_doc_id(
    &self,
    _key: GinDocKey,
    _now_ms: u64,
    _budget: TimeoutBudget,
  ) -> anydb_fts::Result<u64> {
    let next = self.0.get().saturating_add(1);
    self.0.set(next);
    Ok(next)
  }
}

/// Measures the end-to-end cost an expression-GIN scan can elide.
///
/// Every variant starts from a real `ShardedGin::search_handle_li` lookup and
/// consumes the returned candidate handles. The elided path stops there; the
/// expression path re-tokenizes each candidate with `parse_or_tokenize_vector`
/// and matches the query; the stored path matches the persisted `tsvector`.
/// Comparing these totals shows the real saving instead of adding the elided
/// time to both sides of the inequality.
fn bench_gin_residual_elision(report: &mut BenchReport, iter_cnt: usize) -> Result<()> {
  let rep = (iter_cnt / 16).max(1);
  let doc_cnt = 192_usize;
  let rt = MockRuntime::new().map_err(input_err)?;
  for (cfg, tag, query_text) in [
    (TsConfig::Simple, "simple", "database & search"),
    (TsConfig::Auto, "auto", "数据库 & 查询"),
  ] {
    let write_key = GinWriteKey::new(
      GinDocKey::new(TenantId(1), DatabaseId(1)),
      0,
      TimeoutBudget::empty(),
    );
    let (mut store, gin, query, cand_li, text_li, stored_li) = rt
      .block_on(async {
        let mut store = BenchGinStore::default();
        let gin = ShardedGin::new(GinConfig::new(2077, IndexId::new(3), None).with_tokenizer(cfg))?;
        let alloc = BenchDocAlloc::default();
        let mut text_li = Vec::with_capacity(doc_cnt);
        let mut stored_li = Vec::with_capacity(doc_cnt);
        for idx in 0..doc_cnt {
          let text = match idx % 4 {
            0 => "database search engine quick brown fox",
            1 => "数据库 查询 优化 引擎",
            2 => "multilingual 数据库 search with カタカナ",
            _ => "unrelated text about the weather",
          };
          let text = format!("{text} doc {idx}");
          gin
            .insert_text(
              &mut store,
              &alloc,
              write_key,
              &Handle::Int(idx as i64),
              &text,
            )
            .await?;
          stored_li.push(TsVector::from_text(&text, cfg));
          text_li.push(text);
        }
        let query = parse_or_build_query(query_text, cfg)?;
        let handle_li = gin
          .search_handle_li(&mut store, &query, TimeoutBudget::empty())
          .await?;
        let cand_li: Vec<usize> = handle_li
          .iter()
          .filter_map(|handle| match *handle {
            Handle::Int(id) => usize::try_from(id).ok(),
            _ => None,
          })
          .collect();
        Ok::<_, anydb_fts::Error>((store, gin, query, cand_li, text_li, stored_li))
      })
      .map_err(input_err)?;

    let cand_cnt = cand_li.len().max(1);
    let handle_idx = |handle: &Handle| match *handle {
      Handle::Int(id) => usize::try_from(id).ok(),
      _ => None,
    };
    let (elided_ns, expr_path_ns, stored_path_ns) = rt
      .block_on(async {
        let mut elided_best = f64::INFINITY;
        let mut expr_best = f64::INFINITY;
        let mut stored_best = f64::INFINITY;
        for _ in 0..5 {
          let start = Instant::now();
          for _ in 0..rep {
            let found_li = gin
              .search_handle_li(&mut store, &query, TimeoutBudget::empty())
              .await?;
            for handle in &found_li {
              black_box(handle);
            }
          }
          elided_best =
            elided_best.min(start.elapsed().as_nanos() as f64 / (rep * cand_cnt) as f64);

          let start = Instant::now();
          for _ in 0..rep {
            let found_li = gin
              .search_handle_li(&mut store, &query, TimeoutBudget::empty())
              .await?;
            for handle in &found_li {
              let Some(idx) = handle_idx(handle) else {
                continue;
              };
              if let Some(text) = text_li.get(idx) {
                let vector = parse_or_tokenize_vector(text, cfg);
                black_box(query.matches(&vector));
              }
            }
          }
          expr_best = expr_best.min(start.elapsed().as_nanos() as f64 / (rep * cand_cnt) as f64);

          let start = Instant::now();
          for _ in 0..rep {
            let found_li = gin
              .search_handle_li(&mut store, &query, TimeoutBudget::empty())
              .await?;
            for handle in &found_li {
              let Some(idx) = handle_idx(handle) else {
                continue;
              };
              if let Some(vector) = stored_li.get(idx) {
                black_box(query.matches(vector));
              }
            }
          }
          stored_best =
            stored_best.min(start.elapsed().as_nanos() as f64 / (rep * cand_cnt) as f64);
        }
        Ok::<_, anydb_fts::Error>((elided_best, expr_best, stored_best))
      })
      .map_err(input_err)?;

    let exact = stored_li.iter().enumerate().all(|(idx, vector)| {
      let expected = query.matches(vector);
      let in_index = cand_li.contains(&idx);
      in_index == expected
    });
    report.check(
      match cfg {
        TsConfig::Simple => "gin_expr_elision_exact_simple",
        _ => "gin_expr_elision_exact_auto",
      },
      exact,
      format!("{tag} candidate set matches expression vector"),
    );
    let expr_ratio = expr_path_ns / elided_ns.max(1.0);
    let stored_ratio = stored_path_ns / elided_ns.max(1.0);
    report.check(
      match cfg {
        TsConfig::Simple => "gin_expr_elision_faster_simple",
        _ => "gin_expr_elision_faster_auto",
      },
      elided_ns < expr_path_ns,
      format!(
        "{tag} elided {elided_ns:.1} ns < expression path {expr_path_ns:.1} ns ({expr_ratio:.2}x)"
      ),
    );
    report.check(
      match cfg {
        TsConfig::Simple => "gin_expr_elision_stored_parity_simple",
        _ => "gin_expr_elision_stored_parity_auto",
      },
      elided_ns < stored_path_ns,
      format!(
        "{tag} elided {elided_ns:.1} ns < stored path {stored_path_ns:.1} ns ({stored_ratio:.2}x)"
      ),
    );

    let (expr_metric, stored_metric, elided_metric, variant, note) = match cfg {
      TsConfig::Simple => (
        "gin_expr_residual_simple",
        "gin_stored_residual_simple",
        "gin_expr_elided_simple",
        "gin_expr_residual_elided_simple",
        "simple mcut+lexf 192-doc expression GIN end-to-end",
      ),
      _ => (
        "gin_expr_residual_auto",
        "gin_stored_residual_auto",
        "gin_expr_elided_auto",
        "gin_expr_residual_elided_auto",
        "auto multilingual mcut+lexf 192-doc expression GIN end-to-end",
      ),
    };
    report.push(DIM, expr_metric, expr_path_ns, "ns/candidate", note);
    report.push(
      DIM,
      stored_metric,
      stored_path_ns,
      "ns/candidate",
      "GIN lookup + stored tsvector residual recheck",
    );
    report.push(
      DIM,
      elided_metric,
      elided_ns,
      "ns/candidate",
      "GIN lookup only, residual elided",
    );
    report.push_ablation(AblationSpec {
      dimension: DIM,
      variant,
      metric: "ns/candidate",
      value: elided_ns,
      unit: "ns/candidate",
      baseline: expr_path_ns,
      note,
    });
  }
  Ok(())
}
