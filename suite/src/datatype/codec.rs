//! Wire codec and `RowV2` storage codec benchmarks.

use core::hint::black_box;
use std::time::Instant;

use anydb_base::{
  ColId, DatabaseId, Datum, OrgId, OwnedDatum, RoleId, SchemaId, TableId, TierPolicy,
};
use anydb_catalog::{ColumnMeta, ReplicaIdentity, TableMeta};
use anydb_fts_core::{TsConfig, parse_or_tokenize_vector};
use anydb_pg_proto::{DecodeBuf, encode_datum_binary, encode_datum_text};
use anydb_spi_type::{KeyspaceId, SqlType};
use anydb_store::{decode_row, encode_row};
use anydb_tuple::RowKeyAad;

use super::{DIM, input_err, sample::SampleSet};
use crate::{
  Result,
  report::{AblationSpec, BenchReport},
};

pub(super) fn bench_wire_roundtrip(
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
      Datum::Jsonb(sample.jsonb_doc.as_ref()),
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
      encode_datum_binary(datum, &mut enc_buf).map_err(input_err)?;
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
      encode_datum_text(datum, &mut enc_buf).map_err(input_err)?;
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
  encode_datum_text(Datum::Text(&tsv_text), &mut enc_buf).map_err(input_err)?;
  Ok(type_li.len() + 1)
}

pub(super) fn bench_row_v2(
  report: &mut BenchReport,
  sample: &SampleSet,
  iter_cnt: usize,
) -> Result<()> {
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
    org_id: OrgId::new(1),
    db_id: DatabaseId::new(1),
    schema_id: SchemaId::new(1),
    table_id: TableId::new(1),
    name: "bench_datatypes".into(),
    pg_oid: 100,
    phys_table_id: anydb_catalog::FIRST_USER_PHYS_TABLE_ID,
    temporary: false,
    unlogged: false,
    replica_identity: ReplicaIdentity::Default,
    replica_identity_index_id: None,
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
    (ColId::new(13), OwnedDatum::Jsonb(sample.jsonb_doc.clone())),
    (ColId::new(14), OwnedDatum::Array(sample.int4_arr.clone())),
    (ColId::new(15), OwnedDatum::Array(sample.text_arr.clone())),
  ];

  let aad = RowKeyAad::new(KeyspaceId::default(), b"bench_datatypes");
  let start_enc = Instant::now();
  let mut encoded_row = Vec::new();
  for _ in 0..iter_cnt {
    encoded_row = encode_row(&row_val_li, aad).map_err(input_err)?;
    black_box(encoded_row.len());
  }
  let enc_ns = start_enc.elapsed().as_nanos() as f64 / iter_cnt as f64;

  let start_full = Instant::now();
  for _ in 0..iter_cnt {
    let out = decode_row(&encoded_row, &full_proj, &meta, aad).map_err(input_err)?;
    black_box(out);
  }
  let full_ns = start_full.elapsed().as_nanos() as f64 / iter_cnt as f64;

  let start_partial = Instant::now();
  for _ in 0..iter_cnt {
    let out = decode_row(&encoded_row, &partial_proj, &meta, aad).map_err(input_err)?;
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
  report.push_ablation_variant(AblationSpec {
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
