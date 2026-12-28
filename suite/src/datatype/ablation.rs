//! In-memory operator and heap-footprint ablation benchmarks.

use core::{hint::black_box, mem::size_of, str::FromStr};
use std::time::Instant;

use anydb_base::{Datum, OwnedDatum, SqlArray, SqlArrayRef, SqlDecimal};
use anydb_fts_core::{TsConfig, parse_or_build_query, parse_or_tokenize_vector};
use anydb_pg_proto::{
  decode_array_binary, decode_pg_array_binary, encode_array_binary, encode_datum_binary,
};
use anydb_spi_type::SqlType;
use bigdecimal::BigDecimal;
use sonic_rs::{JsonValueTrait, Value};

use super::{DIM, input_err, sample::SampleSet};
use crate::{
  Result,
  alloc::measure_peak,
  report::{AblationSpec, BenchReport},
};

pub(super) fn bench_numeric_ablation(report: &mut BenchReport, iter_cnt: usize) -> Result<usize> {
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
      encode_datum_binary(Datum::Numeric(&prod), &mut wire_out).map_err(input_err)?;
      black_box(wire_out.len());
    }
    Ok(start.elapsed().as_nanos() as f64 / iter_cnt as f64)
  })?;

  report.push_ablation_variant(AblationSpec {
    dimension: DIM,
    variant: "numeric_small_inline",
    metric: "arith_and_wire_ns",
    value: fast_ns,
    baseline: big_ns,
    unit: "ns/op",
    note: "SqlDecimal::Small(i128) add+mul+binary vs BigDecimal",
  });
  report.push_ablation_baseline(AblationSpec {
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

pub(super) fn bench_jsonb_ablation(
  report: &mut BenchReport,
  sample: &SampleSet,
  iter_cnt: usize,
) -> Result<usize> {
  let jb = sample.jsonb_doc.as_ref();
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

  report.push_ablation_variant(AblationSpec {
    dimension: DIM,
    variant: "jsonb_indexed_binary",
    metric: "key_path_lookup_ns",
    value: fast_ns,
    baseline: parse_ns,
    unit: "ns/op",
    note: "O(log K) JsonbRef path lookup vs sonic_rs parse",
  });
  report.push_ablation_baseline(AblationSpec {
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

pub(super) fn bench_array_ablation(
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

  report.push_ablation_variant(AblationSpec {
    dimension: DIM,
    variant: "array_flat_packed",
    metric: "int4_64_wire_decode_ns",
    value: flat_dec_ns,
    baseline: vec_dec_ns,
    unit: "ns/op",
    note: "single-buffer SqlArray wire decode vs Vec<OwnedDatum>",
  });
  report.push_ablation_baseline(AblationSpec {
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
  let needle_text =
    SqlArray::from_text_slice(&["org_tag_015_alpha", "org_tag_048_alpha"]).map_err(input_err)?;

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
  report.push_ablation_variant(AblationSpec {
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

pub(super) fn bench_tsvector_and_vector(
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
