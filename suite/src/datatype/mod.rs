//! PostgreSQL 21-type codec, storage, in-memory operator, and ablation benchmark dimension.

mod ablation;
mod codec;
mod gin;
mod sample;

use core::fmt;

use self::sample::SampleSet;
use crate::{Error, Result, report::BenchReport, scale::Scale};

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

/// Maps a codec failure onto the crate input error.
fn input_err(err: impl fmt::Display) -> Error {
  Error::Input(err.to_string())
}

/// Runs wire, `RowV2`, in-memory operator, and heap-footprint ablation benchmarks across 21 types.
pub fn run(report: &mut BenchReport, scale: Scale) -> Result<DatatypeOut> {
  let iter_cnt = scale.datatype_iter_cnt.max(1);
  let sample_set = SampleSet::build()?;

  let covered_type_cnt = codec::bench_wire_roundtrip(report, &sample_set, iter_cnt)?;
  codec::bench_row_v2(report, &sample_set, iter_cnt)?;
  let small_num_peak_byte = ablation::bench_numeric_ablation(report, iter_cnt)?;
  let jsonb_lookup_peak_byte = ablation::bench_jsonb_ablation(report, &sample_set, iter_cnt)?;
  let array_subscript_peak_byte = ablation::bench_array_ablation(report, &sample_set, iter_cnt)?;
  ablation::bench_tsvector_and_vector(report, &sample_set, iter_cnt)?;
  gin::bench_gin_residual_elision(report, iter_cnt)?;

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
