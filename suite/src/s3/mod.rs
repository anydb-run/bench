//! Independent mixed-object S3 workload benchmark.
//!
//! The module owns the whole measurement path: an async per-core HTTP/1.1 S3
//! client with pure SigV4 header signing, deterministic object generation and
//! streaming verification, resource telemetry, and the report that renders
//! Markdown, JSON and a [`crate::report::BenchReport`] projection. It never
//! touches the gateway, the protocol or the connection pool, so the numbers
//! describe a real object store without depending on the benchmark harness'
//! mock cluster.

mod audit;
mod cleanup;
pub mod client;
pub mod config;
pub mod report;
pub mod run;
pub mod sigv4;
pub mod telemetry;
pub mod tier_amp;

/// Objects at or below this length stay inline in the object metadata path.
pub const INLINE_THRESHOLD_BYTE: usize = 16 * 1024;
/// Payload length of one streaming write or read window.
pub const STREAM_CHUNK_BYTE: usize = 4 * 1024 * 1024;
/// Default streaming window budget of one in-flight request.
pub const DEFAULT_STREAM_WINDOW_BYTE: usize = 4 * 1024 * 1024;
/// Benchmark dimension name used by every report row.
pub const DIM: &str = "s3_object";

pub use client::{
  ByteRange, HeadOutcome, ListOutcome, OpRecord, RangeAbortOutcome, S3Client, is_success,
};
pub use config::{
  AccessDist, PACK_THRESHOLD_BYTE, RoundPhase, S3BenchConfig, WorkloadMix, key_index, payload_seed,
};
pub use report::{
  CancelAudit, CleanupInventory, GroupKey, GroupSummary, MemoryModelAblation, RoundSample,
  S3BenchReport,
};
pub use run::{run, run_in_runtime, run_in_runtime_with_opt, run_with_opt};
pub use sigv4::{
  SignInput, SignedHeaders, StreamDigest, UNSIGNED_PAYLOAD, canonical_query, canonical_uri,
  expected_digest, expected_digest_pattern, fill_payload_chunk, fill_payload_chunk_pattern,
  format_amz_date, hex_encode, sign_headers, uri_encode, verify_payload_chunk,
  verify_payload_chunk_pattern,
};
pub use telemetry::{
  BottleneckKind, ResourceDelta, ResourceSnapshot, SaturationCheck, classify_bottleneck, snapshot,
};
pub use tier_amp::{
  PayloadPattern, PlacementTier, S3RunOpt, ServerMetricsSnapshot, ServerWriteAmpDelta,
  TierAmpSample,
};
