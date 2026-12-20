//! Head-to-head `go-tpc tpch` harness for `anydbd` against `tidb-server`.
//!
//! `go-tpc` owns the TPC-H SQL and the SF1 answer files. The harness drives
//! cleanup, prepare, one cold execution of all 22 queries, repeated warm
//! executions and the final cleanup on both targets with the same scale factor
//! and query order. When the scale factor is 1, every measured run also passes
//! `--check=true`, so an incorrect result fails the comparison.

pub mod baseline;
pub mod config;
pub mod measure;
pub mod q1;
pub mod query;
pub mod report;

pub use baseline::{TpchTiDbBaseline, load_tidb_baseline};
pub use config::{
  DEFAULT_GO_TPC, DEFAULT_GO_TPC_SRC, Phase, TpchConfig, TpchInvocation, TpchPlan,
  build_go_tpc_arg_li,
};
pub use measure::{TpchMeasurement, TpchOp};
pub use q1::{Q1PhaseSample, measure_q1, q1_query, verify_q1_answer};
pub use query::{
  QUERY_CNT, QUERY_LI, TpchQuery, csv_for_indices, measured_query_csv, parse_query_li, query,
  query_csv,
};
pub use report::{TpchPairRow, TpchParam, TpchReport, TpchRun};

/// Upstream `go-tpc` release used by every comparison.
pub const GO_TPC_VERSION: &str = "v1.0.12";
