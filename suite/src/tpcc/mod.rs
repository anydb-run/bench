//! Head-to-head `go-tpc` TPC-C harness for `anydbd` against `tidb-server`.
//!
//! The two targets run identical workloads, swapping only the endpoint and wire
//! driver: `anydbd` speaks PostgreSQL on 5432 and `tidb-server` speaks MySQL
//! on 14000. Every warehouse, thread and timing parameter comes from one
//! [`TpccConfig`], and the generated invocations only swap the connection
//! flags. [`TpccPlan`] proves both targets run comparable plans before the
//! live runner in `src/bin/tpcc_sysbench.rs` spawns `go-tpc`.
//!
//! `go-tpc` writes its HDR histograms as JSON rows when `--output json` is
//! set. [`TpccMeasurement`] parses the summary block, [`TpccCheck`] validates
//! the strict `tpcc check` transcript, and [`TpccReport`] pairs both targets
//! per warehouse and thread count with `NEW_ORDER` / `PAYMENT` p50 and p99.

pub mod baseline;
pub mod check;
pub mod config;
pub mod measurement;
pub mod report;

pub use baseline::{TpccTiDbBaseline, load_tidb_baseline};
pub use check::{CHECK_ALL_CONDITION_CNT, TpccCheck};
pub use config::{
  DEFAULT_GO_TPC, DEFAULT_GO_TPC_SRC, Phase, TpccConfig, TpccInvocation, TpccPlan,
  build_go_tpc_arg_li,
};
pub use measurement::{OP_NEW_ORDER, OP_PAYMENT, TpccMeasurement, TpccOp, Tpmc};
pub use report::{TpccPairRow, TpccParam, TpccReport, TpccSample};

/// Upstream `go-tpc` release used by every comparison.
pub const GO_TPC_VERSION: &str = "v1.0.12";
