//! Head-to-head `go-ycsb` harness for `anydbd` against `tidb-server`.
//!
//! The two targets run identical workloads, swapping only the endpoint and wire
//! driver: `anydbd` speaks PostgreSQL v3 on 5432 and `tidb-server` speaks the
//! MySQL protocol on 14000. Every workload parameter, from the record count to
//! the thread list, comes from one [`YcsbConfig`], and the generated
//! invocations only swap the connection properties. [`Plan`] therefore proves
//! the runs are comparable before the live runner in `src/bin/ycsb.rs` spawns
//! a single `go-ycsb` process.
//!
//! `go-ycsb` reports HDR-histogram percentiles through its
//! `measurementtype=histogram` measurer. [`Measurement`] parses the JSON form of
//! that output, [`YcsbReport`] pairs the two targets per workload and thread
//! count, and renders both machine-readable JSON and a Markdown comparison.
//! [`WorkDir`] owns the per-run temporary directory so no `/tmp` artifact
//! survives a failed run.

pub mod baseline;
pub mod measurement;
pub mod plan;
pub mod report;
pub mod workload;

pub use baseline::{YcsbTiDbBaseline, load_tidb_baseline};
pub use measurement::{Measurement, OpLatency};
pub use plan::{Invocation, Phase, Plan, YcsbConfig, build_go_ycsb_arg_li};
pub use report::{
  Hotspot, PairRow, ProfileRow, RunParam, Sample, YcsbReport, render_hotspot_li, top_hotspot_li,
};
pub use workload::Workload;

pub use crate::{target::Target, work_dir::WorkDir};

/// Upstream `go-ycsb` release used by every comparison.
pub const GO_YCSB_VERSION: &str = "v1.0.3";
