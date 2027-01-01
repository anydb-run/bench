//! Head-to-head `sysbench` harness for `anydbd` against `tidb-server`.
//!
//! Both targets run identical benchmark phases, so only the endpoint, driver and
//! connection flags differ. [`SysConfig`] feeds both targets; [`SysPlan`]
//! emits a clean schema load, then the `oltp_read_write` and
//! `oltp_point_select` workloads at every thread count as an AnyDB warm-up and
//! measured run immediately followed by the TiDB pair.
//!
//! `sysbench` prints its statistics to standard output. [`SysStat`] parses the
//! aggregate transaction, query and latency block plus the latency histogram,
//! and [`SysReport`] pairs both targets with p50, p99 and throughput ratios.

pub mod baseline;
pub mod config;
pub mod measurement;
pub mod report;
pub mod workload;

pub use baseline::{SysTiDbBaseline, load_tidb_baseline};
pub use config::{
  DEFAULT_SYSBENCH, DEFAULT_SYSBENCH_LUA_DIR, DEFAULT_SYSBENCH_SRC, Phase, SysConfig,
  SysInvocation, SysPlan,
};
pub use measurement::{SysStat, failure_line_li};
pub use report::{SysPairRow, SysParam, SysReport, SysSample};
pub use workload::SysWorkload;

/// Upstream `sysbench` release used by every comparison.
pub const SYSBENCH_VERSION: &str = "1.0.20";
