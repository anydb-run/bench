//! Workload sizes for the smoke and full runs.
//!
//! The mock backend keeps every row in a `BTreeMap`, so the full vector count
//! is capped well below the 100k-org target to keep the in-process run
//! under the 256 MiB assertion. The org dimension itself reaches 100k.

use crate::idle_pool::DEEP_SAMPLE_CNT;

/// Idle connections exercised by the dedicated dehydration benchmark.
pub const IDLE_1M_CONN_CNT: usize = 1_000_000;

/// One workload size set.
#[derive(Debug, Clone, Copy)]
pub struct Scale {
  /// OLTP operations per mode.
  pub oltp_op_cnt: usize,
  /// Distinct OLTP keys.
  pub oltp_key_cnt: usize,
  /// Open-loop rate in operations per second.
  pub oltp_rate_per_s: u64,
  /// Batch rows per commit shape.
  pub batch_row_cnt: usize,
  /// Rows per pipelined flush.
  pub batch_chunk_cnt: usize,
  /// HTAP source rows.
  pub htap_row_cnt: usize,
  /// Distinct partition groups.
  pub htap_group_cnt: usize,
  /// Vector rows.
  pub vector_row_cnt: usize,
  /// Vector dimensions of the embedding column.
  pub vector_dim: usize,
  /// Mode-A orgs.
  pub org_cnt: usize,
  /// Orgs per database.
  pub db_per_org_cnt: usize,
  /// Bounded catalog cache capacity.
  pub cache_cap: usize,
  /// Parked idle connections; the smoke value covers the whole Tier 2A deep-promotion sample.
  pub idle_conn_cnt: usize,
  /// Sustained CDC writes.
  pub cdc_write_cnt: usize,
  /// Billing and isolation lookups.
  pub lookup_cnt: usize,
  /// Data-type microbenchmark iterations.
  pub datatype_iter_cnt: usize,
}

impl Scale {
  /// Fast deterministic sizes used by `--smoke` and the regression tests.
  #[must_use]
  pub const fn smoke() -> Self {
    Self {
      oltp_op_cnt: 2_000,
      oltp_key_cnt: 128,
      oltp_rate_per_s: 200_000,
      batch_row_cnt: 4_000,
      batch_chunk_cnt: 256,
      htap_row_cnt: 512,
      htap_group_cnt: 16,
      vector_row_cnt: 128,
      vector_dim: 1536,
      org_cnt: 2_000,
      db_per_org_cnt: 2,
      cache_cap: 256,
      idle_conn_cnt: DEEP_SAMPLE_CNT,
      cdc_write_cnt: 500,
      lookup_cnt: 20_000,
      datatype_iter_cnt: 1_000,
    }
  }

  /// Full baseline sizes used by `cargo bench -p anydb_bench`.
  #[must_use]
  pub const fn full() -> Self {
    Self {
      oltp_op_cnt: 100_000,
      oltp_key_cnt: 4_096,
      oltp_rate_per_s: 2_000_000,
      batch_row_cnt: 200_000,
      batch_chunk_cnt: 1_024,
      htap_row_cnt: 8_192,
      htap_group_cnt: 64,
      vector_row_cnt: 4_096,
      vector_dim: 1536,
      org_cnt: 100_000,
      db_per_org_cnt: 4,
      cache_cap: 1_024,
      idle_conn_cnt: 20_000,
      cdc_write_cnt: 20_000,
      lookup_cnt: 500_000,
      datatype_iter_cnt: 20_000,
    }
  }

  /// Sizes for the dedicated one-million-idle-connection run.
  ///
  /// Every other dimension keeps its smoke size so `--idle-1m` measures only
  /// the dehydration path and stays independent of the analytical workloads.
  #[must_use]
  pub const fn idle_1m() -> Self {
    let mut scale = Self::smoke();
    scale.idle_conn_cnt = IDLE_1M_CONN_CNT;
    scale
  }

  /// Overrides `idle_conn_cnt` for progressive real-socket runs (`1` -> `20_000` -> `20_001+`).
  #[must_use]
  pub const fn with_idle_conn_cnt(mut self, conn_cnt: usize) -> Self {
    self.idle_conn_cnt = conn_cnt;
    self
  }

  /// Number of dimensions reported by the harness.
  pub const DIM_CNT: usize = 10;
}
