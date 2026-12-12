//! Shared AnyDB/TiDB sample pairing for both comparison sections.

use anydb_bench::target::Target;

/// Paired report consumed by a section runner.
pub(crate) trait PairReport<Sample> {
  /// Stores one AnyDB/TiDB sample pair.
  fn pair_store(&mut self, anydb: Sample, tidb: Sample) -> Result<(), String>;
}

/// Buffers an AnyDB sample and pairs it with the following TiDB sample.
pub(crate) fn pair_push<Sample, R: PairReport<Sample>>(
  pending: &mut Option<Sample>,
  target: Target,
  sample: Sample,
  report: &mut R,
) -> Result<(), String> {
  if target == Target::AnyDb {
    *pending = Some(sample);
    return Ok(());
  }
  let anydb = pending
    .take()
    .ok_or_else(|| String::from("tidb-server run arrived without an anydbd pair"))?;
  report.pair_store(anydb, sample)
}
