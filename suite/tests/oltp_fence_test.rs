//! Integration tests for [`anydb_bench::oltp::dedup_shard_fences`].

use anydb_bench::{error::Error, oltp::dedup_shard_fences};
use anydb_spi_kv::ShardFence;
use anydb_spi_type::{Epoch, NodeId, ShardId};

#[test]
fn dedup_shard_fences_collapses_identical_single_shard() {
  let fence = ShardFence::new(ShardId::new(1), NodeId::new(1), Epoch::new(1));
  let deduped = dedup_shard_fences(&[fence, fence]).expect("identical fences dedup");
  assert_eq!(deduped, vec![fence]);
  assert!(dedup_shard_fences(&[]).expect("empty fences").is_empty());
}

#[test]
fn dedup_shard_fences_preserves_distinct_shards_and_rejects_conflicts() {
  let fence_a = ShardFence::new(ShardId::new(1), NodeId::new(1), Epoch::new(1));
  let fence_b = ShardFence::new(ShardId::new(2), NodeId::new(2), Epoch::new(3));
  let deduped = dedup_shard_fences(&[fence_a, fence_b, fence_a]).expect("distinct shards");
  assert_eq!(deduped, vec![fence_a, fence_b]);

  let stale_a = ShardFence::new(ShardId::new(1), NodeId::new(1), Epoch::new(2));
  assert!(matches!(
    dedup_shard_fences(&[fence_a, stale_a]),
    Err(Error::Input(msg)) if msg.contains("conflicting shard fences")
  ));
}
