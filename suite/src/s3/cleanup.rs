//! Bucket cleanup and key inventory verification after an S3 benchmark run.

use std::rc::Rc;

use hio::spawn_local;

use crate::{
  error::{Error, Result},
  s3::{
    client::is_success,
    config::S3BenchConfig,
    report::CleanupInventory,
    run::{client_of, join_err, list_all_keys, seed_worker_cnt},
  },
};

/// Releases only the isolated bucket of this run and verifies the inventory.
pub(super) async fn cleanup_bucket(
  config: &S3BenchConfig,
  bucket: &str,
  seeded_obj_cnt: usize,
) -> Result<CleanupInventory> {
  let mut client = client_of(config, bucket)?;
  let listed = list_all_keys(&mut client, seeded_obj_cnt).await?;
  if !is_success(listed.status) {
    return Err(Error::Wire(format!(
      "cleanup list failed with status {}",
      listed.status
    )));
  }
  let listed_obj_cnt = listed.key_li.len();
  let deleted_obj_cnt = delete_keys(config, bucket, &listed.key_li).await?;
  let remaining = list_all_keys(&mut client, seeded_obj_cnt).await?;
  if !is_success(remaining.status) {
    return Err(Error::Wire(format!(
      "cleanup verify list failed with status {}",
      remaining.status
    )));
  }
  let remaining_obj_cnt = remaining.key_li.len();
  if deleted_obj_cnt != listed_obj_cnt || remaining_obj_cnt != 0 {
    return Err(Error::Wire(format!(
      "cleanup incomplete: listed {listed_obj_cnt} deleted {deleted_obj_cnt} remaining {remaining_obj_cnt}"
    )));
  }
  let deleted = client.delete_bucket().await?;
  let after_delete = list_all_keys(&mut client, 0).await?;
  let bucket_deleted = is_success(deleted.status) && after_delete.status == 404;
  let clean = bucket_deleted && listed_obj_cnt == seeded_obj_cnt;
  Ok(CleanupInventory {
    bucket: bucket.to_owned(),
    seeded_obj_cnt,
    listed_obj_cnt,
    deleted_obj_cnt,
    remaining_obj_cnt,
    bucket_deleted,
    clean,
  })
}

/// Deletes every listed key across worker shards of one client bucket.
async fn delete_keys(config: &S3BenchConfig, bucket: &str, key_li: &[String]) -> Result<usize> {
  if key_li.is_empty() {
    return Ok(0);
  }
  let workers = seed_worker_cnt(config).min(key_li.len());
  let shared_key_li = Rc::new(key_li.to_vec());
  let mut handle_li = Vec::with_capacity(workers);
  for worker_idx in 0..workers {
    let cfg = config.clone();
    let bucket = bucket.to_owned();
    let shared = Rc::clone(&shared_key_li);
    handle_li.push(spawn_local(async move {
      let mut client = client_of(&cfg, &bucket)?;
      let mut deleted = 0_usize;
      let mut idx = worker_idx;
      while idx < shared.len() {
        let record = client.delete_object(&shared[idx]).await?;
        if is_success(record.status) || record.status == 404 {
          deleted += 1;
        }
        idx += workers;
      }
      Ok::<usize, Error>(deleted)
    }));
  }
  let mut deleted = 0_usize;
  for handle in handle_li {
    deleted += handle.await.map_err(join_err)??;
  }
  Ok(deleted)
}

/// Inventory of a run that keeps its isolated bucket.
pub(super) fn retained_inventory(bucket: &str, seeded_obj_cnt: usize) -> CleanupInventory {
  CleanupInventory {
    bucket: bucket.to_owned(),
    seeded_obj_cnt,
    remaining_obj_cnt: seeded_obj_cnt,
    ..CleanupInventory::default()
  }
}
