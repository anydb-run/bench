//! Bucket cleanup and key inventory verification after an S3 benchmark run.

use std::{cell::RefCell, rc::Rc};

use hio::spawn_local;

use crate::{
  error::{Error, Result},
  s3::{
    client::{S3Client, is_success},
    config::S3BenchConfig,
    report::CleanupInventory,
    run::{KeyList, client_of, collect_listed_pages, join_err, seed_worker_cnt},
  },
};

/// Follows `ListObjectsV2` continuation tokens for one client bucket.
pub(super) async fn list_all_keys(
  client: &mut S3Client,
  expected_obj_cnt: usize,
) -> Result<KeyList> {
  let shared = Rc::new(RefCell::new(Some(client)));
  collect_listed_pages(expected_obj_cnt, move |token| {
    let shared = Rc::clone(&shared);
    async move {
      let Some(client) = shared.borrow_mut().take() else {
        return Err(Error::Wire(String::from("s3 list client unavailable")));
      };
      let result = client.list_objects_v2(token.as_deref()).await;
      let _ = shared.borrow_mut().replace(client);
      result
    }
  })
  .await
}

/// Releases only the isolated bucket of this run and verifies the inventory.
///
/// Failures during cleanup are captured on [`CleanupInventory::cleanup_err`]
/// instead of aborting `run_with_opt`, so measured matrix and audit results can
/// still be persisted before failing the run assertions.
pub(super) async fn cleanup_bucket(
  config: &S3BenchConfig,
  bucket: &str,
  seeded_obj_cnt: usize,
) -> CleanupInventory {
  let mut inv = CleanupInventory {
    bucket: bucket.to_owned(),
    seeded_obj_cnt,
    ..CleanupInventory::default()
  };
  let mut client = match client_of(config, bucket) {
    Ok(client) => client,
    Err(err) => return inv_err(inv, err.to_string()),
  };
  let listed = match list_all_keys(&mut client, seeded_obj_cnt).await {
    Ok(listed) => listed,
    Err(err) => return inv_err(inv, err.to_string()),
  };
  if !is_success(listed.status) {
    return inv_err(
      inv,
      format!("cleanup list failed with status {}", listed.status),
    );
  }
  inv.listed_obj_cnt = listed.key_li.len();
  inv.deleted_obj_cnt = match delete_keys(config, bucket, &listed.key_li).await {
    Ok(deleted) => deleted,
    Err(err) => {
      inv.remaining_obj_cnt = inv.listed_obj_cnt;
      return inv_err(inv, err.to_string());
    }
  };
  let remaining = match list_all_keys(&mut client, seeded_obj_cnt).await {
    Ok(remaining) => remaining,
    Err(err) => {
      inv.remaining_obj_cnt = inv.listed_obj_cnt.saturating_sub(inv.deleted_obj_cnt);
      return inv_err(inv, err.to_string());
    }
  };
  if !is_success(remaining.status) {
    inv.remaining_obj_cnt = inv.listed_obj_cnt.saturating_sub(inv.deleted_obj_cnt);
    return inv_err(
      inv,
      format!(
        "cleanup verify list failed with status {}",
        remaining.status
      ),
    );
  }
  inv.remaining_obj_cnt = remaining.key_li.len();
  if inv.deleted_obj_cnt != inv.listed_obj_cnt || inv.remaining_obj_cnt != 0 {
    let err_msg = format!(
      "cleanup incomplete: listed {} deleted {} remaining {}",
      inv.listed_obj_cnt, inv.deleted_obj_cnt, inv.remaining_obj_cnt
    );
    return inv_err(inv, err_msg);
  }
  let deleted = match client.delete_bucket().await {
    Ok(record) => record,
    Err(err) => return inv_err(inv, err.to_string()),
  };
  let after_delete = match list_all_keys(&mut client, 0).await {
    Ok(listed) => listed,
    Err(err) => return inv_err(inv, err.to_string()),
  };
  inv.bucket_deleted = is_success(deleted.status) && after_delete.status == 404;
  inv.clean = inv.bucket_deleted && inv.listed_obj_cnt == seeded_obj_cnt;
  if !inv.bucket_deleted {
    inv.cleanup_err = Some(format!(
      "cleanup delete_bucket status={} verify_status={}",
      deleted.status, after_delete.status
    ));
  } else if inv.listed_obj_cnt != seeded_obj_cnt {
    inv.cleanup_err = Some(format!(
      "cleanup listed {} objects, expected {seeded_obj_cnt}",
      inv.listed_obj_cnt
    ));
  }
  inv
}

/// Marks `inv` unclean and records the failure reason.
fn inv_err(mut inv: CleanupInventory, message: String) -> CleanupInventory {
  inv.clean = false;
  inv.cleanup_err = Some(message);
  inv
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
