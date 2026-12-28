//! Synthetic tables, seeders and execution kernels for the HTAP benchmark.

use core::{cmp::Ordering, num::NonZeroU32};
use std::collections::BTreeMap;

use anydb_base::{
  ColId, DatabaseId, OrgId, OwnedDatum, RoleId, SchemaId, SqlDiag, TableId, TierPolicy,
  TimeoutBudget,
};
use anydb_catalog::{
  ColumnMeta, ConstraintKind, ConstraintMeta, FIRST_NORMAL_TXID, FIRST_USER_OID,
  FIRST_USER_PHYS_TABLE_ID, ReplicaIdentity, TableMeta,
};
use anydb_exec::{
  AggSpec, AggregateExec, DataRow, ExecContext, PhysExec, ScalarExpr, ScanExec, SortKeySpec,
  SortedExec, TableScanExec,
};
use anydb_index::Handle;
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_plan::AggFunc;
use anydb_spi_type::SqlType;
use anydb_sql_dialect::{NoSysView, PgDialect};
use anydb_sql_ir::{NullOrder, SortDir};
use anydb_store::{SqlTxn, SqlTxnCfg, SqlTxnOwner, TableStore};

use crate::{
  error::{Error, Result},
  scale::Scale,
};

/// Table id holding the partitioned analytics rows.
const TABLE_ANALYTIC: i64 = FIRST_USER_PHYS_TABLE_ID;
/// Table id holding the vector rows.
const TABLE_VECTOR: i64 = FIRST_USER_PHYS_TABLE_ID + 1;
/// Partitioned `TopN` limit used by the pushdown/locals comparison.
const TOP_N_LIMIT: usize = 8;

/// Builds a deterministic embedding of `dim` floats.
pub(super) fn embedding(seed: usize, dim: usize) -> Vec<f32> {
  (0..dim)
    .map(|axis| {
      let mixed = seed
        .wrapping_mul(2_654_435_761)
        .wrapping_add(axis.wrapping_mul(97));
      (mixed % 1_000) as f32 / 1_000.0
    })
    .collect()
}

/// Metadata for the synthetic analytics table `(id, grp, payload, score)`.
pub(super) fn analytic_meta() -> Result<TableMeta> {
  Ok(TableMeta {
    org_id: OrgId::new(1),
    db_id: DatabaseId::new(1),
    schema_id: SchemaId::new(1),
    table_id: TableId::new(100),
    name: "htap_analytic".into(),
    pg_oid: FIRST_USER_OID + 100,
    phys_table_id: TABLE_ANALYTIC,
    temporary: false,
    unlogged: false,
    replica_identity: ReplicaIdentity::Default,
    replica_identity_index_id: None,
    relallfrozen: 0,
    table_version: 1,
    identity_col: None,
    column_li: vec![
      ColumnMeta::new(ColId::new(1), "id", SqlType::Int8),
      ColumnMeta::new(ColId::new(2), "grp", SqlType::Int8),
      ColumnMeta::new(ColId::new(3), "payload", SqlType::Text),
      ColumnMeta::new(ColId::new(4), "score", SqlType::Float8),
    ],
    constraint_li: vec![ConstraintMeta {
      name: "htap_analytic_pkey".into(),
      pg_oid: NonZeroU32::new(FIRST_USER_OID + 101)
        .ok_or_else(|| Error::Input(String::from("invalid analytic primary key oid")))?,
      kind: ConstraintKind::PrimaryKey,
      conenforced: true,
      convalidated: true,
      conperiod: false,
      col_li: vec![ColId::new(1)],
      expr_raw: None,
    }],
    foreign_key_li: Vec::new(),
    index_li: Vec::new(),
    tier_policy: TierPolicy::HOT_ONLY,
    rls: false,
    force_rls: false,
    owner: RoleId::new(1),
  })
}

/// Metadata for the synthetic vector table `(id, grp, emb)`.
pub(super) fn vector_meta() -> Result<TableMeta> {
  Ok(TableMeta {
    org_id: OrgId::new(1),
    db_id: DatabaseId::new(1),
    schema_id: SchemaId::new(1),
    table_id: TableId::new(101),
    name: "htap_vector".into(),
    pg_oid: FIRST_USER_OID + 102,
    phys_table_id: TABLE_VECTOR,
    temporary: false,
    unlogged: false,
    replica_identity: ReplicaIdentity::Default,
    replica_identity_index_id: None,
    relallfrozen: 0,
    table_version: 1,
    identity_col: None,
    column_li: vec![
      ColumnMeta::new(ColId::new(1), "id", SqlType::Int8),
      ColumnMeta::new(ColId::new(2), "grp", SqlType::Int8),
      ColumnMeta::new(ColId::new(3), "emb", SqlType::Vector),
    ],
    constraint_li: vec![ConstraintMeta {
      name: "htap_vector_pkey".into(),
      pg_oid: NonZeroU32::new(FIRST_USER_OID + 103)
        .ok_or_else(|| Error::Input(String::from("invalid vector primary key oid")))?,
      kind: ConstraintKind::PrimaryKey,
      conenforced: true,
      convalidated: true,
      conperiod: false,
      col_li: vec![ColId::new(1)],
      expr_raw: None,
    }],
    foreign_key_li: Vec::new(),
    index_li: Vec::new(),
    tier_policy: TierPolicy::HOT_ONLY,
    rls: false,
    force_rls: false,
    owner: RoleId::new(1),
  })
}

/// Seeds the analytics table through `TableStore`.
pub(super) async fn seed_analytic(
  store: &ScopedMemKvStore,
  table: &TableStore,
  row_cnt: usize,
  group_cnt: usize,
) -> Result<()> {
  let group_total = group_cnt.max(1);
  let cfg = SqlTxnCfg::new().with_keyspace_id(store.codec().id());
  let mut txn = SqlTxn::begin(store.clone(), cfg).await?;
  txn.set_write_xid(FIRST_NORMAL_TXID)?;
  for index in 0..row_cnt {
    let group = if index % 8 == 0 {
      0
    } else {
      ((index % (group_total.saturating_sub(1)).max(1)) + 1) as i64
    };
    let val_li = vec![
      (ColId::new(1), OwnedDatum::Int8(index as i64)),
      (ColId::new(2), OwnedDatum::Int8(group)),
      (
        ColId::new(3),
        OwnedDatum::Text(format!("payload-{index}").into()),
      ),
      (ColId::new(4), OwnedDatum::Float8((index % 97) as f64)),
    ];
    table.insert(&mut txn, &Handle::Int(index as i64), &val_li)?;
  }
  txn.commit().await?;
  Ok(())
}

/// Seeds the vector table through `TableStore`.
pub(super) async fn seed_vector(
  store: &ScopedMemKvStore,
  table: &TableStore,
  row_cnt: usize,
  dim: usize,
) -> Result<()> {
  let cfg = SqlTxnCfg::new().with_keyspace_id(store.codec().id());
  let mut txn = SqlTxn::begin(store.clone(), cfg).await?;
  txn.set_write_xid(FIRST_NORMAL_TXID)?;
  for index in 0..row_cnt {
    let val_li = vec![
      (ColId::new(1), OwnedDatum::Int8(index as i64)),
      (ColId::new(2), OwnedDatum::Int8((index % 16) as i64)),
      (ColId::new(3), OwnedDatum::Vector(embedding(index, dim))),
    ];
    table.insert(&mut txn, &Handle::Int(index as i64), &val_li)?;
  }
  txn.commit().await?;
  Ok(())
}

/// Drains all rows emitted by `exec`.
async fn collect_exec(exec: &mut PhysExec<ScopedMemKvStore>) -> Result<Vec<DataRow>> {
  let mut ctx: ExecContext<PgDialect, NoSysView, ScopedMemKvStore> =
    ExecContext::new_in(TimeoutBudget::empty());
  let mut out = Vec::new();
  while let Some(chunk) = exec.next_chunk(&mut ctx).await? {
    out.extend(chunk.row_iter());
  }
  Ok(out)
}

/// Projected scan + `AggregateExec` returning `(grp, sum(score))`.
pub(super) async fn run_agg_on(
  store: &ScopedMemKvStore,
  table: &TableStore,
) -> Result<Vec<DataRow>> {
  let cfg = SqlTxnCfg::new().with_keyspace_id(store.codec().id());
  let txn = SqlTxnOwner::new(SqlTxn::begin(store.clone(), cfg).await?);
  let scan = TableScanExec::new(
    TableStore::new(table.meta().clone(), ColId::new(1))?,
    txn.handle(),
    vec![ColId::new(2), ColId::new(4)],
    vec![SqlType::Int8, SqlType::Float8],
  );
  let mut exec = PhysExec::Aggregate(Box::new(AggregateExec::new(
    Box::new(PhysExec::Scan(Box::new(ScanExec::Table(scan)))),
    vec![0],
    Vec::new(),
    vec![AggSpec::new(AggFunc::Sum, Some(ScalarExpr::Col(1)))],
    vec![SqlType::Int8, SqlType::Float8],
  )));
  let rows = collect_exec(&mut exec).await;
  txn.rollback().await?;
  rows
}

/// Full-row pull of the analytics table.
pub(super) async fn pull_analytic(
  store: &ScopedMemKvStore,
  table: &TableStore,
  projection: Vec<ColId>,
  out_ty: Vec<SqlType>,
) -> Result<Vec<DataRow>> {
  let cfg = SqlTxnCfg::new().with_keyspace_id(store.codec().id());
  let txn = SqlTxnOwner::new(SqlTxn::begin(store.clone(), cfg).await?);
  let scan = TableScanExec::new(
    TableStore::new(table.meta().clone(), ColId::new(1))?,
    txn.handle(),
    projection,
    out_ty,
  );
  let mut exec = PhysExec::Scan(Box::new(ScanExec::Table(scan)));
  let rows = collect_exec(&mut exec).await;
  txn.rollback().await?;
  rows
}

/// Projected scan + full `SortedExec` followed by client-side partition truncation to `TOP_N_LIMIT`.
pub(super) async fn run_topn_on(
  store: &ScopedMemKvStore,
  table: &TableStore,
) -> Result<Vec<(i64, i64)>> {
  let cfg = SqlTxnCfg::new().with_keyspace_id(store.codec().id());
  let txn = SqlTxnOwner::new(SqlTxn::begin(store.clone(), cfg).await?);
  let scan = TableScanExec::new(
    TableStore::new(table.meta().clone(), ColId::new(1))?,
    txn.handle(),
    vec![ColId::new(2), ColId::new(4)],
    vec![SqlType::Int8, SqlType::Float8],
  );
  let mut exec = PhysExec::Sort(Box::new(SortedExec::new(
    Box::new(PhysExec::Scan(Box::new(ScanExec::Table(scan)))),
    vec![SqlType::Int8, SqlType::Float8],
    vec![
      SortKeySpec {
        col: 0,
        dir: SortDir::Asc,
        null_order: NullOrder::Last,
      },
      SortKeySpec {
        col: 1,
        dir: SortDir::Desc,
        null_order: NullOrder::Last,
      },
    ],
  )));
  let row_li = collect_exec(&mut exec).await;
  txn.rollback().await?;
  let row_li = row_li?;
  let mut out = Vec::new();
  let mut cur_group: Option<i64> = None;
  let mut cur_cnt = 0_usize;
  for row in row_li {
    if let (Some(OwnedDatum::Int8(group)), Some(OwnedDatum::Float8(score))) =
      (row.first(), row.get(1))
    {
      if cur_group != Some(*group) {
        cur_group = Some(*group);
        cur_cnt = 0;
      }
      if cur_cnt < TOP_N_LIMIT {
        out.push((*group, *score as i64));
        cur_cnt += 1;
      }
    }
  }
  Ok(out)
}

/// Client-side aggregation over pulled full rows `(id, grp, payload, score)`.
pub(super) fn local_aggregate(row_li: &[DataRow]) -> Vec<(i64, i64)> {
  let mut map: BTreeMap<i64, i64> = BTreeMap::new();
  for row in row_li {
    if let (Some(OwnedDatum::Int8(group)), Some(OwnedDatum::Float8(score))) =
      (row.get(1), row.get(3))
    {
      *map.entry(*group).or_default() += *score as i64;
    }
  }
  map.into_iter().collect()
}

/// Client-side partitioned TopN over pulled full rows.
pub(super) fn local_topn(row_li: &[DataRow]) -> Vec<(i64, i64)> {
  let mut map: BTreeMap<i64, Vec<i64>> = BTreeMap::new();
  for row in row_li {
    if let (Some(OwnedDatum::Int8(group)), Some(OwnedDatum::Float8(score))) =
      (row.get(1), row.get(3))
    {
      map.entry(*group).or_default().push(*score as i64);
    }
  }
  let mut kept = Vec::with_capacity(map.len().saturating_mul(TOP_N_LIMIT));
  for (group, mut score_li) in map {
    score_li.sort_unstable_by(|left, right| right.cmp(left));
    score_li.truncate(TOP_N_LIMIT);
    kept.extend(score_li.into_iter().map(|score| (group, score)));
  }
  kept
}

/// Orders `(group, score)` pairs deterministically.
pub(super) fn sort_key(left: &(i64, i64), right: &(i64, i64)) -> Ordering {
  left.0.cmp(&right.0).then_with(|| right.1.cmp(&left.1))
}

/// Pulls vector rows with the requested projection.
pub(super) async fn pull_vector(
  store: &ScopedMemKvStore,
  table: &TableStore,
  projection: Vec<ColId>,
  out_ty: Vec<SqlType>,
) -> Result<Vec<DataRow>> {
  let cfg = SqlTxnCfg::new().with_keyspace_id(store.codec().id());
  let txn = SqlTxnOwner::new(SqlTxn::begin(store.clone(), cfg).await?);
  let scan = TableScanExec::new(
    TableStore::new(table.meta().clone(), ColId::new(1))?,
    txn.handle(),
    projection,
    out_ty,
  );
  let mut exec = PhysExec::Scan(Box::new(ScanExec::Table(scan)));
  let rows = collect_exec(&mut exec).await;
  txn.rollback().await?;
  rows
}

/// Computes squared L2 distance.
fn l2_sq(left: &[f32], right: &[f32]) -> f32 {
  let mut sum = 0.0_f32;
  for (a, b) in left.iter().zip(right) {
    let delta = a - b;
    sum = delta.mul_add(delta, sum);
  }
  sum
}

/// Nearest neighbor handles from projected `(id, emb)` or full `(id, grp, emb)` rows.
pub(super) fn nearest_vector_handles(
  row_li: &[DataRow],
  emb_col: usize,
  query: &[f32],
  limit: usize,
) -> Vec<Vec<u8>> {
  let mut scored: Vec<(f32, i64)> = Vec::with_capacity(row_li.len());
  for row in row_li {
    if let (Some(OwnedDatum::Int8(id)), Some(OwnedDatum::Vector(emb))) =
      (row.first(), row.get(emb_col))
    {
      scored.push((l2_sq(emb, query), *id));
    }
  }
  scored.sort_by(|left, right| {
    left
      .0
      .total_cmp(&right.0)
      .then_with(|| left.1.cmp(&right.1))
  });
  scored
    .into_iter()
    .take(limit)
    .map(|(_, id)| format!("v{id}").into_bytes())
    .collect()
}

/// Compares projected `AggregateExec` group sums with the full-pull fold.
pub(super) fn aggregate_matches(row_li: &[DataRow], local_li: &[(i64, i64)]) -> bool {
  if row_li.len() != local_li.len() {
    return false;
  }
  for (group, sum) in local_li {
    let Some(row) = row_li
      .iter()
      .find(|row| matches!(row.first(), Some(OwnedDatum::Int8(g)) if g == group))
    else {
      return false;
    };
    let Some(OwnedDatum::Float8(pushdown)) = row.get(1) else {
      return false;
    };
    if (pushdown - *sum as f64).abs() > 1e-9 {
      return false;
    }
  }
  true
}

/// Maps a PostgreSQL diagnostic into a benchmark error.
pub(super) fn diag(error: Box<SqlDiag>) -> Error {
  Error::Input(format!("{} ({})", error.message, error.sqlstate))
}

/// Samples per ablation loop.
pub(super) fn sample_cnt(scale: Scale) -> usize {
  if scale.htap_row_cnt <= 1_024 { 8 } else { 32 }
}
