//! Four-level timeout resolution and dual-keyspace isolation.

use std::time::{Duration, Instant};

use anydb_base::{
  AuthCredential, DatabaseId, EffectiveTimeout, EngineKind, OrgId, RoleId, RoleScope,
  SQLSTATE_IDLE_IN_TXN_TIMEOUT, SQLSTATE_IDLE_SESSION_TIMEOUT, SQLSTATE_INSUFFICIENT_PRIVILEGE,
  SQLSTATE_LOCK_NOT_AVAILABLE, SQLSTATE_QUERY_CANCELED, SQLSTATE_TRANSACTION_TIMEOUT,
  TimeoutBudget, TimeoutCeiling, TimeoutCfg, TimeoutKind,
};
use anydb_catalog::{Catalog, DatabaseMeta, OrgPolicy};
use anydb_kv::{DestroyReq, GcCoordinator, GcPd, KeyspaceCodec, KvClient, KvError, TxnCfg};
use anydb_kv_mock::{MockCluster, MockTiKvClient, begin_mock};
use anydb_org::{OrgMeta, OrgRole, TiKvOrgStore};
use anydb_tuple::{ID_LEN, TABLE_PREFIX, encode_i64, sql_range_end};
use hio::sync::AbortSource;
use hipstr::LocalHipStr;

use crate::{
  error::{Error, Result},
  hist::{Hist, LatSummary},
  report::BenchReport,
  scale::Scale,
};

/// Rows seeded per keyspace for the destroy-range guard.
const DESTROY_ROW_CNT: usize = 32;

/// Timeout SQLSTATEs the server must report for the five deadline kinds.
const TIMEOUT_SQLSTATE: [(TimeoutKind, &str, bool); 5] = [
  (TimeoutKind::Statement, SQLSTATE_QUERY_CANCELED, false),
  (TimeoutKind::Lock, SQLSTATE_LOCK_NOT_AVAILABLE, false),
  (TimeoutKind::Transaction, SQLSTATE_TRANSACTION_TIMEOUT, true),
  (
    TimeoutKind::IdleInTransaction,
    SQLSTATE_IDLE_IN_TXN_TIMEOUT,
    true,
  ),
  (
    TimeoutKind::IdleSession,
    SQLSTATE_IDLE_SESSION_TIMEOUT,
    true,
  ),
];

/// Report dimension name.
pub const DIM: &str = "isolation";

/// Timeout and keyspace results.
#[derive(Debug, Clone)]
pub struct IsolationOut {
  /// `EffectiveTimeout::resolve` latency.
  pub resolve: LatSummary,
  /// Deadline check latency.
  pub deadline_check: LatSummary,
  /// Abort check latency.
  pub abort_check: LatSummary,
  /// Cross-keyspace scan latency.
  pub scan: LatSummary,
  /// Rows returned by the keyspace-A scan.
  pub key_a_cnt: usize,
  /// Rows returned by the keyspace-B scan.
  pub key_b_cnt: usize,
  /// Keyspace identifiers.
  pub keyspace_pair: (u32, u32),
  /// Largest deviation between a requested and an effective timeout.
  pub max_deviation_ms: u64,
  /// Timeout kinds whose SQLSTATE, fatality and message all matched.
  pub timeout_sqlstate_cnt: usize,
  /// Child ceilings rejected with `42501` (database + role).
  pub ceiling_reject_cnt: usize,
  /// Destroy ranges that removed rows inside their own keyspace.
  pub destroy_ok_cnt: usize,
  /// Cross-keyspace destroy attempts rejected by the local guard.
  pub destroy_reject_cnt: usize,
  /// GC safe points of keyspaces A and B after both advanced independently.
  pub gc_safe_point_pair: (u64, u64),
}

/// One deterministic timeout scenario.
struct TimeoutCase {
  /// Session request.
  session: TimeoutCfg,
  /// Org ceiling.
  org: TimeoutCeiling,
  /// Database ceiling.
  database: TimeoutCeiling,
  /// Role ceiling.
  role: TimeoutCeiling,
  /// Expected effective statement timeout.
  expect: u64,
}

/// Cases covering the `min_nonzero` contract.
fn timeout_case_li() -> Vec<TimeoutCase> {
  let mut case_li = vec![TimeoutCase {
    session: TimeoutCfg {
      statement_ms: 50,
      ..TimeoutCfg::default()
    },
    org: TimeoutCeiling {
      statement_ms: 100,
      ..TimeoutCeiling::default()
    },
    database: TimeoutCeiling::default(),
    role: TimeoutCeiling::default(),
    expect: 50,
  }];
  case_li.push(TimeoutCase {
    session: TimeoutCfg::default(),
    org: TimeoutCeiling {
      statement_ms: 100,
      ..TimeoutCeiling::default()
    },
    database: TimeoutCeiling::default(),
    role: TimeoutCeiling::default(),
    expect: 100,
  });
  case_li.push(TimeoutCase {
    session: TimeoutCfg {
      statement_ms: u64::MAX,
      ..TimeoutCfg::default()
    },
    org: TimeoutCeiling {
      statement_ms: 100,
      ..TimeoutCeiling::default()
    },
    database: TimeoutCeiling {
      statement_ms: 200,
      ..TimeoutCeiling::default()
    },
    role: TimeoutCeiling {
      statement_ms: 50,
      ..TimeoutCeiling::default()
    },
    expect: 50,
  });
  case_li.push(TimeoutCase {
    session: TimeoutCfg::default(),
    org: TimeoutCeiling::default(),
    database: TimeoutCeiling::default(),
    role: TimeoutCeiling::default(),
    expect: 0,
  });
  case_li.push(TimeoutCase {
    session: TimeoutCfg {
      statement_ms: 1_000,
      transaction_ms: 2_000,
      ..TimeoutCfg::default()
    },
    org: TimeoutCeiling {
      statement_ms: 10,
      transaction_ms: 20,
      ..TimeoutCeiling::default()
    },
    database: TimeoutCeiling::default(),
    role: TimeoutCeiling::default(),
    expect: 10,
  });
  case_li.push(TimeoutCase {
    session: TimeoutCfg {
      statement_ms: 0,
      ..TimeoutCfg::default()
    },
    org: TimeoutCeiling {
      statement_ms: 7,
      ..TimeoutCeiling::default()
    },
    database: TimeoutCeiling::default(),
    role: TimeoutCeiling::default(),
    expect: 7,
  });
  // A superuser lowering the org ceiling re-clamps wider database and role
  // rows on the next statement without rewriting either child.
  case_li.push(TimeoutCase {
    session: TimeoutCfg {
      statement_ms: 500,
      ..TimeoutCfg::default()
    },
    org: TimeoutCeiling {
      statement_ms: 100,
      ..TimeoutCeiling::default()
    },
    database: TimeoutCeiling {
      statement_ms: 500,
      ..TimeoutCeiling::default()
    },
    role: TimeoutCeiling {
      statement_ms: 500,
      ..TimeoutCeiling::default()
    },
    expect: 100,
  });
  case_li
}

/// Seeds rows under one physical table so a destroy range can remove them.
fn table_destroy_range(codec: &KeyspaceCodec, table: i64) -> (Vec<u8>, Vec<u8>) {
  let mut logical = Vec::with_capacity(1 + ID_LEN);
  logical.push(TABLE_PREFIX);
  logical.extend_from_slice(&encode_i64(table));
  let logical_end = sql_range_end(&logical).expect("valid table key");
  (codec.pack_key(&logical), codec.pack_key(&logical_end))
}

async fn seed_table_row(
  cluster: &MockCluster,
  codec: &KeyspaceCodec,
  table: i64,
  row_cnt: usize,
) -> Result<()> {
  let mut txn = begin_mock(
    cluster.clone(),
    codec.clone(),
    TxnCfg::new(),
    TimeoutBudget::empty(),
  )
  .await?;
  let mut logical = Vec::with_capacity(1 + ID_LEN + 8);
  for index in 0..row_cnt {
    logical.clear();
    logical.push(TABLE_PREFIX);
    logical.extend_from_slice(&encode_i64(table));
    logical.extend_from_slice(&encode_i64(index as i64));
    txn.put(&logical, b"payload")?;
  }
  txn.commit().await?;
  Ok(())
}

/// Builds one role descriptor at a given statement ceiling.
fn role_of(org: OrgId, role_id: u64, name: &str, db: DatabaseId, statement_ms: u64) -> OrgRole {
  OrgRole {
    org_id: org,
    user_id: None,
    role_id: RoleId::new(role_id),
    engine: EngineKind::Pg,
    pg_oid: 9_000 + u32::try_from(role_id).unwrap_or(0),
    name: LocalHipStr::from(name),
    credential: AuthCredential::None,
    scope: RoleScope::DatabaseScoped,
    allowed_db_id: Some(db),
    can_login: true,
    can_create_db: false,
    can_create_role: false,
    bypass_rls: false,
    can_replicate: false,
    conn_limit: -1,
    valid_until_us: None,
    timeout_ceiling: TimeoutCeiling {
      statement_ms,
      ..TimeoutCeiling::default()
    },
  }
}

/// Seeds one keyspace and returns its logical key list.
async fn seed_keyspace(
  cluster: &MockCluster,
  codec: &KeyspaceCodec,
  tag: &str,
  key_cnt: usize,
) -> Result<Vec<Vec<u8>>> {
  let mut txn = begin_mock(
    cluster.clone(),
    codec.clone(),
    TxnCfg::new(),
    TimeoutBudget::empty(),
  )
  .await?;
  let mut key_li = Vec::with_capacity(key_cnt);
  for index in 0..key_cnt {
    let key = format!("{tag}:{index:06}").into_bytes();
    txn.put(&key, tag.as_bytes())?;
    key_li.push(key);
  }
  txn.commit().await?;
  Ok(key_li)
}

/// Runs the timeout and dual-keyspace benchmark.
///
/// # Errors
///
/// Returns a mock KV or histogram failure.
pub async fn run(report: &mut BenchReport, scale: Scale) -> Result<IsolationOut> {
  let case_li = timeout_case_li();
  let mut resolve_hist = Hist::new()?;
  let mut max_deviation_ms = 0_u64;
  let mut correct = true;
  for _ in 0..scale.lookup_cnt {
    for case in &case_li {
      let begin = Instant::now();
      let effective = EffectiveTimeout::resolve(case.session, case.org, case.database, case.role);
      resolve_hist.record_duration(begin.elapsed())?;
      let deviation = effective.statement_ms.abs_diff(case.expect);
      max_deviation_ms = max_deviation_ms.max(deviation);
      correct &= deviation == 0;
    }
  }

  let now = Instant::now();
  let budget = TimeoutBudget::new(
    Some(now + Duration::from_millis(1)),
    Some(now + Duration::from_millis(2)),
    Some(now + Duration::from_millis(3)),
  );
  let mut deadline_hist = Hist::new()?;
  for _ in 0..scale.lookup_cnt {
    let begin = Instant::now();
    let kind = budget.expired_kind(now);
    deadline_hist.record_duration(begin.elapsed())?;
    if kind.is_some() {
      return Err(Error::Input(String::from(
        "unexpired budget reported a deadline",
      )));
    }
  }
  let expired_stmt = TimeoutBudget::new(Some(now - Duration::from_millis(1)), None, None);
  let expired_txn = TimeoutBudget::new(None, Some(now - Duration::from_millis(1)), None);
  let deadline_order_ok = expired_stmt.expired_kind(now) == Some(TimeoutKind::Statement)
    && expired_txn.expired_kind(now) == Some(TimeoutKind::Transaction);

  let source = AbortSource::new();
  let token = source.token();
  source.abort();
  let mut abort_hist = Hist::new()?;
  let mut aborted = 0_usize;
  for _ in 0..scale.lookup_cnt {
    let begin = Instant::now();
    let hit = token.is_aborted();
    abort_hist.record_duration(begin.elapsed())?;
    aborted += usize::from(hit);
  }

  let cluster = MockCluster::new();
  let codec_a = cluster.codec("anydb")?;
  cluster.add_keyspace("org_b");
  let codec_b = cluster.codec("org_b")?;
  let key_cnt = scale.oltp_key_cnt.max(64);
  let key_a_li = seed_keyspace(&cluster, &codec_a, "iso-a", key_cnt).await?;
  let key_b_li = seed_keyspace(&cluster, &codec_b, "iso-b", key_cnt).await?;

  let prefix_a = *codec_a.prefix();
  let prefix_b = *codec_b.prefix();
  let packed_a = codec_a.pack_key(&key_a_li[0]);
  let packed_b = codec_b.pack_key(&key_b_li[0]);
  let foreign_packed = codec_b.pack_key(&key_b_li[0]);
  let foreign_rejected = codec_a.strip_key(&foreign_packed).is_err();
  let prefix_ok = prefix_a != prefix_b
    && packed_a.starts_with(&prefix_a)
    && packed_b.starts_with(&prefix_b)
    && foreign_rejected;

  let mut scan_hist = Hist::new()?;
  let mut key_a_cnt = 0_usize;
  let mut key_b_cnt = 0_usize;
  let round_cnt = 16_usize;
  for _ in 0..round_cnt {
    let txn = begin_mock(
      cluster.clone(),
      codec_a.clone(),
      TxnCfg::new(),
      TimeoutBudget::empty(),
    )
    .await?;
    let begin = Instant::now();
    let pair_li = txn.scan(b"iso-a:", b"iso-a;", 10_000).await?;
    scan_hist.record_duration(begin.elapsed())?;
    key_a_cnt = pair_li.len();
    if pair_li.iter().any(|(key, _)| !key.starts_with(b"iso-a:")) {
      return Err(Error::Input(String::from(
        "keyspace A scan returned a foreign key",
      )));
    }

    let txn_b = begin_mock(
      cluster.clone(),
      codec_b.clone(),
      TxnCfg::new(),
      TimeoutBudget::empty(),
    )
    .await?;
    let begin = Instant::now();
    let pair_b = txn_b.scan(b"iso-b:", b"iso-b;", 10_000).await?;
    scan_hist.record_duration(begin.elapsed())?;
    key_b_cnt = pair_b.len();
    if pair_b.iter().any(|(key, _)| !key.starts_with(b"iso-b:")) {
      return Err(Error::Input(String::from(
        "keyspace B scan returned a foreign key",
      )));
    }
  }

  let timeout_sqlstate_cnt = TIMEOUT_SQLSTATE
    .iter()
    .filter(|(kind, code, fatal)| {
      kind.sqlstate() == *code && kind.is_fatal() == *fatal && kind.message().contains("timeout")
    })
    .count();

  let catalog_cluster = MockCluster::new();
  let catalog_codec = catalog_cluster.codec("anydb")?;
  let catalog_client = MockTiKvClient::new(catalog_cluster.clone(), catalog_codec);
  let catalog = Catalog::new(catalog_client.clone())?;
  let org_store = TiKvOrgStore::new(catalog_client);
  let org_id = OrgId::new(7);
  let db_id = DatabaseId::new(7);
  let org_meta = OrgMeta {
    org_id,
    name: LocalHipStr::from("ceiling-org"),
    timeout_ceiling: TimeoutCeiling {
      statement_ms: 100,
      ..TimeoutCeiling::default()
    },
    ..OrgMeta::default()
  };
  let org_policy = Some(OrgPolicy {
    timeout_ceiling: org_meta.timeout_ceiling,
    max_conn: org_meta.max_conn,
  });
  org_store
    .upsert_org(&org_meta, TimeoutBudget::empty())
    .await?;
  let wide_ceiling = TimeoutCeiling {
    statement_ms: 200,
    ..TimeoutCeiling::default()
  };
  let narrow_ceiling = TimeoutCeiling {
    statement_ms: 50,
    ..TimeoutCeiling::default()
  };
  let db_reject = catalog
    .update_database(
      org_id,
      &DatabaseMeta {
        db_id,
        timeout_ceiling: wide_ceiling,
        ..DatabaseMeta::default()
      },
      org_policy,
      TimeoutBudget::empty(),
    )
    .await
    .is_err_and(|err| err.sqlstate() == SQLSTATE_INSUFFICIENT_PRIVILEGE);
  let db_ok = catalog
    .register_database(
      org_id,
      &DatabaseMeta {
        db_id,
        timeout_ceiling: narrow_ceiling,
        ..DatabaseMeta::default()
      },
      org_policy,
      TimeoutBudget::empty(),
    )
    .await
    .is_ok();
  let role_reject = org_store
    .create_role(
      &role_of(org_id, 1, "wide_app", db_id, 200),
      TimeoutBudget::empty(),
    )
    .await
    .is_err_and(|err| err.sqlstate() == SQLSTATE_INSUFFICIENT_PRIVILEGE);
  let role_ok = org_store
    .create_role(
      &role_of(org_id, 2, "narrow_app", db_id, 50),
      TimeoutBudget::empty(),
    )
    .await
    .is_ok();
  let ceiling_reject_cnt = usize::from(db_reject) + usize::from(role_reject);
  let ceiling_ok = db_ok && role_ok;

  let destroy_cluster = MockCluster::new();
  destroy_cluster.add_keyspace("destroy_a");
  destroy_cluster.add_keyspace("destroy_b");
  let destroy_codec_a = destroy_cluster.codec("destroy_a")?;
  let destroy_codec_b = destroy_cluster.codec("destroy_b")?;
  seed_table_row(&destroy_cluster, &destroy_codec_a, 1_024, DESTROY_ROW_CNT).await?;
  seed_table_row(&destroy_cluster, &destroy_codec_b, 1_024, DESTROY_ROW_CNT).await?;
  let destroy_client_a = MockTiKvClient::new(destroy_cluster.clone(), destroy_codec_a.clone());
  let destroy_prefix_a = *destroy_codec_a.prefix();
  let destroy_prefix_b = *destroy_codec_b.prefix();
  let (cross_start, cross_end) = table_destroy_range(&destroy_codec_b, 1_024);
  let cross_req = DestroyReq::new(
    cross_start,
    cross_end,
    TimeoutBudget::empty(),
    Instant::now(),
  )?;
  let cross_rejected = destroy_client_a
    .destroy_range(cross_req)
    .await
    .is_err_and(|err| matches!(err, KvError::UnsafeDestroyRejected(_)));
  let (valid_start, valid_end) = table_destroy_range(&destroy_codec_a, 1_024);
  let valid_req = DestroyReq::new(
    valid_start,
    valid_end,
    TimeoutBudget::empty(),
    Instant::now(),
  )?;
  destroy_client_a.destroy_range(valid_req).await?;
  let destroy_key_li = destroy_cluster.key_li();
  let a_left = destroy_key_li
    .iter()
    .filter(|key| key.starts_with(&destroy_prefix_a))
    .count();
  let b_left = destroy_key_li
    .iter()
    .filter(|key| key.starts_with(&destroy_prefix_b))
    .count();
  let destroy_ok_cnt = usize::from(a_left == 0 && b_left == DESTROY_ROW_CNT);
  let destroy_reject_cnt = usize::from(cross_rejected);

  let gc_cluster = MockCluster::new();
  gc_cluster.add_keyspace("gc_a");
  gc_cluster.add_keyspace("gc_b");
  let gc_codec_a = gc_cluster.codec("gc_a")?;
  let gc_codec_b = gc_cluster.codec("gc_b")?;
  let gc_id_a = gc_codec_a.id().get();
  let gc_id_b = gc_codec_b.id().get();
  let coord_a = GcCoordinator::new(&gc_codec_a, 0);
  let coord_b = GcCoordinator::new(&gc_codec_b, 0);
  let point_a = coord_a
    .advance(&gc_cluster, 100, 60, TimeoutBudget::empty(), None)
    .await?;
  let b_before = gc_cluster.get_gc_state(gc_id_b).await?.txn_safe_point;
  let point_b = coord_b
    .advance(&gc_cluster, 50, 60, TimeoutBudget::empty(), None)
    .await?;
  let a_after = gc_cluster.get_gc_state(gc_id_a).await?.txn_safe_point;
  let b_after = gc_cluster.get_gc_state(gc_id_b).await?.txn_safe_point;
  // Advancing transactions alone must leave physical GC pinned.
  let gc_isolated = point_a.txn_safe_point == 100
    && point_a.gc_safe_point == 0
    && b_before == 0
    && point_b.txn_safe_point == 50
    && point_b.gc_safe_point == 0
    && a_after == 100
    && b_after == 50
    && GcCoordinator::validate_service_id(gc_id_a, coord_a.service_id()).is_ok()
    && GcCoordinator::validate_service_id(gc_id_b, coord_a.service_id()).is_err();
  let gc_safe_point_pair = (a_after, b_after);

  let resolve = resolve_hist.summary();
  let deadline_check = deadline_hist.summary();
  let abort_check = abort_hist.summary();
  let scan = scan_hist.summary();

  report.push(
    DIM,
    "resolve_p50",
    resolve.p50_us,
    "us",
    "four-level min_nonzero",
  );
  report.push(DIM, "resolve_p99", resolve.p99_us, "us", String::new());
  report.push(
    DIM,
    "deadline_check_p50",
    deadline_check.p50_us,
    "us",
    "TimeoutBudget",
  );
  report.push(
    DIM,
    "abort_check_p50",
    abort_check.p50_us,
    "us",
    "AbortToken",
  );
  report.push(
    DIM,
    "dual_keyspace_scan_p50",
    scan.p50_us,
    "us",
    "per-keyspace range",
  );
  report.push(
    DIM,
    "keyspace_a_row_cnt",
    key_a_cnt as f64,
    "row",
    String::new(),
  );
  report.push(
    DIM,
    "keyspace_b_row_cnt",
    key_b_cnt as f64,
    "row",
    String::new(),
  );
  report.push(
    DIM,
    "keyspace_id_a",
    f64::from(codec_a.id().get()),
    "id",
    String::new(),
  );
  report.push(
    DIM,
    "keyspace_id_b",
    f64::from(codec_b.id().get()),
    "id",
    String::new(),
  );
  report.push(
    DIM,
    "timeout_sqlstate_cnt",
    timeout_sqlstate_cnt as f64,
    "kind",
    "57014/55P03/25P04/25P03/57P05",
  );
  report.push(
    DIM,
    "ceiling_reject_cnt",
    ceiling_reject_cnt as f64,
    "reject",
    "child ceiling wider than the org ceiling",
  );
  report.push(
    DIM,
    "destroy_ok_cnt",
    destroy_ok_cnt as f64,
    "range",
    "rows removed from the owning keyspace only",
  );
  report.push(
    DIM,
    "destroy_reject_cnt",
    destroy_reject_cnt as f64,
    "range",
    "cross-keyspace UnsafeDestroyRange rejected",
  );
  report.push(
    DIM,
    "gc_safe_point_a",
    gc_safe_point_pair.0 as f64,
    "ts",
    "keyspace A safe point",
  );
  report.push(
    DIM,
    "gc_safe_point_b",
    gc_safe_point_pair.1 as f64,
    "ts",
    "keyspace B safe point",
  );

  report.check(
    "timeout_min_nonzero",
    correct && max_deviation_ms == 0,
    format!("max deviation {max_deviation_ms} ms"),
  );
  report.check(
    "timeout_budget_not_expired",
    deadline_check.count == scale.lookup_cnt as u64 && deadline_order_ok,
    "fresh deadlines stay armed; expired statement/txn deadlines fire",
  );
  report.check(
    "abort_token_observes_cancel",
    aborted == scale.lookup_cnt,
    format!("{aborted} observations"),
  );
  report.check(
    "keyspace_prefix_isolated",
    prefix_ok && key_a_cnt == key_cnt && key_b_cnt == key_cnt,
    format!(
      "prefix {prefix_a:?} vs {prefix_b:?}, rows {key_a_cnt}/{key_b_cnt}, foreign rejected {foreign_rejected}"
    ),
  );
  report.check(
    "timeout_sqlstate_mapping",
    timeout_sqlstate_cnt == TIMEOUT_SQLSTATE.len(),
    format!(
      "{timeout_sqlstate_cnt}/{} SQLSTATEs matched",
      TIMEOUT_SQLSTATE.len()
    ),
  );
  report.check(
    "org_child_ceiling_rejected",
    ceiling_reject_cnt == 2 && ceiling_ok,
    format!(
      "database rejected {db_reject}, role rejected {role_reject}, valid children accepted {ceiling_ok}"
    ),
  );
  report.check(
    "unsafe_destroy_keyspace_guard",
    destroy_reject_cnt == 1 && destroy_ok_cnt == 1,
    format!("cross rejected {cross_rejected}, keyspace A left {a_left}, keyspace B left {b_left}"),
  );
  report.check(
    "gc_safe_point_isolated",
    gc_isolated,
    format!(
      "A {} -> {}, B {} -> {}",
      point_a.txn_safe_point, a_after, b_before, b_after
    ),
  );

  Ok(IsolationOut {
    resolve,
    deadline_check,
    abort_check,
    scan,
    key_a_cnt,
    key_b_cnt,
    keyspace_pair: (codec_a.id().get(), codec_b.id().get()),
    max_deviation_ms,
    timeout_sqlstate_cnt,
    ceiling_reject_cnt,
    destroy_ok_cnt,
    destroy_reject_cnt,
    gc_safe_point_pair,
  })
}
