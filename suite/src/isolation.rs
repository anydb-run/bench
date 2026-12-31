//! Four-level timeout resolution and dual-keyspace isolation.

use core::hint::black_box;
use std::{
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_base::{
  DatabaseId, EffectiveTimeout, OrgId, SQLSTATE_IDLE_IN_TXN_TIMEOUT, SQLSTATE_IDLE_SESSION_TIMEOUT,
  SQLSTATE_INSUFFICIENT_PRIVILEGE, SQLSTATE_LOCK_NOT_AVAILABLE, SQLSTATE_QUERY_CANCELED,
  SQLSTATE_TRANSACTION_TIMEOUT, TimeoutBudget, TimeoutCeiling, TimeoutCfg, TimeoutKind,
};
use anydb_catalog::{Catalog, DatabaseMeta, FIRST_USER_PHYS_TABLE_ID, OrgPolicy};
use anydb_cdc::SafePointRegistration;
use anydb_ddl::{SafePointPlane, SafePointSet, validate_range};
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_pg_engine::{
  AnyDbConfig, CreateRoleSpec, EmbedSqlSession, EngineCtx, auth::try_auth_lookup,
};
use anydb_pg_proto::SqlSessionSpi;
use anydb_spi_kv::{KeyRange, KvStore, KvTxn};
use anydb_spi_tenant::CapMask;
use anydb_spi_type::{EngineId, KeyspaceCodec, KeyspaceSlot};
use anydb_tenant::{Error as TenantError, TenantPlane};
use anydb_tuple::{ID_LEN, TABLE_PREFIX, record_prefix_arr, sql_range_end};
use hio::sync::AbortSource;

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

fn encode_i64(val: i64) -> [u8; ID_LEN] {
  let pref = record_prefix_arr(val);
  let mut out = [0u8; ID_LEN];
  out.copy_from_slice(&pref[1..1 + ID_LEN]);
  out
}

type KeyBounds = (Vec<u8>, Vec<u8>);

/// Logical half-open bounds of one physical table.
fn logical_table_range(table: i64) -> Result<KeyBounds> {
  let mut logical = Vec::with_capacity(1 + ID_LEN);
  logical.push(TABLE_PREFIX);
  logical.extend_from_slice(&encode_i64(table));
  let logical_end =
    sql_range_end(&logical).ok_or_else(|| Error::Input(String::from("invalid table key range")))?;
  Ok((logical, logical_end))
}

/// Physical bounds packed with `codec`.
fn table_destroy_range(codec: &KeyspaceCodec, table: i64) -> Result<KeyBounds> {
  let (logical, logical_end) = logical_table_range(table)?;
  Ok((codec.pack_key(&logical), codec.pack_key(&logical_end)))
}

async fn seed_table_row(store: &ScopedMemKvStore, table: i64, row_cnt: usize) -> Result<()> {
  let mut txn = store.begin(None).await?;
  let mut logical = Vec::with_capacity(1 + ID_LEN + 8);
  for index in 0..row_cnt {
    logical.clear();
    logical.push(TABLE_PREFIX);
    logical.extend_from_slice(&encode_i64(table));
    logical.extend_from_slice(&encode_i64(index as i64));
    txn.put(logical.clone(), b"payload".to_vec())?;
  }
  let fence = store.shard_fence(&logical)?;
  txn.commit(&[fence], None).await?;
  Ok(())
}

/// Seeds one keyspace and returns its logical key list.
async fn seed_keyspace(
  store: &ScopedMemKvStore,
  tag: &str,
  key_cnt: usize,
) -> Result<Vec<Vec<u8>>> {
  let mut txn = store.begin(None).await?;
  let mut key_li = Vec::with_capacity(key_cnt);
  for index in 0..key_cnt {
    let key = format!("{tag}:{index:06}").into_bytes();
    txn.put(key.clone(), tag.as_bytes().to_vec())?;
    key_li.push(key);
  }
  let fence = store.shard_fence(&key_li[0])?;
  txn.commit(&[fence], None).await?;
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
      let (sess, org, db, role) = black_box((case.session, case.org, case.database, case.role));
      let begin = Instant::now();
      let effective = black_box(EffectiveTimeout::resolve(sess, org, db, role));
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
    let b = black_box(&budget);
    let t = black_box(now);
    let begin = Instant::now();
    let kind = black_box(b.expired_kind(t));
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
    let tok = black_box(&token);
    let begin = Instant::now();
    let hit = black_box(tok.is_aborted());
    abort_hist.record_duration(begin.elapsed())?;
    aborted += usize::from(hit);
  }

  let cluster = MockKvCluster::new();
  let store_a = cluster.scoped_by_name("anydb")?;
  let store_b = cluster.scoped_by_name("org_b")?;
  let codec_a = store_a.codec().clone();
  let codec_b = store_b.codec().clone();
  let key_cnt = scale.oltp_key_cnt.max(64);
  let key_a_li = seed_keyspace(&store_a, "iso-a", key_cnt).await?;
  let key_b_li = seed_keyspace(&store_b, "iso-b", key_cnt).await?;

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
  let range_a = KeyRange::forward(b"iso-a:".to_vec(), b"iso-a;".to_vec(), 10_000);
  let range_b = KeyRange::forward(b"iso-b:".to_vec(), b"iso-b;".to_vec(), 10_000);
  for _ in 0..round_cnt {
    let txn = store_a.begin(None).await?;
    let begin = Instant::now();
    let pair_li = txn.scan(&range_a, None).await?;
    scan_hist.record_duration(begin.elapsed())?;
    key_a_cnt = pair_li.len();
    if pair_li.iter().any(|pair| !pair.key.starts_with(b"iso-a:")) {
      return Err(Error::Input(String::from(
        "keyspace A scan returned a foreign key",
      )));
    }
    txn.rollback().await?;

    let txn_b = store_b.begin(None).await?;
    let begin = Instant::now();
    let pair_b = txn_b.scan(&range_b, None).await?;
    scan_hist.record_duration(begin.elapsed())?;
    key_b_cnt = pair_b.len();
    if pair_b.iter().any(|pair| !pair.key.starts_with(b"iso-b:")) {
      return Err(Error::Input(String::from(
        "keyspace B scan returned a foreign key",
      )));
    }
    txn_b.rollback().await?;
  }

  let timeout_sqlstate_cnt = TIMEOUT_SQLSTATE
    .iter()
    .filter(|(kind, code, fatal)| {
      kind.sqlstate() == *code && kind.is_fatal() == *fatal && kind.message().contains("timeout")
    })
    .count();

  let catalog_cluster = MockKvCluster::new();
  let catalog_client = catalog_cluster.scoped_by_name("anydb")?;
  let catalog = Catalog::new(catalog_client)?;
  let org_id = OrgId::new(7);
  let db_id = DatabaseId::new(7);
  let org_ceiling = TimeoutCeiling {
    statement_ms: 100,
    ..TimeoutCeiling::default()
  };
  let org_policy = Some(OrgPolicy::new(org_ceiling, 0));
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

  let role_cluster = MockKvCluster::new();
  let role_cfg = AnyDbConfig::default();
  let role_ks = role_cluster.register_keyspace(&role_cfg.shared.keyspace)?;
  let role_client = role_cluster.scoped(role_ks.clone());
  let role_plane = Rc::new(TenantPlane::new(role_client.clone())?);
  let role_engine = Rc::new(EngineCtx::from_backend_with_keyspace_and_plane(
    role_client,
    role_ks,
    role_plane,
    &role_cfg,
  )?);
  let (tenant, tenant_db, alice) = role_engine
    .seed("ceiling-org", "ceiling_db", "alice", org_ceiling)
    .await?;
  let bob = role_engine
    .create_role(CreateRoleSpec::login(
      OrgId::new(tenant.tenant_id),
      tenant_db.db_id,
      "bob",
      false,
      CapMask::EMPTY,
      None,
    ))
    .await?;
  let bob_auth = try_auth_lookup(tenant.clone(), tenant_db.clone(), bob)
    .map_err(TenantError::from)?
    .identity
    .clone();
  let mut bob_sess = EmbedSqlSession::new(Rc::clone(&role_engine), bob_auth);
  let role_reject = bob_sess
    .execute_simple(
      "ALTER ROLE bob SET statement_timeout = '200ms'",
      TimeoutBudget::empty(),
      &AbortSource::new().token(),
    )
    .await
    .is_err_and(|err| err.sqlstate == SQLSTATE_INSUFFICIENT_PRIVILEGE);
  let alice_auth = try_auth_lookup(tenant, tenant_db, alice)
    .map_err(TenantError::from)?
    .identity
    .clone();
  let mut alice_sess = EmbedSqlSession::new(Rc::clone(&role_engine), alice_auth);
  let role_ok = alice_sess
    .execute_simple(
      "ALTER ROLE bob SET statement_timeout = '50ms'",
      TimeoutBudget::empty(),
      &AbortSource::new().token(),
    )
    .await
    .is_ok();
  let ceiling_reject_cnt = usize::from(db_reject) + usize::from(role_reject);
  let ceiling_ok = db_ok && role_ok;

  let destroy_cluster = MockKvCluster::new();
  let destroy_store_a = destroy_cluster.scoped_by_name("destroy_a")?;
  let destroy_store_b = destroy_cluster.scoped_by_name("destroy_b")?;
  let destroy_codec_a = destroy_store_a.codec().clone();
  let destroy_codec_b = destroy_store_b.codec().clone();
  seed_table_row(&destroy_store_a, FIRST_USER_PHYS_TABLE_ID, DESTROY_ROW_CNT).await?;
  seed_table_row(&destroy_store_b, FIRST_USER_PHYS_TABLE_ID, DESTROY_ROW_CNT).await?;
  let (cross_start, cross_end) = table_destroy_range(&destroy_codec_b, FIRST_USER_PHYS_TABLE_ID)?;
  let cross_rejected = destroy_codec_a
    .validate_physical_range(&cross_start, &cross_end)
    .is_err();
  let (valid_start, valid_end) = logical_table_range(FIRST_USER_PHYS_TABLE_ID)?;
  validate_range(&valid_start, &valid_end, FIRST_USER_PHYS_TABLE_ID)?;
  let destroy_fence = destroy_store_a.shard_fence(&valid_start)?;
  destroy_store_a
    .delete_range(&[destroy_fence], &valid_start, &valid_end, None)
    .await?;
  let all_range = KeyRange::forward(Vec::new(), Vec::new(), DESTROY_ROW_CNT + 8);
  let a_left = destroy_store_a.scan(&all_range, None, None).await?.len();
  let b_left = destroy_store_b.scan(&all_range, None, None).await?.len();
  let destroy_ok_cnt = usize::from(a_left == 0 && b_left == DESTROY_ROW_CNT);
  let destroy_reject_cnt = usize::from(cross_rejected);

  let gc_cluster = MockKvCluster::new();
  let gc_codec_a = gc_cluster.register_keyspace("gc_a")?;
  let gc_codec_b = gc_cluster.register_keyspace("gc_b")?;
  let gc_id_a = gc_codec_a.id().get();
  let gc_id_b = gc_codec_b.id().get();
  let safe_point = SafePointSet::new();
  safe_point.register(gc_id_a);
  safe_point.register(gc_id_b);
  let reg_a = SafePointRegistration::new(&gc_codec_a, KeyspaceSlot::Engine(EngineId::PG), 0, 1);
  let now = Instant::now();
  safe_point.advance_txn_safe_point(gc_id_a, 100, now)?;
  let b_before = safe_point.gc_bound(gc_id_b)?.txn_safe_point;
  safe_point.advance_txn_safe_point(gc_id_b, 50, now)?;
  let point_a = safe_point.gc_bound(gc_id_a)?;
  let point_b = safe_point.gc_bound(gc_id_b)?;
  let a_after = point_a.txn_safe_point;
  let b_after = point_b.txn_safe_point;
  // Advancing transactions alone must leave physical GC pinned.
  let gc_isolated = point_a.txn_safe_point == 100
    && point_a.gc_safe_point == 0
    && b_before == 0
    && point_b.txn_safe_point == 50
    && point_b.gc_safe_point == 0
    && a_after == 100
    && b_after == 50
    && SafePointRegistration::validate_service_id(gc_id_a, reg_a.service_id()).is_ok()
    && SafePointRegistration::validate_service_id(gc_id_b, reg_a.service_id()).is_err();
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
