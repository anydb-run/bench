//! SaaS billing view projection and org role routing.
//!
//! Uses `anydb_pg_sysview` directly to measure the planner-facing virtual
//! relation descriptors that the sysview scanner consumes, plus the pure
//! `PhysicalClamp` evaluation that decides row visibility before any scan starts.

use core::hint::black_box;
use std::time::Instant;

use anydb_base::{DatabaseId, OrgId, RoleId};
use anydb_pg_sysview::{
  BILLING_CURRENT_OID, BILLING_DATABASE_USAGE_OID, BILLING_ORG_USAGE_OID, BILLING_USAGE_DAILY_OID,
  BILLING_USAGE_HOURLY_OID, PhysicalClamp, SessionAuth, is_billing_view, virtual_relation,
};
use anydb_spi_tenant::CapMask;
use anydb_tenant::CAP_TENANT_ADMIN;

use crate::{
  error::{Error, Result},
  hist::{Hist, LatSummary},
  report::{AblationSpec, BenchReport},
  scale::Scale,
};

/// Report dimension name.
pub const DIM: &str = "billing";

/// Physical row clamp imported directly from [`anydb_pg_sysview::PhysicalClamp`].
pub type RoleClamp = PhysicalClamp;

/// Billing and role results.
#[derive(Debug, Clone)]
pub struct BillingOut {
  /// `pg_roles` descriptor projection latency.
  pub role_latency: LatSummary,
  /// `pg_billing_current` descriptor projection latency.
  pub billing_latency: LatSummary,
  /// Columns projected by `pg_roles`.
  pub role_col_cnt: usize,
  /// Columns projected by `pg_billing_current`.
  pub billing_col_cnt: usize,
  /// Org isolation checks that passed.
  pub clamp_pass_cnt: usize,
  /// Org isolation checks executed.
  pub clamp_check_cnt: usize,
  /// Billing OIDs recognized by the read-only guard.
  pub billing_view_cnt: usize,
}

/// Counts the live columns of one virtual relation without materializing their
/// names, so the timed loop does not allocate per iteration.
fn relation_col_cnt(schema: &str, name: &str) -> Result<usize> {
  virtual_relation(schema, name)
    .map(|snapshot| snapshot.active_col_li().count())
    .ok_or_else(|| Error::Input(format!("virtual relation {name} missing")))
}

/// Runs the billing and role-routing dimension.
///
/// # Errors
///
/// Returns a histogram failure or a missing virtual relation.
pub fn run(report: &mut BenchReport, scale: Scale) -> Result<BillingOut> {
  let mut role_hist = Hist::new()?;
  let mut role_col_cnt = 0_usize;
  for _ in 0..scale.lookup_cnt {
    let schema = black_box("pg_catalog");
    let rel = black_box("pg_roles");
    let begin = Instant::now();
    role_col_cnt = black_box(relation_col_cnt(schema, rel)?);
    role_hist.record_duration(begin.elapsed())?;
  }

  let mut billing_hist = Hist::new()?;
  let mut billing_col_cnt = 0_usize;
  for _ in 0..scale.lookup_cnt {
    let schema = black_box("pg_catalog");
    let rel = black_box("pg_billing_current");
    let begin = Instant::now();
    billing_col_cnt = black_box(relation_col_cnt(schema, rel)?);
    billing_hist.record_duration(begin.elapsed())?;
  }

  let org_a = OrgId::new(1);
  let org_b = OrgId::new(2);
  let db_one = DatabaseId::new(1);
  let db_two = DatabaseId::new(2);
  let role_id = RoleId::new(1);
  let a = SessionAuth::database_scoped(org_a, db_one, role_id, "db1", "t1", "u1").clamp();
  let b = SessionAuth::database_scoped(org_a, db_one, role_id, "db1", "t1", "u1")
    .with_cap_mask(CapMask::from_raw(CAP_TENANT_ADMIN))
    .clamp();
  let c = SessionAuth::database_scoped(org_a, db_one, role_id, "db1", "t1", "u1")
    .with_superuser(true)
    .clamp();
  let mut clamp_pass_cnt = 0_usize;
  let mut clamp_check_cnt = 0_usize;
  let mut clamp_hist = Hist::new()?;
  for _ in 0..scale.lookup_cnt {
    let (ca, cb, cc) = (black_box(a), black_box(b), black_box(c));
    let (oa, ob, d1, d2) = black_box((org_a, org_b, db_one, db_two));
    let begin = Instant::now();
    let ok = black_box(
      ca.admits(oa, d1)
        && !ca.admits(oa, d2)
        && !ca.admits(ob, d1)
        && cb.admits(oa, d2)
        && !cb.admits(ob, d1)
        && cc.admits(ob, d2),
    );
    clamp_hist.record_duration(begin.elapsed())?;
    clamp_check_cnt += 6;
    clamp_pass_cnt += usize::from(ok) * 6;
  }

  let billing_oid_li = [
    BILLING_ORG_USAGE_OID,
    BILLING_DATABASE_USAGE_OID,
    BILLING_USAGE_HOURLY_OID,
    BILLING_USAGE_DAILY_OID,
    BILLING_CURRENT_OID,
  ];
  let billing_view_cnt = billing_oid_li
    .iter()
    .filter(|oid| is_billing_view(**oid))
    .count();
  let billing_current_ok = virtual_relation("pg_catalog", "pg_billing_current")
    .is_some_and(|snapshot| snapshot.meta.pg_oid == BILLING_CURRENT_OID);

  let role = role_hist.summary();
  let billing = billing_hist.summary();
  let clamp = clamp_hist.summary();
  report.push(
    DIM,
    "role_projection_p50",
    role.p50_us,
    "us",
    "pg_roles descriptor",
  );
  report.push(DIM, "role_projection_p99", role.p99_us, "us", String::new());
  report.push(
    DIM,
    "role_col_cnt",
    role_col_cnt as f64,
    "col",
    String::new(),
  );
  report.push(
    DIM,
    "billing_projection_p50",
    billing.p50_us,
    "us",
    "pg_billing_current descriptor",
  );
  report.push(
    DIM,
    "billing_projection_p99",
    billing.p99_us,
    "us",
    String::new(),
  );
  report.push(
    DIM,
    "billing_col_cnt",
    billing_col_cnt as f64,
    "col",
    String::new(),
  );
  report.push(
    DIM,
    "role_clamp_p50",
    clamp.p50_us,
    "us",
    "RoleScope routing check",
  );
  report.push(
    DIM,
    "clamp_pass_cnt",
    clamp_pass_cnt as f64,
    "check",
    "local RoleScope clamp model",
  );
  report.push(
    DIM,
    "clamp_check_cnt",
    clamp_check_cnt as f64,
    "check",
    String::new(),
  );
  report.push(
    DIM,
    "billing_view_cnt",
    billing_view_cnt as f64,
    "view",
    "read-only OID range 9001..=9005",
  );

  report.push_ablation_baseline(AblationSpec {
    dimension: DIM,
    variant: "database_scoped",
    metric: "role_projection_p50_us",
    value: role.p50_us,
    unit: "us",
    baseline: role.p50_us,
    note: "baseline",
  });
  report.push_ablation_variant(AblationSpec {
    dimension: DIM,
    variant: "billing_projection",
    metric: "p50_us",
    value: billing.p50_us,
    unit: "us",
    baseline: role.p50_us,
    note: "metering view",
  });

  report.check(
    "billing_read_only",
    billing_view_cnt == billing_oid_li.len() && billing_current_ok,
    "every billing relation is a read-only virtual view",
  );
  report.check(
    "billing_role_scope",
    clamp_pass_cnt == clamp_check_cnt,
    format!("{clamp_pass_cnt}/{clamp_check_cnt} local clamp checks"),
  );
  report.check(
    "billing_columns",
    role_col_cnt > 0 && billing_col_cnt > 0,
    format!("{role_col_cnt} role cols, {billing_col_cnt} billing cols"),
  );

  Ok(BillingOut {
    role_latency: role,
    billing_latency: billing,
    role_col_cnt,
    billing_col_cnt,
    clamp_pass_cnt,
    clamp_check_cnt,
    billing_view_cnt,
  })
}
