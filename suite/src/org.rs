//! Unlimited `u64` multi-org scaling and bounded catalog cache behaviour.

use core::mem::size_of;
use std::time::Instant;

use anydb_base::{DatabaseId, OrgId};
use anydb_pg_engine::OrgCatalog;
use wsieve::WSieve;

use crate::{
  alloc::snapshot,
  error::Result,
  hist::{Hist, LatSummary},
  report::{AblationSpec, BenchReport},
  scale::Scale,
};

/// Report dimension name.
pub const DIM: &str = "org";

/// Scaling results shared with the regression tests.
#[derive(Debug, Clone)]
pub struct OrgOut {
  /// Org name lookups.
  pub lookup: LatSummary,
  /// Org names registered.
  pub org_cnt: usize,
  /// Org-database names registered.
  pub database_cnt: usize,
  /// Heap growth per org.
  pub byte_per_org: f64,
  /// Early-window heap growth per org.
  pub byte_per_org_early: f64,
  /// Late-window lookup p99 divided by the early-window p99.
  pub lookup_slope: f64,
  /// Bounded cache hit latency.
  pub cache_latency: LatSummary,
  /// Resident entries after the overflow insert.
  pub cache_len: usize,
  /// Allocated slab slots, never above the capacity.
  pub cache_slot_cnt: usize,
}

/// Deterministic org name.
fn org_name(index: usize) -> String {
  format!("org-{index:08}")
}

/// Deterministic database name.
fn database_name(index: usize) -> String {
  format!("db-{index}")
}

/// Samples one lookup window.
fn lookup_window(directory: &OrgCatalog, name_li: &[String], out: &mut Hist) -> Result<usize> {
  let mut hit_cnt = 0_usize;
  for name in name_li {
    let begin = Instant::now();
    let hit = directory.org(name);
    out.record_duration(begin.elapsed())?;
    hit_cnt += usize::from(hit.is_some());
  }
  Ok(hit_cnt)
}

/// Runs the org scaling dimension.
///
/// # Errors
///
/// Returns a histogram or catalog cache failure.
pub fn run(report: &mut BenchReport, scale: Scale) -> Result<OrgOut> {
  let org_cnt = scale.org_cnt;
  let db_cnt = scale.db_per_org_cnt.max(1);
  let mut name_li: Vec<String> = Vec::with_capacity(org_cnt);
  for index in 0..org_cnt {
    name_li.push(org_name(index));
  }

  let base = snapshot().live_byte;
  let mut directory = OrgCatalog::default();
  let quarter = (org_cnt / 4).max(1);
  let started = Instant::now();
  let mut early_base = 0_usize;
  for (index, name) in name_li.iter().enumerate() {
    let org = OrgId::new(index as u64 + 1);
    directory.insert_org(name, org);
    for db_index in 0..db_cnt {
      directory.insert_database(
        org,
        &database_name(db_index),
        DatabaseId::new(db_index as u64 + 1),
      );
    }
    if index + 1 == quarter {
      early_base = snapshot().live_byte;
    }
  }
  let insert_elapsed = started.elapsed().as_secs_f64();
  let byte_per_org = if org_cnt == 0 {
    0.0
  } else {
    snapshot().live_byte.saturating_sub(base) as f64 / org_cnt as f64
  };
  let byte_per_org_early = if early_base == 0 {
    byte_per_org
  } else {
    early_base.saturating_sub(base) as f64 / quarter as f64
  };
  let alloc_slope = if byte_per_org_early <= 0.0 {
    1.0
  } else {
    byte_per_org / byte_per_org_early
  };

  let split = name_li.len() / 10;
  let early_li = name_li.get(..split).unwrap_or(&[]);
  let late_li = name_li
    .get(name_li.len().saturating_sub(split)..)
    .unwrap_or(&[]);
  let mut early = Hist::new()?;
  let mut late = Hist::new()?;
  let early_hit = lookup_window(&directory, early_li, &mut early)?;
  let late_hit = lookup_window(&directory, late_li, &mut late)?;
  let early_sum = early.summary();
  let late_sum = late.summary();
  let lookup_slope = if early_sum.p99_us <= 0.0 {
    1.0
  } else {
    late_sum.p99_us / early_sum.p99_us
  };

  let mut lookup_hist = Hist::new()?;
  let mut verified = 0_usize;
  for index in 0..scale.lookup_cnt {
    let name_index = (index.wrapping_mul(2_654_435_761)) % org_cnt.max(1);
    let Some(name) = name_li.get(name_index) else {
      continue;
    };
    let begin = Instant::now();
    let hit = directory.org(name);
    lookup_hist.record_duration(begin.elapsed())?;
    verified += usize::from(hit == Some(OrgId::new(name_index as u64 + 1)));
  }

  let cache_cap = scale.cache_cap.max(1);
  let mut cache = WSieve::try_new(cache_cap, usize::MAX)?;
  for index in 0..org_cnt {
    let _ = cache.insert(index as u64, index as u64, 0)?;
  }
  let cache_peak = cache.slot_cnt() * size_of::<(u64, u64, usize)>() + cache.len() * 8;
  let mut cache_hist = Hist::new()?;
  let resident_cnt = org_cnt.min(cache_cap).max(1);
  let resident_floor = org_cnt.saturating_sub(resident_cnt);
  for index in 0..scale.lookup_cnt {
    let offset = index.wrapping_mul(2_654_435_761) % resident_cnt;
    let key = (resident_floor + offset) as u64;
    let begin = Instant::now();
    let value = cache.get(&key);
    cache_hist.record_duration(begin.elapsed())?;
    verified += usize::from(value.is_some());
  }
  let cache_len = cache.len();
  let cache_slot_cnt = cache.slot_cnt();

  let lookup = lookup_hist.summary();
  let cache_latency = cache_hist.summary();
  report.push(DIM, "org_cnt", org_cnt as f64, "org", "Mode A u64 scopes");
  report.push(
    DIM,
    "database_cnt",
    (org_cnt.saturating_mul(db_cnt)) as f64,
    "db",
    "databases across orgs",
  );
  report.push(
    DIM,
    "insert_org_per_s",
    if insert_elapsed <= f64::EPSILON {
      0.0
    } else {
      org_cnt as f64 / insert_elapsed
    },
    "org/s",
    "name directory inserts",
  );
  report.push(DIM, "lookup_p50", lookup.p50_us, "us", "name to OrgId");
  report.push(DIM, "lookup_p99", lookup.p99_us, "us", String::new());
  report.push(
    DIM,
    "lookup_slope",
    lookup_slope,
    "ratio",
    "late/early p99; near 1 is O(1)",
  );
  report.push(
    DIM,
    "bytes_per_org",
    byte_per_org,
    "B/org",
    "directory heap",
  );
  report.push(
    DIM,
    "bytes_per_org_early",
    byte_per_org_early,
    "B/org",
    "first quarter of orgs",
  );
  report.push(
    DIM,
    "alloc_slope",
    alloc_slope,
    "ratio",
    "full/early bytes per org; near 1 is linear",
  );
  report.push(
    DIM,
    "cache_capacity",
    cache_cap as f64,
    "entry",
    String::new(),
  );
  report.push(DIM, "cache_len", cache_len as f64, "entry", String::new());
  report.push(
    DIM,
    "cache_slot_cnt",
    cache_slot_cnt as f64,
    "slot",
    String::new(),
  );
  report.push(
    DIM,
    "cache_peak",
    cache_peak as f64,
    "B",
    "bounded slab estimate",
  );
  report.push(
    DIM,
    "cache_get_p50",
    cache_latency.p50_us,
    "us",
    String::new(),
  );
  report.push(
    DIM,
    "cache_get_p99",
    cache_latency.p99_us,
    "us",
    String::new(),
  );

  report.push_ablation_baseline(AblationSpec {
    dimension: DIM,
    variant: "full_directory",
    metric: "lookup_p99_us",
    value: lookup.p99_us,
    unit: "us",
    baseline: lookup.p99_us,
    note: "unbounded name table",
  });
  report.push_ablation_variant(AblationSpec {
    dimension: DIM,
    variant: "bounded_cache",
    metric: "lookup_p99_us",
    value: cache_latency.p99_us,
    unit: "us",
    baseline: lookup.p99_us,
    note: "fixed-capacity catalog cache",
  });

  report.check(
    "org_lookup_all_hit",
    early_hit == early_li.len()
      && late_hit == late_li.len()
      && verified >= scale.lookup_cnt.saturating_mul(2),
    format!(
      "early {early_hit}/{}, late {late_hit}/{}",
      early_li.len(),
      late_li.len()
    ),
  );
  report.check(
    "org_o1_slope",
    lookup_slope < 8.0,
    format!("late/early p99 ratio {lookup_slope}"),
  );
  report.check(
    "org_alloc_flat",
    alloc_slope < 1.5,
    format!("bytes/org slope {alloc_slope}"),
  );
  report.check(
    "org_cache_bounded",
    cache_len <= cache_cap && cache_slot_cnt <= cache_cap,
    format!(
      "len {} <= cap {}, slots {}",
      cache_len, cache_cap, cache_slot_cnt
    ),
  );

  Ok(OrgOut {
    lookup,
    org_cnt,
    database_cnt: org_cnt.saturating_mul(db_cnt),
    byte_per_org,
    byte_per_org_early,
    lookup_slope,
    cache_latency,
    cache_len,
    cache_slot_cnt,
  })
}
