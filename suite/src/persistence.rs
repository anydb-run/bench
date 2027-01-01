//! Pre-benchmark PostgreSQL / AnyDB-PG persistence GUC verification (`SHOW fsync`
//! and `SHOW synchronous_commit`) to prevent apples-to-oranges comparisons.

use std::result;

use sonic_rs::{Object, Value};

use crate::clickbench::client::{ClientCfg, PgClient};

/// Declared durability tier enforced before benchmarks execute.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PersistenceTier {
  /// Strong synchronous WAL durability (`fsync=on`, `synchronous_commit=on`).
  StrongAlways,
  /// Relaxed asynchronous/everysec reference tier (`ref_everysec`).
  RefEverysec,
}

impl PersistenceTier {
  /// Canonical wire/CLI identifier.
  #[must_use]
  pub const fn as_str(self) -> &'static str {
    match self {
      Self::StrongAlways => "strong_always",
      Self::RefEverysec => "ref_everysec",
    }
  }

  /// Parses `--persistence-tier` flag values.
  ///
  /// # Errors
  ///
  /// Returns an error for unsupported tier names.
  pub fn parse(raw: &str) -> result::Result<Self, String> {
    match raw.trim() {
      "strong_always" => Ok(Self::StrongAlways),
      "ref_everysec" => Ok(Self::RefEverysec),
      other => Err(format!(
        "unsupported --persistence-tier '{other}'; expected strong_always or ref_everysec"
      )),
    }
  }
}

/// Result of querying `SHOW fsync`, `SHOW synchronous_commit`, and `SHOW server_version`.
#[derive(Debug, Clone)]
pub struct PgPersistenceProbe {
  /// Declared durability tier.
  pub tier: PersistenceTier,
  /// Observed `fsync` value (or `engine_wal_default` when AnyDB leaves GUC empty).
  pub fsync: String,
  /// Observed `synchronous_commit` value (or `engine_wal_default` on AnyDB).
  pub synchronous_commit: String,
  /// Observed `server_version`.
  pub server_version: String,
  /// Whether the configuration satisfies `tier`.
  pub verified: bool,
}

impl PgPersistenceProbe {
  /// Concise summary suitable for `CheckRow` details and logs.
  #[must_use]
  pub fn summary_line(&self) -> String {
    format!(
      "tier={} fsync={} synchronous_commit={} server_version={}",
      self.tier.as_str(),
      self.fsync,
      self.synchronous_commit,
      self.server_version
    )
  }

  /// Serializes probe fields to a JSON object.
  #[must_use]
  pub fn to_value(&self) -> Value {
    let mut obj = Object::new();
    obj.insert("tier", self.tier.as_str());
    obj.insert("fsync", self.fsync.as_str());
    obj.insert("synchronous_commit", self.synchronous_commit.as_str());
    obj.insert("server_version", self.server_version.as_str());
    obj.insert("verified", self.verified);
    obj.into_value()
  }
}

fn query_show(client: &mut PgClient, guc: &str) -> result::Result<String, String> {
  let out = client
    .query(&format!("SHOW {guc}"))
    .map_err(|err| format!("SHOW {guc} failed: {err}"))?;
  let raw = out
    .row_li
    .first()
    .and_then(|row| row.first())
    .and_then(|cell| cell.as_deref())
    .map(|bytes| String::from_utf8_lossy(bytes).trim().to_ascii_lowercase())
    .unwrap_or_default();
  Ok(raw)
}

/// Connects to `cfg`, queries `SHOW fsync` and `SHOW synchronous_commit`, and
/// rejects mismatches against `tier`.
///
/// # Errors
///
/// Returns an error if the endpoint cannot be queried or reports a durability
/// setting weaker than `tier`.
pub fn probe_pg_persistence(
  cfg: &ClientCfg,
  tier: PersistenceTier,
) -> result::Result<PgPersistenceProbe, String> {
  let mut client = PgClient::connect(cfg)
    .map_err(|err| format!("persistence probe connect {}:{}: {err}", cfg.host, cfg.port))?;
  let fsync_res = query_show(&mut client, "fsync");
  let sync_res = query_show(&mut client, "synchronous_commit");
  let ver_res = query_show(&mut client, "server_version");
  client.close();

  let raw_fsync = fsync_res?;
  let raw_sync = sync_res?;
  let server_version = ver_res.unwrap_or_default();

  if raw_fsync == "off" || (!raw_fsync.is_empty() && raw_fsync != "on") {
    return Err(format!(
      "persistence mismatch on {}:{}: fsync='{raw_fsync}', expected 'on' for tier {}",
      cfg.host,
      cfg.port,
      tier.as_str()
    ));
  }
  if raw_fsync.is_empty() && !cfg.target.is_anydb() {
    return Err(format!(
      "persistence mismatch on {}:{}: SHOW fsync returned empty",
      cfg.host, cfg.port
    ));
  }

  match tier {
    PersistenceTier::StrongAlways => {
      if raw_sync.is_empty() {
        if !cfg.target.is_anydb() {
          return Err(format!(
            "persistence mismatch on {}:{}: SHOW synchronous_commit returned empty",
            cfg.host, cfg.port
          ));
        }
      } else if !matches!(raw_sync.as_str(), "on" | "remote_apply" | "remote_write") {
        return Err(format!(
          "persistence mismatch on {}:{}: synchronous_commit='{raw_sync}', expected on/remote_apply/remote_write for strong_always",
          cfg.host, cfg.port
        ));
      }
    }
    PersistenceTier::RefEverysec => {
      if raw_sync.is_empty() && !cfg.target.is_anydb() {
        return Err(format!(
          "persistence mismatch on {}:{}: SHOW synchronous_commit returned empty",
          cfg.host, cfg.port
        ));
      }
    }
  }

  let fsync = if raw_fsync.is_empty() {
    String::from("engine_wal_default")
  } else {
    raw_fsync
  };
  let synchronous_commit = if raw_sync.is_empty() {
    String::from("engine_wal_default")
  } else {
    raw_sync
  };

  Ok(PgPersistenceProbe {
    tier,
    fsync,
    synchronous_commit,
    server_version,
    verified: true,
  })
}
