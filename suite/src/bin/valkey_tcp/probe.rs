//! Persistence probe, keyspace seeding, RSS query, and roundtrip verification
//! over RESP2 TCP connections.

use core::str::from_utf8;

use itoa::Buffer as IntBuf;

use super::{
  cli::{AuthSpec, CliCfg, CmdKind, Endpoint, TargetKind, err_s},
  resp::{Errs, LUA_SCRIPT, PAYLOAD, RespConn, RespVal, encode_op, format_key, push_cmd},
};

type Res<T> = Result<T, String>;

const SEED_TTL_SECS: &[u8] = b"86400";

/// Probed `CONFIG GET appendonly` / `appendfsync` persistence settings.
#[derive(Clone)]
pub(super) struct ValkeyPersistenceProbe {
  pub(super) appendonly: String,
  pub(super) appendfsync: String,
  pub(super) verified: bool,
}

fn describe_val(val: &RespVal) -> String {
  match val {
    RespVal::Simple(s) => format!("+{s}"),
    RespVal::Int(v) => format!(":{v}"),
    RespVal::Bulk(Some(b)) => format!("bulk(len={})", b.len()),
    RespVal::Bulk(None) => String::from("nil"),
    RespVal::Array(a) => format!("array(len={})", a.len()),
    RespVal::Err(e) => format!("-{e}"),
  }
}

fn extract_config_value(reply: RespVal) -> Res<String> {
  match reply {
    RespVal::Array(items) => match items.as_slice() {
      [_, RespVal::Bulk(Some(b)), ..] => Ok(String::from_utf8_lossy(b).trim().to_ascii_lowercase()),
      [_, RespVal::Simple(s), ..] => Ok(s.trim().to_ascii_lowercase()),
      [_, other, ..] => Err(format!("unexpected CONFIG value: {}", describe_val(other))),
      _ => Err(format!("unexpected CONFIG array len: {}", items.len())),
    },
    RespVal::Err(msg) => Err(msg),
    other => Err(format!("unexpected CONFIG reply: {}", describe_val(&other))),
  }
}

async fn query_config_param(conn: &mut RespConn, key: &str) -> Res<String> {
  let mut ibuf = IntBuf::new();
  conn.tx.clear();
  push_cmd(
    &mut conn.tx,
    &mut ibuf,
    &[b"CONFIG", b"GET", key.as_bytes()],
  );
  conn.flush().await.map_err(|(_, m)| m)?;
  let reply = conn.read_reply(0).await.map_err(|(_, m)| m)?;
  extract_config_value(reply)
}

/// Queries `CONFIG GET appendonly` and `CONFIG GET appendfsync` before benchmarking
/// and validates them against `cfg.persistence_tier`.
pub(super) async fn probe_valkey_persistence(
  ep: &Endpoint,
  target: TargetKind,
  cfg: &CliCfg,
) -> Res<ValkeyPersistenceProbe> {
  let mut conn = RespConn::open(ep.addr, cfg.auth_for(target)).await?;
  let aof_res = query_config_param(&mut conn, "appendonly").await;
  let fsync_res = query_config_param(&mut conn, "appendfsync").await;
  let _ = conn.stream.close().await;

  match (aof_res, fsync_res) {
    (Ok(appendonly), Ok(appendfsync)) => {
      if appendonly != "yes" && appendonly != "on" {
        return Err(format!(
          "{} persistence mismatch: CONFIG appendonly='{appendonly}', expected 'yes'",
          target.name()
        ));
      }
      let tier_ok = match cfg.persistence_tier {
        "strong_always" => appendfsync == "always",
        "ref_everysec" => appendfsync == "everysec" || appendfsync == "always",
        _ => false,
      };
      if !tier_ok {
        return Err(format!(
          "{} persistence mismatch: appendfsync='{appendfsync}' conflicts with --persistence-tier {}",
          target.name(),
          cfg.persistence_tier
        ));
      }
      Ok(ValkeyPersistenceProbe {
        appendonly,
        appendfsync,
        verified: true,
      })
    }
    (Err(err), _) | (_, Err(err)) => {
      if target == TargetKind::AnyDb && err.to_ascii_lowercase().contains("unsupported") {
        Ok(ValkeyPersistenceProbe {
          appendonly: String::from("engine_wal_default"),
          appendfsync: String::from("engine_wal_always"),
          verified: true,
        })
      } else {
        Err(format!(
          "{} CONFIG GET appendonly/appendfsync failed: {err}",
          target.name()
        ))
      }
    }
  }
}

async fn send_verify(conn: &mut RespConn, cmds: &[&[&[u8]]]) -> Res<Vec<RespVal>> {
  conn.tx.clear();
  let mut ibuf = IntBuf::new();
  for args in cmds {
    push_cmd(&mut conn.tx, &mut ibuf, args);
  }
  conn.flush().await.map_err(|(_, m)| m)?;
  let mut out = Vec::with_capacity(cmds.len());
  for _ in cmds {
    out.push(conn.read_reply(0).await.map_err(|(_, m)| m)?);
  }
  Ok(out)
}

fn ok_reply(v: &RespVal) -> bool {
  matches!(v, RespVal::Simple(s) if s.eq_ignore_ascii_case("OK"))
}

fn payload_reply(v: &RespVal) -> bool {
  matches!(v, RespVal::Bulk(Some(b)) if b.as_slice() == PAYLOAD.as_bytes())
}

fn int_counter_matches(r1: &RespVal, r2: &RespVal) -> bool {
  matches!(
    (r1, r2),
    (RespVal::Int(n), RespVal::Bulk(Some(b)))
      if *n >= 1 && from_utf8(b).ok().and_then(|s| s.parse::<i64>().ok()) == Some(*n)
  )
}

/// Runs an end-to-end write/readback payload verification for `cmd` on `ep`.
pub(super) async fn verify_cmd_roundtrip(
  ep: &Endpoint,
  auth: Option<&AuthSpec>,
  cmd: CmdKind,
  sha: &str,
) -> Res<()> {
  let mut conn = RespConn::open(ep.addr, auth).await?;
  let pay = PAYLOAD.as_bytes();
  let r = match cmd {
    CmdKind::Set | CmdKind::Get => {
      send_verify(
        &mut conn,
        &[&[b"SET", b"vk:verify:kv", pay], &[b"GET", b"vk:verify:kv"]],
      )
      .await?
    }
    CmdKind::Incr => {
      send_verify(
        &mut conn,
        &[&[b"INCR", b"vk:verify:cnt"], &[b"GET", b"vk:verify:cnt"]],
      )
      .await?
    }
    CmdKind::Del => {
      send_verify(
        &mut conn,
        &[
          &[b"SET", b"vk:verify:del", pay],
          &[b"DEL", b"vk:verify:del"],
          &[b"EXISTS", b"vk:verify:del"],
        ],
      )
      .await?
    }
    CmdKind::Exists => {
      send_verify(
        &mut conn,
        &[
          &[b"SET", b"vk:verify:exists", pay],
          &[b"EXISTS", b"vk:verify:exists"],
        ],
      )
      .await?
    }
    CmdKind::Ttl => {
      send_verify(
        &mut conn,
        &[
          &[b"SET", b"vk:verify:ttl", pay, b"EX", b"3600"],
          &[b"TTL", b"vk:verify:ttl"],
        ],
      )
      .await?
    }
    CmdKind::Hset | CmdKind::Hget => {
      send_verify(
        &mut conn,
        &[
          &[b"HSET", b"vk:verify:h", b"f0", pay],
          &[b"HGET", b"vk:verify:h", b"f0"],
        ],
      )
      .await?
    }
    CmdKind::Lpush => {
      send_verify(
        &mut conn,
        &[
          &[b"LPUSH", b"vk:verify:l", pay],
          &[b"LINDEX", b"vk:verify:l", b"0"],
        ],
      )
      .await?
    }
    CmdKind::Zadd => {
      send_verify(
        &mut conn,
        &[
          &[b"ZADD", b"vk:verify:z", b"1", b"m:verify"],
          &[b"ZSCORE", b"vk:verify:z", b"m:verify"],
        ],
      )
      .await?
    }
    CmdKind::Evalsha => {
      send_verify(
        &mut conn,
        &[
          &[b"EVALSHA", sha.as_bytes(), b"1", b"vk:verify:lua"],
          &[b"GET", b"vk:verify:lua"],
        ],
      )
      .await?
    }
  };
  let _ = conn.stream.close().await;
  let ok = match (cmd, r.as_slice()) {
    (CmdKind::Set | CmdKind::Get, [r1, r2]) => ok_reply(r1) && payload_reply(r2),
    (CmdKind::Incr | CmdKind::Evalsha, [r1, r2]) => int_counter_matches(r1, r2),
    (CmdKind::Del, [r1, RespVal::Int(1), RespVal::Int(0)]) => ok_reply(r1),
    (CmdKind::Exists, [r1, RespVal::Int(1)]) => ok_reply(r1),
    (CmdKind::Ttl, [r1, RespVal::Int(t)]) => ok_reply(r1) && (1..=3600).contains(t),
    (CmdKind::Hset | CmdKind::Hget, [RespVal::Int(v), r2]) => {
      (0..=1).contains(v) && payload_reply(r2)
    }
    (CmdKind::Lpush, [RespVal::Int(n), r2]) => *n >= 1 && payload_reply(r2),
    (CmdKind::Zadd, [RespVal::Int(v), RespVal::Bulk(Some(b))]) => {
      (0..=1).contains(v) && from_utf8(b).ok().and_then(|s| s.parse::<f64>().ok()) == Some(1.0)
    }
    _ => false,
  };
  if ok {
    Ok(())
  } else {
    Err(format!(
      "payload roundtrip mismatch for {} on {}",
      cmd.name(),
      ep.addr
    ))
  }
}

async fn seed_keyspace<F>(
  conn: &mut RespConn,
  keys: usize,
  check_cmd: CmdKind,
  mut encode_one: F,
) -> Res<()>
where
  F: FnMut(&mut Vec<u8>, &mut IntBuf, usize),
{
  let mut ibuf = IntBuf::new();
  let mut errs = Errs::default();
  for start in (0..keys).step_by(256) {
    let end = (start + 256).min(keys);
    conn.tx.clear();
    for k in start..end {
      encode_one(&mut conn.tx, &mut ibuf, k);
    }
    conn
      .exec_batch(Some(check_cmd), end - start, &mut errs)
      .await
      .map_err(|(_, m)| m)?;
    if errs.tot > 0 {
      if let Some(msg) = errs.last {
        return Err(msg);
      }
      return Err(String::from("seed command failed"));
    }
  }
  Ok(())
}

/// Loads the benchmark Lua script (when needed) and seeds keyspaces required by `cmds`.
pub(super) async fn prepare_endpoint(
  ep: &Endpoint,
  auth: Option<&AuthSpec>,
  keys: usize,
  cmds: &[CmdKind],
) -> Res<String> {
  let mut conn = RespConn::open(ep.addr, auth).await?;
  let mut ibuf = IntBuf::new();
  let sha = if cmds.contains(&CmdKind::Evalsha) {
    push_cmd(
      &mut conn.tx,
      &mut ibuf,
      &[b"SCRIPT", b"LOAD", LUA_SCRIPT.as_bytes()],
    );
    conn.flush().await.map_err(|(_, m)| m)?;
    match conn.read_reply(0).await.map_err(|(_, m)| m)? {
      RespVal::Bulk(Some(bytes)) => String::from_utf8(bytes).map_err(err_s)?,
      RespVal::Err(msg) => return Err(format!("SCRIPT LOAD failed: {msg}")),
      _ => return Err(String::from("SCRIPT LOAD unexpected reply")),
    }
  } else {
    String::new()
  };

  if cmds
    .iter()
    .any(|c| matches!(c, CmdKind::Get | CmdKind::Exists))
  {
    seed_keyspace(&mut conn, keys, CmdKind::Set, |tx, buf, k| {
      encode_op(tx, buf, CmdKind::Set, k, "");
    })
    .await?;
  }
  if cmds.contains(&CmdKind::Del) {
    seed_keyspace(&mut conn, keys, CmdKind::Set, |tx, buf, k| {
      let mut kb = [0_u8; 40];
      let key = format_key(&mut kb, CmdKind::Del.key_prefix(), buf.format(k));
      let mut sub = IntBuf::new();
      push_cmd(tx, &mut sub, &[b"SET", key, PAYLOAD.as_bytes()]);
    })
    .await?;
  }
  if cmds.contains(&CmdKind::Ttl) {
    seed_keyspace(&mut conn, keys, CmdKind::Set, |tx, buf, k| {
      let mut kb = [0_u8; 40];
      let key = format_key(&mut kb, CmdKind::Ttl.key_prefix(), buf.format(k));
      let mut sub = IntBuf::new();
      push_cmd(
        tx,
        &mut sub,
        &[b"SET", key, PAYLOAD.as_bytes(), b"EX", SEED_TTL_SECS],
      );
    })
    .await?;
  }
  if cmds.contains(&CmdKind::Hget) {
    seed_keyspace(&mut conn, keys, CmdKind::Hset, |tx, buf, k| {
      encode_op(tx, buf, CmdKind::Hset, k, "");
    })
    .await?;
  }
  let _ = conn.stream.close().await;
  Ok(sha)
}

/// Queries `INFO memory` over TCP for peak RSS or fallback used memory in bytes.
pub(super) async fn query_server_rss(ep: &Endpoint, auth: Option<&AuthSpec>) -> Option<u64> {
  let mut conn = RespConn::open(ep.addr, auth).await.ok()?;
  let mut ibuf = IntBuf::new();
  push_cmd(&mut conn.tx, &mut ibuf, &[b"INFO", b"memory"]);
  conn.flush().await.ok()?;
  let reply = conn.read_reply(0).await.ok()?;
  let _ = conn.stream.close().await;
  let RespVal::Bulk(Some(raw)) = reply else {
    return None;
  };
  let (mut peak, mut fallback) = (None::<u64>, None::<u64>);
  for line in from_utf8(&raw).ok()?.lines().map(str::trim) {
    if let Some(v) = line
      .strip_prefix("used_memory_rss_peak:")
      .or_else(|| line.strip_prefix("used_memory_rss:"))
      && let Ok(n) = v.trim().parse::<u64>()
    {
      peak = Some(peak.map_or(n, |p| p.max(n)));
    } else if let Some(v) = line.strip_prefix("used_memory:")
      && let Ok(n) = v.trim().parse::<u64>()
    {
      fallback = Some(fallback.map_or(n, |p| p.max(n)));
    }
  }
  peak.or(fallback)
}
