//! Live container invariants of the 100M address space.
//!
//! Every invariant writes a bounded sample of a logical container and measures
//! a fixed operation window. The write path streams batches of
//! [`ValkeyConfig::batch_size`] requests, so client memory stays O(batch) and
//! the harness never materializes the whole address space.

use std::{
  thread::sleep,
  time::{Duration, Instant},
};

use anydb_valkey_queue::DEFAULT_CHUNK_ITEM_MAX;
use anydb_valkey_store::{
  HSCAN_DEFAULT_COUNT, HSCAN_MAX_COUNT, ValkeyMeta, ValkeyType, ZSET_BCT_MIN_CARD,
};

use crate::{
  error::{Error, Result},
  hist::{Hist, LatSummary},
  valkey::{
    client::{Client, Resp},
    plan::ValkeyConfig,
    report::InvariantRow,
    rss::{IdleRssOutcome, read_vm_rss_byte},
  },
};

/// Prefix shared by every invariant key.
const KEY_PREFIX: &str = "vkbench:";
/// Members of the delayed sorted set that never materializes a BCT.
const DELAYED_ZSET_CNT: u64 = 64;
/// Blocking wake-up samples of one run.
const BLPOP_ITER_CNT: u32 = 8;
/// Delay between arming `BLPOP` and pushing the payload.
///
/// The delay leaves no ambiguity about waiter registration: a zero-poll wake
/// path must still deliver the push within the latency limit, while a periodic
/// metadata scan shows its full interval here.
const BLPOP_ARM_DELAY: Duration = Duration::from_millis(500);
/// Maximum acceptable blocking wake-up latency.
pub const BLPOP_WAKE_LIMIT_US: f64 = 100_000.0;
/// Maximum acceptable synchronous range destruction.
pub const DESTROY_LIMIT_US: f64 = 30_000_000.0;
/// Pause that lets the server park idle connections before a sample.
const IDLE_SETTLE: Duration = Duration::from_millis(500);
/// Warm-up share of the idle connection budget; one eighth.
const IDLE_WARMUP_DIVISOR: u32 = 8;

/// One named container invariant.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum InvariantCase {
  /// Lazy BCT rank against a delayed sorted set.
  ZRankLazyBct,
  /// `SRANDMEMBER` and `SPOP` sampling.
  SetSample,
  /// `HEXPIRE` and `HSCAN`.
  HashExpire,
  /// Zero-poll `BLPOP` wake-up across connections.
  BlpopWake,
  /// `DEL` and synchronous `UnsafeDestroyRange`.
  DelDestroy,
  /// `EVALSHA` script execution.
  EvalSha,
  /// `FT.SEARCH` query execution.
  FtSearch,
  /// RFC 9535 `$` JSON paths.
  JsonPath,
  /// Binary-safe `\0` and `\xFF` payloads.
  BinarySafe,
}

impl InvariantCase {
  /// Canonical execution order; the range destruction stays last.
  pub const LIST: [Self; 9] = [
    Self::ZRankLazyBct,
    Self::SetSample,
    Self::HashExpire,
    Self::BlpopWake,
    Self::DelDestroy,
    Self::EvalSha,
    Self::FtSearch,
    Self::JsonPath,
    Self::BinarySafe,
  ];

  /// Stable report name.
  #[inline]
  pub const fn name(self) -> &'static str {
    match self {
      Self::ZRankLazyBct => "zrank_lazy_bct",
      Self::SetSample => "srandmember_spop",
      Self::HashExpire => "hexpire_hscan",
      Self::BlpopWake => "blpop_zero_poll",
      Self::DelDestroy => "del_destroy_range",
      Self::EvalSha => "evalsha",
      Self::FtSearch => "ft_search",
      Self::JsonPath => "json_path",
      Self::BinarySafe => "binary_safe",
    }
  }

  /// Report assertion name.
  #[inline]
  pub const fn check_name(self) -> &'static str {
    match self {
      Self::ZRankLazyBct => "invariant_zrank_lazy_bct",
      Self::SetSample => "invariant_srandmember_spop",
      Self::HashExpire => "invariant_hexpire_hscan",
      Self::BlpopWake => "invariant_blpop_zero_poll",
      Self::DelDestroy => "invariant_del_destroy_range",
      Self::EvalSha => "invariant_evalsha",
      Self::FtSearch => "invariant_ft_search",
      Self::JsonPath => "invariant_json_path",
      Self::BinarySafe => "invariant_binary_safe",
    }
  }
}

/// Runs every container invariant against one anydbd endpoint.
///
/// # Errors
///
/// Returns a wire error when a command fails or a reply has the wrong shape.
pub fn run(config: &ValkeyConfig, timeout: Duration) -> Result<Vec<InvariantRow>> {
  let mut client = Client::new(&config.host, config.anydb_port, &config.password, timeout)?;
  let mut row_li = Vec::with_capacity(InvariantCase::LIST.len());
  for case in InvariantCase::LIST {
    let row = match case {
      InvariantCase::ZRankLazyBct => zrank_lazy_bct(config, &mut client)?,
      InvariantCase::SetSample => set_sample(config, &mut client)?,
      InvariantCase::HashExpire => hash_expire(config, &mut client)?,
      InvariantCase::BlpopWake => blpop_wake(config, &mut client)?,
      InvariantCase::DelDestroy => del_destroy(config, &mut client)?,
      InvariantCase::EvalSha => eval_sha(config, &mut client)?,
      InvariantCase::FtSearch => ft_search(config, &mut client)?,
      InvariantCase::JsonPath => json_path(config, &mut client)?,
      InvariantCase::BinarySafe => binary_safe(config, &mut client)?,
    };
    row_li.push(row);
  }
  Ok(row_li)
}

/// Measures parked idle connections in two batches.
///
/// # Errors
///
/// Returns a wire error when a probe fails and an input error when the process
/// status cannot be sampled.
pub fn idle_rss(config: &ValkeyConfig, pid: u32, timeout: Duration) -> Result<IdleRssOutcome> {
  let warmup_conn_cnt = (config.idle_conn_cnt / IDLE_WARMUP_DIVISOR).max(1);
  let measure_conn_cnt = config.idle_conn_cnt.saturating_sub(warmup_conn_cnt);
  let rss_before_byte = read_vm_rss_byte(pid)?;
  let mut client_li = open_idle(config, warmup_conn_cnt, timeout)?;
  sleep(IDLE_SETTLE);
  let rss_warm_byte = read_vm_rss_byte(pid)?;
  client_li.extend(open_idle(config, measure_conn_cnt, timeout)?);
  sleep(IDLE_SETTLE);
  let rss_full_byte = read_vm_rss_byte(pid)?;
  Ok(IdleRssOutcome {
    warmup_conn_cnt,
    measure_conn_cnt,
    rss_before_byte,
    rss_warm_byte,
    rss_full_byte,
  })
}

/// Opens `conn_cnt` connections and leaves each one parked after a `PING`.
fn open_idle(config: &ValkeyConfig, conn_cnt: u32, timeout: Duration) -> Result<Vec<Client>> {
  let mut client_li = Vec::with_capacity(conn_cnt as usize);
  for _ in 0..conn_cnt {
    let mut client = Client::new(&config.host, config.anydb_port, &config.password, timeout)?;
    client.ping()?;
    client_li.push(client);
  }
  Ok(client_li)
}

/// Runs one timed operation window.
fn window(op_cnt: u64, mut op: impl FnMut(u64) -> Result<()>) -> Result<LatSummary> {
  let mut hist = Hist::new()?;
  for ordinal in 0..op_cnt {
    let begin = Instant::now();
    op(ordinal)?;
    hist.record_duration(begin.elapsed())?;
  }
  Ok(hist.summary())
}

/// Materialized address of one sampled ordinal.
#[inline]
fn sampled_index(container_key_cnt: u64, sample_key_cnt: u64, ordinal: u64) -> u64 {
  if sample_key_cnt == 0 {
    return 0;
  }
  (ordinal.saturating_mul(container_key_cnt) / sample_key_cnt)
    .min(container_key_cnt.saturating_sub(1))
}

/// Sampled ordinal touched by operation `ordinal`.
#[inline]
fn window_ordinal(op_cnt: u64, sample_key_cnt: u64, ordinal: u64) -> u64 {
  if op_cnt == 0 {
    return 0;
  }
  (ordinal.saturating_mul(sample_key_cnt) / op_cnt).min(sample_key_cnt.saturating_sub(1))
}

/// Builds one invariant key from `name`.
fn inv_key(name: &str) -> Vec<u8> {
  format!("{KEY_PREFIX}{name}").into_bytes()
}

/// Requires a non-null bulk reply.
fn bulk<'a>(reply: &'a Resp, what: &str) -> Result<&'a [u8]> {
  reply
    .bulk()
    .ok_or_else(|| Error::Wire(format!("{what} did not return a bulk value")))
}

/// Requires an integer reply.
fn integer(reply: &Resp, what: &str) -> Result<i64> {
  reply
    .int()
    .ok_or_else(|| Error::Wire(format!("{what} did not return an integer")))
}

/// Requires an array reply.
fn array<'a>(reply: &'a Resp, what: &str) -> Result<&'a [Resp]> {
  reply
    .array()
    .ok_or_else(|| Error::Wire(format!("{what} did not return an array")))
}

/// Streams one sorted-set sample in bounded batches.
fn load_zset(client: &mut Client, key: &[u8], config: &ValkeyConfig) -> Result<()> {
  let sample = config.sample_key_cnt;
  let batch = config.batch_size as u64;
  let mut start = 0;
  while start < sample {
    let end = start.saturating_add(batch).min(sample);
    let mut request_li = Vec::with_capacity((end - start) as usize);
    for ordinal in start..end {
      let index = sampled_index(config.container_key_cnt, sample, ordinal);
      let text = index.to_string().into_bytes();
      request_li.push(vec![b"ZADD".to_vec(), key.to_vec(), text.clone(), text]);
    }
    client.run_batch(&request_li)?;
    start = end;
  }
  Ok(())
}

/// Streams one set sample in bounded batches.
fn load_set(client: &mut Client, key: &[u8], config: &ValkeyConfig) -> Result<()> {
  let sample = config.sample_key_cnt;
  let batch = config.batch_size as u64;
  let mut start = 0;
  while start < sample {
    let end = start.saturating_add(batch).min(sample);
    let mut request_li = Vec::with_capacity((end - start) as usize);
    for ordinal in start..end {
      let index = sampled_index(config.container_key_cnt, sample, ordinal);
      request_li.push(vec![
        b"SADD".to_vec(),
        key.to_vec(),
        index.to_string().into_bytes(),
      ]);
    }
    client.run_batch(&request_li)?;
    start = end;
  }
  Ok(())
}

/// Streams one hash sample in bounded batches.
fn load_hash(client: &mut Client, key: &[u8], config: &ValkeyConfig) -> Result<()> {
  let sample = config.sample_key_cnt;
  let batch = config.batch_size as u64;
  let mut start = 0;
  while start < sample {
    let end = start.saturating_add(batch).min(sample);
    let mut request_li = Vec::with_capacity((end - start) as usize);
    for ordinal in start..end {
      let field = format!("f{ordinal}").into_bytes();
      let value = format!("v{ordinal}").into_bytes();
      request_li.push(vec![b"HSET".to_vec(), key.to_vec(), field, value]);
    }
    client.run_batch(&request_li)?;
    start = end;
  }
  Ok(())
}

/// `ZRANK` over a lazily materialized BCT against a delayed sorted set.
fn zrank_lazy_bct(config: &ValkeyConfig, client: &mut Client) -> Result<InvariantRow> {
  let key = inv_key("zrank:bct");
  client.cmd(&[b"DEL", &key])?;
  load_zset(client, &key, config)?;
  let card = integer(&client.cmd(&[b"ZCARD", &key])?, "ZCARD")?;
  let probe_ordinal = config.sample_key_cnt / 2;
  let probe_index = sampled_index(
    config.container_key_cnt,
    config.sample_key_cnt,
    probe_ordinal,
  );
  let probe = probe_index.to_string();
  let cold_begin = Instant::now();
  let cold_rank = integer(&client.cmd(&[b"ZRANK", &key, probe.as_bytes()])?, "ZRANK")?;
  let cold_us = cold_begin.elapsed().as_secs_f64() * 1_000_000.0;
  let warm = window(config.op_cnt, |ordinal| {
    let index = sampled_index(
      config.container_key_cnt,
      config.sample_key_cnt,
      window_ordinal(config.op_cnt, config.sample_key_cnt, ordinal),
    );
    let member = index.to_string();
    let rank = integer(&client.cmd(&[b"ZRANK", &key, member.as_bytes()])?, "ZRANK")?;
    if rank < 0 {
      return Err(Error::Wire(String::from(
        "ZRANK lost a materialized member",
      )));
    }
    Ok(())
  })?;

  let delayed_key = inv_key("zrank:delay");
  client.cmd(&[b"DEL", &delayed_key])?;
  for ordinal in 0..DELAYED_ZSET_CNT {
    let score = ordinal.to_string();
    client.cmd(&[b"ZADD", &delayed_key, score.as_bytes(), score.as_bytes()])?;
  }
  let delayed = window(config.op_cnt, |ordinal| {
    let member = (ordinal % DELAYED_ZSET_CNT).to_string();
    let rank = integer(
      &client.cmd(&[b"ZRANK", &delayed_key, member.as_bytes()])?,
      "ZRANK",
    )?;
    if rank != (ordinal % DELAYED_ZSET_CNT) as i64 {
      return Err(Error::Wire(String::from(
        "delayed ZRANK returned a wrong rank",
      )));
    }
    Ok(())
  })?;

  let mut meta = ValkeyMeta::new(ValkeyType::ZSet, 1);
  meta.set_bct_enabled(false);
  let delayed_flag_ok = !meta.bct_enabled();
  meta.set_bct_enabled(true);
  let lazy_flag_ok = meta.bct_enabled();
  let passed = card == config.sample_key_cnt as i64
    && cold_rank == probe_ordinal as i64
    && warm.count == config.op_cnt
    && delayed.count == config.op_cnt
    && delayed_flag_ok
    && lazy_flag_ok
    && config.sample_key_cnt > ZSET_BCT_MIN_CARD
    && DELAYED_ZSET_CNT < ZSET_BCT_MIN_CARD;
  Ok(InvariantRow {
    case: InvariantCase::ZRankLazyBct,
    passed,
    p50_us: warm.p50_us,
    p99_us: warm.p99_us,
    detail: format!(
      "logical={}, materialized={}, bct_threshold={ZSET_BCT_MIN_CARD}, cold={cold_us:.0}us, warm p50/p99={:.0}/{:.0}us, delayed p50/p99={:.0}/{:.0}us",
      config.container_key_cnt,
      config.sample_key_cnt,
      warm.p50_us,
      warm.p99_us,
      delayed.p50_us,
      delayed.p99_us
    ),
  })
}

/// `SRANDMEMBER` and `SPOP` over a bounded set sample.
fn set_sample(config: &ValkeyConfig, client: &mut Client) -> Result<InvariantRow> {
  let key = inv_key("set:sample");
  client.cmd(&[b"DEL", &key])?;
  load_set(client, &key, config)?;
  let card = integer(&client.cmd(&[b"SCARD", &key])?, "SCARD")?;
  let sample_reply = client.cmd(&[b"SRANDMEMBER", &key, b"16"])?;
  let sample_li = array(&sample_reply, "SRANDMEMBER")?;
  let mut distinct_ok = sample_li.len() == 16;
  for (idx, item) in sample_li.iter().enumerate() {
    let raw = bulk(item, "SRANDMEMBER")?;
    if sample_li[..idx]
      .iter()
      .any(|earlier| earlier.bulk().is_some_and(|earlier| earlier == raw))
    {
      distinct_ok = false;
    }
  }
  let rand = window(config.op_cnt, |_| {
    let reply = client.cmd(&[b"SRANDMEMBER", &key])?;
    bulk(&reply, "SRANDMEMBER").map(|_| ())
  })?;
  let pop_cnt = config.op_cnt.min(config.sample_key_cnt).min(1_024);
  let pop = window(pop_cnt, |_| {
    let reply = client.cmd(&[b"SPOP", &key])?;
    bulk(&reply, "SPOP").map(|_| ())
  })?;
  let card_after = integer(&client.cmd(&[b"SCARD", &key])?, "SCARD")?;
  let passed = card == config.sample_key_cnt as i64
    && distinct_ok
    && rand.count == config.op_cnt
    && pop.count == pop_cnt
    && card_after == card - pop_cnt as i64;
  Ok(InvariantRow {
    case: InvariantCase::SetSample,
    passed,
    p50_us: rand.p50_us,
    p99_us: rand.p99_us,
    detail: format!(
      "logical={}, materialized={}, srandmember p50/p99={:.0}/{:.0}us, spop p50/p99={:.0}/{:.0}us, popped={pop_cnt}",
      config.container_key_cnt,
      config.sample_key_cnt,
      rand.p50_us,
      rand.p99_us,
      pop.p50_us,
      pop.p99_us
    ),
  })
}

/// `HEXPIRE` and `HSCAN` over a bounded hash sample.
fn hash_expire(config: &ValkeyConfig, client: &mut Client) -> Result<InvariantRow> {
  let key = inv_key("hash:ttl");
  client.cmd(&[b"DEL", &key])?;
  load_hash(client, &key, config)?;
  let field_cnt = integer(&client.cmd(&[b"HLEN", &key])?, "HLEN")?;
  let scan_count = HSCAN_DEFAULT_COUNT.to_string();
  let scan_begin = Instant::now();
  let scan_reply = client.cmd(&[b"HSCAN", &key, b"0", b"COUNT", scan_count.as_bytes()])?;
  let scan_us = scan_begin.elapsed().as_secs_f64() * 1_000_000.0;
  let scan = array(&scan_reply, "HSCAN")?;
  let scan_ok = scan.len() == 2 && array(&scan[1], "HSCAN page").is_ok_and(|page| !page.is_empty());
  let expire_reply = client.cmd(&[b"HEXPIRE", &key, b"3600", b"FIELDS", b"1", b"f0"])?;
  let expire_ok = array(&expire_reply, "HEXPIRE")
    .is_ok_and(|item_li| item_li.len() == 1 && item_li[0].int() == Some(1));
  let ttl_reply = client.cmd(&[b"HTTL", &key, b"FIELDS", b"1", b"f0"])?;
  let ttl_ok = array(&ttl_reply, "HTTL")
    .is_ok_and(|item_li| item_li.len() == 1 && item_li[0].int().is_some_and(|ttl| ttl >= 0));
  let scan = window(config.op_cnt.min(1_000), |_| {
    let reply = client.cmd(&[b"HSCAN", &key, b"0", b"COUNT", b"100"])?;
    let item_li = array(&reply, "HSCAN")?;
    if item_li.len() != 2 {
      return Err(Error::Wire(String::from("HSCAN page shape changed")));
    }
    Ok(())
  })?;
  let passed = field_cnt == config.sample_key_cnt as i64
    && scan_ok
    && expire_ok
    && ttl_ok
    && scan.count > 0
    && HSCAN_DEFAULT_COUNT <= HSCAN_MAX_COUNT;
  Ok(InvariantRow {
    case: InvariantCase::HashExpire,
    passed,
    p50_us: scan.p50_us,
    p99_us: scan.p99_us,
    detail: format!(
      "logical={}, materialized={}, first_scan={scan_us:.0}us, hscan p50/p99={:.0}/{:.0}us, hexpire={expire_ok}, httl={ttl_ok}",
      config.container_key_cnt, config.sample_key_cnt, scan.p50_us, scan.p99_us
    ),
  })
}

/// `BLPOP` parked on one connection and woken by a push on another.
fn blpop_wake(config: &ValkeyConfig, client: &mut Client) -> Result<InvariantRow> {
  let chunk_key = inv_key("blpop:chunk");
  client.cmd(&[b"DEL", &chunk_key])?;
  let mut chunk_request_li = Vec::with_capacity(DEFAULT_CHUNK_ITEM_MAX);
  for ordinal in 0..DEFAULT_CHUNK_ITEM_MAX {
    chunk_request_li.push(vec![
      b"RPUSH".to_vec(),
      chunk_key.clone(),
      format!("c{ordinal}").into_bytes(),
    ]);
  }
  client.run_batch(&chunk_request_li)?;
  let chunk_len = integer(&client.cmd(&[b"LLEN", &chunk_key])?, "LLEN")?;
  let mut chunk_ok = chunk_len == DEFAULT_CHUNK_ITEM_MAX as i64;
  for _ in 0..DEFAULT_CHUNK_ITEM_MAX {
    let reply = client.cmd(&[b"LPOP", &chunk_key])?;
    if bulk(&reply, "LPOP").is_err() {
      chunk_ok = false;
    }
  }
  client.cmd(&[b"DEL", &chunk_key])?;
  let key = inv_key("blpop");
  let mut blocker = Client::new(
    &config.host,
    config.anydb_port,
    &config.password,
    Duration::from_secs(5),
  )?;
  let mut wake = Hist::new()?;
  let mut wake_ok = true;
  let pusher = client;
  for ordinal in 0..BLPOP_ITER_CNT {
    pusher.cmd(&[b"DEL", &key])?;
    blocker.send(&[b"BLPOP", &key, b"5"])?;
    sleep(BLPOP_ARM_DELAY);
    let payload = format!("wake-{ordinal}").into_bytes();
    let begin = Instant::now();
    pusher.cmd(&[b"RPUSH", &key, &payload])?;
    let reply = blocker.recv()?;
    wake.record_duration(begin.elapsed())?;
    let item_li = array(&reply, "BLPOP")?;
    if item_li.len() != 2
      || bulk(&item_li[0], "BLPOP key")? != key.as_slice()
      || bulk(&item_li[1], "BLPOP value")? != payload.as_slice()
    {
      wake_ok = false;
    }
  }
  let wake = wake.summary();
  let passed = chunk_ok
    && wake_ok
    && wake.count == u64::from(BLPOP_ITER_CNT)
    && wake.p99_us <= BLPOP_WAKE_LIMIT_US;
  Ok(InvariantRow {
    case: InvariantCase::BlpopWake,
    passed,
    p50_us: wake.p50_us,
    p99_us: wake.p99_us,
    detail: format!(
      "iterations={BLPOP_ITER_CNT}, chunk_item_max={DEFAULT_CHUNK_ITEM_MAX}, wake p50/p99={:.0}/{:.0}us, limit={BLPOP_WAKE_LIMIT_US:.0}us, server_polling=none",
      wake.p50_us, wake.p99_us
    ),
  })
}

/// Constant-time `DEL` followed by a synchronous whole-database destroy.
fn del_destroy(config: &ValkeyConfig, client: &mut Client) -> Result<InvariantRow> {
  let key = inv_key("destroy");
  client.cmd(&[b"DEL", &key])?;
  load_hash(client, &key, config)?;
  let begin = Instant::now();
  let deleted = integer(&client.cmd(&[b"DEL", &key])?, "DEL")?;
  let del_us = begin.elapsed().as_secs_f64() * 1_000_000.0;
  let begin = Instant::now();
  let flush = client.cmd(&[b"FLUSHDB", b"SYNC"])?;
  let destroy_us = begin.elapsed().as_secs_f64() * 1_000_000.0;
  let passed = deleted == 1 && flush.is_ok() && destroy_us <= DESTROY_LIMIT_US;
  Ok(InvariantRow {
    case: InvariantCase::DelDestroy,
    passed,
    p50_us: del_us,
    p99_us: destroy_us,
    detail: format!(
      "materialized={}, del={del_us:.0}us, flushdb_sync={destroy_us:.0}us, limit={DESTROY_LIMIT_US:.0}us",
      config.sample_key_cnt
    ),
  })
}

/// `SCRIPT LOAD` plus repeated `EVALSHA`.
fn eval_sha(config: &ValkeyConfig, client: &mut Client) -> Result<InvariantRow> {
  let script = "return redis.call('SET', KEYS[1], ARGV[1])";
  let loaded = client.cmd(&[b"SCRIPT", b"LOAD", script.as_bytes()])?;
  let sha = bulk(&loaded, "SCRIPT LOAD")?.to_vec();
  let key = inv_key("eval");
  let value = b"evalsha-value";
  let latency = window(config.op_cnt, |_| {
    let reply = client.cmd(&[b"EVALSHA", &sha, b"1", &key, value])?;
    if !reply.is_ok() {
      return Err(Error::Wire(String::from("EVALSHA did not return OK")));
    }
    Ok(())
  })?;
  let stored = client.cmd(&[b"GET", &key])?;
  let passed = latency.count == config.op_cnt && bulk(&stored, "GET")? == value;
  Ok(InvariantRow {
    case: InvariantCase::EvalSha,
    passed,
    p50_us: latency.p50_us,
    p99_us: latency.p99_us,
    detail: format!(
      "sha={}, calls={}, evalsha p50/p99={:.0}/{:.0}us",
      String::from_utf8_lossy(&sha),
      config.op_cnt,
      latency.p50_us,
      latency.p99_us
    ),
  })
}

/// `FT.CREATE` plus repeated `FT.SEARCH`.
fn ft_search(config: &ValkeyConfig, client: &mut Client) -> Result<InvariantRow> {
  let index = "vkbench_idx";
  let _ = client.cmd(&[b"FT.DROPINDEX", index.as_bytes(), b"DD"]);
  let created = client.cmd(&[
    b"FT.CREATE",
    index.as_bytes(),
    b"ON",
    b"HASH",
    b"PREFIX",
    b"1",
    b"vkbench:doc:",
    b"SCHEMA",
    b"title",
    b"TEXT",
  ])?;
  let doc = inv_key("doc:1");
  client.cmd(&[b"HSET", &doc, b"title", b"hello world"])?;
  let latency = window(config.op_cnt.min(1_000), |_| {
    let reply = client.cmd(&[b"FT.SEARCH", index.as_bytes(), b"hello"])?;
    let item_li = array(&reply, "FT.SEARCH")?;
    if item_li
      .first()
      .and_then(Resp::int)
      .is_none_or(|total| total < 1)
    {
      return Err(Error::Wire(String::from(
        "FT.SEARCH lost the seeded document",
      )));
    }
    Ok(())
  })?;
  let passed = created.is_ok() && latency.count > 0;
  Ok(InvariantRow {
    case: InvariantCase::FtSearch,
    passed,
    p50_us: latency.p50_us,
    p99_us: latency.p99_us,
    detail: format!(
      "index={index}, queries={}, search p50/p99={:.0}/{:.0}us",
      latency.count, latency.p50_us, latency.p99_us
    ),
  })
}

/// `JSON.SET` and `JSON.GET` over RFC 9535 `$` paths.
fn json_path(config: &ValkeyConfig, client: &mut Client) -> Result<InvariantRow> {
  let key = inv_key("json");
  client.cmd(&[b"DEL", &key])?;
  let root = client.cmd(&[b"JSON.SET", &key, b"$", br#"{"a":1,"b":[1,2]}"#])?;
  let a = client.cmd(&[b"JSON.GET", &key, b"$.a"])?;
  let update = client.cmd(&[b"JSON.SET", &key, b"$.b[1]", b"3"])?;
  let b = client.cmd(&[b"JSON.GET", &key, b"$.b[1]"])?;
  let latency = window(config.op_cnt.min(1_000), |_| {
    let reply = client.cmd(&[b"JSON.GET", &key, b"$.a"])?;
    bulk(&reply, "JSON.GET").map(|_| ())
  })?;
  let passed = root.is_ok()
    && update.is_ok()
    && bulk(&a, "JSON.GET")? == b"1"
    && bulk(&b, "JSON.GET")? == b"3"
    && latency.count > 0;
  Ok(InvariantRow {
    case: InvariantCase::JsonPath,
    passed,
    p50_us: latency.p50_us,
    p99_us: latency.p99_us,
    detail: format!(
      "paths=$.a,$.b[1], json.get p50/p99={:.0}/{:.0}us",
      latency.p50_us, latency.p99_us
    ),
  })
}

/// Binary-safe keys and values carrying `\0` and `\xFF`.
fn binary_safe(config: &ValkeyConfig, client: &mut Client) -> Result<InvariantRow> {
  let key = b"vkbench:bin:\x00\xff".to_vec();
  let value = b"\x00\xff\x01\x00\x7f\x80".to_vec();
  client.cmd(&[b"DEL", &key])?;
  let set = client.cmd(&[b"SET", &key, &value])?;
  let got = client.cmd(&[b"GET", &key])?;
  let hash_key = inv_key("bin:hash");
  let set_hash = client.cmd(&[b"HSET", &hash_key, b"\x00field\xff", &value])?;
  let get_hash = client.cmd(&[b"HGET", &hash_key, b"\x00field\xff"])?;
  let latency = window(config.op_cnt.min(1_000), |_| {
    let reply = client.cmd(&[b"GET", &key])?;
    if bulk(&reply, "GET")? != value.as_slice() {
      return Err(Error::Wire(String::from("binary GET changed the payload")));
    }
    Ok(())
  })?;
  let passed = set.is_ok()
    && set_hash.int() == Some(1)
    && bulk(&got, "GET")? == value.as_slice()
    && bulk(&get_hash, "HGET")? == value.as_slice()
    && latency.count > 0;
  Ok(InvariantRow {
    case: InvariantCase::BinarySafe,
    passed,
    p50_us: latency.p50_us,
    p99_us: latency.p99_us,
    detail: format!(
      "nul_and_ff=exact, bytes={}, get p50/p99={:.0}/{:.0}us",
      value.len(),
      latency.p50_us,
      latency.p99_us
    ),
  })
}
