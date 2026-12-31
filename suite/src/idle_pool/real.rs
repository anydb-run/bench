//! Real loopback TCP idle-connection pool driver.

use core::hint::black_box;
#[cfg(target_os = "linux")]
use std::fs;
use std::{
  net::SocketAddr,
  time::{Duration, Instant},
};

use anydb_net::{IdleConnPool, IdleParkReq, IdleTake, IdleTls};
use hio::{
  PlatDriver, RuntimeBuilder, current_net_core,
  idle::{IdleEvent, IdleKey},
  sync::AbortSource,
  tcp::{TcpListener, TcpStream},
  time::sleep,
  try_join, yield_now,
};
use hio_net::NetCore;

use super::{
  BenchSession, DEEP_SAMPLE_CNT, PoolOut, RealPoolCfg, phase_counts, preflight_port_pool, rss_byte,
};
use crate::{
  error::{Error, Result},
  hist::Hist,
};

const REAL_OVERLAY_BYTE: usize = 512;
#[cfg(target_os = "linux")]
const PROC_LIMITS_PATH: &str = "/proc/self/limits";

pub(crate) fn run_real(conn_cnt: usize) -> Result<PoolOut> {
  run_real_mode(conn_cnt, true)
}

pub(crate) fn run_real_no_reclaim(conn_cnt: usize) -> Result<PoolOut> {
  run_real_mode(conn_cnt, false)
}

fn preflight_real_sockets(conn_cnt: usize, listener_cnt: usize) -> Result<()> {
  #[cfg(target_os = "linux")]
  {
    let needed = conn_cnt.saturating_mul(2);
    let needed = needed.saturating_add(listener_cnt).saturating_add(64);
    let Ok(raw) = fs::read_to_string(PROC_LIMITS_PATH) else {
      return Ok(());
    };
    let soft_str = raw.lines().find_map(|line| {
      let rest = line.strip_prefix("Max open files")?;
      rest.split_whitespace().next()
    });
    let Some(soft_str) = soft_str else {
      return Ok(());
    };
    if soft_str == "unlimited" {
      return Ok(());
    }
    if let Ok(soft) = soft_str.parse::<usize>()
      && soft < needed
    {
      let msg = format!("RLIMIT_NOFILE {soft} < {needed} FDs for {conn_cnt} conns");
      return Err(Error::Idle(msg));
    }
    Ok(())
  }
  #[cfg(not(target_os = "linux"))]
  {
    let _ = (conn_cnt, listener_cnt);
    Ok(())
  }
}

fn run_real_mode(conn_cnt: usize, with_reclaim: bool) -> Result<PoolOut> {
  let rt = RuntimeBuilder::new().build()?;
  rt.block_on(Box::pin(real_body(conn_cnt, with_reclaim)))
}

async fn connect_park_pair(
  core: &NetCore<PlatDriver>,
  listener: &TcpListener,
  addr: SocketAddr,
  id: u64,
  pool: &mut IdleConnPool<BenchSession>,
  abort: &AbortSource,
) -> Result<(TcpStream, IdleKey, Duration)> {
  let (client, (server, _peer)) =
    try_join(TcpStream::connect(core.clone(), addr), listener.accept()).await?;
  let deep_delay_ms = if id <= DEEP_SAMPLE_CNT as u64 { 1 } else { 0 };
  let begin = Instant::now();
  let key = pool
    .park_keyed(
      id,
      IdleParkReq {
        io: server,
        tls: IdleTls::Plain,
        abort: abort.token(),
        session: BenchSession::new(REAL_OVERLAY_BYTE),
        idle_timeout_ms: 0,
        deep_delay_ms,
        tenant_id: None,
        deadline_ms: None,
      },
    )
    .map_err(|err| Error::Idle(format!("idle park: {err:?}")))?;
  Ok((client, key, begin.elapsed()))
}

fn wake_parked_key(
  pool: &mut IdleConnPool<BenchSession>,
  key: IdleKey,
  restored: &mut usize,
) -> Result<Duration> {
  let begin = Instant::now();
  let outcome = pool.resume_event(IdleEvent { key, hup: false });
  let elapsed = begin.elapsed();
  if let Some(err) = outcome.err {
    return Err(Error::Idle(format!("idle resume: {err:?}")));
  }
  match outcome.take {
    Some(IdleTake::Resumed(conn)) => Ok({
      *restored = restored.saturating_add(conn.session.rehydrated_byte);
      elapsed
    }),
    Some(IdleTake::Closed(id)) => Err(Error::Idle(format!("idle closed {id}"))),
    None => Err(Error::Idle(String::from(
      "idle resume produced no connection",
    ))),
  }
}

fn reclaim_pages(pool: &mut IdleConnPool<BenchSession>, with_reclaim: bool) -> (usize, Duration) {
  if !with_reclaim {
    return (0, Duration::ZERO);
  }
  let before = pool.slot_page_cnt();
  let begin = Instant::now();
  let _ = pool.reclaim_idle();
  (before.saturating_sub(pool.slot_page_cnt()), begin.elapsed())
}

pub async fn real_body(conn_cnt: usize, with_reclaim: bool) -> Result<PoolOut> {
  let cfg = RealPoolCfg::from_env(conn_cnt)?;
  preflight_real_sockets(conn_cnt, cfg.listener_cnt)?;
  preflight_port_pool(&cfg)?;
  let core = current_net_core();
  let mut listener_li = Vec::with_capacity(cfg.listener_cnt);
  let mut addr_li = Vec::with_capacity(cfg.listener_cnt);
  for idx in 0..cfg.listener_cnt {
    let bind_ip = cfg.bind_ips[idx % cfg.bind_ips.len()];
    let listener = TcpListener::bind(core.clone(), (bind_ip, 0))
      .map_err(|err| Error::Idle(format!("idle listener bind {bind_ip}: {err:?}")))?;
    let addr = listener.local_addr()?;
    listener_li.push(listener);
    addr_li.push(addr);
  }
  let mut pool = IdleConnPool::<BenchSession>::new(64)
    .map_err(|err| Error::Idle(format!("idle pool: {err:?}")))?;
  let abort = AbortSource::new();
  let mut client_li = Vec::with_capacity(conn_cnt);
  let mut key_li = Vec::with_capacity(conn_cnt);
  let mut park_hist = Hist::new()?;
  let mut wake_h = Hist::new()?;
  let rss_base_byte = rss_byte();
  for index in 0..conn_cnt {
    let slot_idx = index % listener_li.len();
    let (client, key, park) = connect_park_pair(
      &core,
      &listener_li[slot_idx],
      addr_li[slot_idx],
      index as u64 + 1,
      &mut pool,
      &abort,
    )
    .await?;
    client_li.push(client);
    key_li.push(key);
    park_hist.record_duration(park)?;
    if (index + 1).is_multiple_of(cfg.batch_size) {
      yield_now().await;
    }
  }
  let parked_cnt = pool.len();
  let slot_page_cnt = pool.slot_page_cnt();
  let rss_hot_byte = rss_byte();
  sleep(Duration::from_millis(2)).await;
  let sweep = pool.sweep();
  if let Some(err) = sweep.first_err {
    return Err(Error::Idle(format!("idle sweep: {err:?}")));
  }
  if sweep.resumed_len() > 0 {
    return Err(Error::Idle(format!(
      "idle sweep resumed {}",
      sweep.resumed_len()
    )));
  }
  let rss_deep_byte = rss_byte();
  let mut restored = 0_usize;
  let mut geo_h = Hist::new()?;
  let mut uniform_h = Hist::new()?;
  let mut conc_h = Hist::new()?;
  let (geo_cnt, uniform_cnt) = phase_counts(conn_cnt);
  let (geo_keys, rest) = key_li.split_at(geo_cnt);
  let (uniform_keys, conc_keys) = rest.split_at(uniform_cnt);
  let mut pos = 0_usize;
  let mut wave = 1_usize;
  while pos < geo_keys.len() {
    let end = (pos + wave).min(geo_keys.len());
    wake_real_slice(
      &mut pool,
      &geo_keys[pos..end],
      &mut restored,
      &mut wake_h,
      &mut geo_h,
    )?;
    pos = end;
    wave = wave.saturating_mul(2);
    yield_now().await;
  }
  let stride = cfg.listener_cnt.max(1).min(uniform_keys.len().max(1));
  let order_li: Vec<IdleKey> = (0..stride)
    .flat_map(|offset| uniform_keys[offset..].iter().step_by(stride))
    .copied()
    .collect();
  for chunk in order_li.chunks(cfg.batch_size) {
    wake_real_slice(&mut pool, chunk, &mut restored, &mut wake_h, &mut uniform_h)?;
    yield_now().await;
  }
  wake_real_slice(
    &mut pool,
    conc_keys,
    &mut restored,
    &mut wake_h,
    &mut conc_h,
  )?;
  if !conc_keys.is_empty() {
    yield_now().await;
  }
  black_box(restored);
  let rss_wake_byte = rss_byte();
  let empty = pool.is_empty();
  let (reclaimed_page_cnt, reclaim) = reclaim_pages(&mut pool, with_reclaim);
  drop(client_li);
  yield_now().await;
  let rss_after_byte = rss_byte();
  let probe_cnt = conn_cnt.min(16);
  let mut probe_client_li = Vec::with_capacity(probe_cnt);
  let mut probe_key_li = Vec::with_capacity(probe_cnt);
  for probe_idx in 0..probe_cnt {
    let slot_idx = probe_idx % listener_li.len();
    let (client, key, _park) = connect_park_pair(
      &core,
      &listener_li[slot_idx],
      addr_li[slot_idx],
      conn_cnt as u64 + probe_idx as u64 + 1,
      &mut pool,
      &abort,
    )
    .await?;
    probe_client_li.push(client);
    probe_key_li.push(key);
  }
  drop(probe_client_li);
  yield_now().await;
  let mut disconnect_closed_cnt = 0_usize;
  for &key in &probe_key_li {
    let outcome = pool.resume_event(IdleEvent { key, hup: true });
    if let Some(err) = outcome.err {
      return Err(Error::Idle(format!("idle disconnect probe: {err:?}")));
    }
    match outcome.take {
      Some(IdleTake::Closed(_)) => disconnect_closed_cnt += 1,
      _ => return Err(Error::Idle(String::from("disconnect probe not Closed"))),
    }
  }
  if !pool.is_empty() {
    return Err(Error::Idle(String::from(
      "idle disconnect probe left parked slots",
    )));
  }
  let disconnect_reclaimed_page_cnt = reclaim_pages(&mut pool, with_reclaim).0;
  Ok(PoolOut {
    parked_cnt,
    page_cnt: slot_page_cnt,
    park: park_hist.summary(),
    wake: wake_h.summary(),
    geo_wake: geo_h.summary(),
    uniform_burst: uniform_h.summary(),
    concentrated_burst: conc_h.summary(),
    disconnect_closed_cnt,
    disconnect_reclaimed_page_cnt,
    reclaimed_page_cnt,
    reclaim,
    empty,
    rss_base_byte,
    rss_hot_byte,
    rss_deep_byte,
    rss_wake_byte,
    rss_after_byte,
  })
}

fn wake_real_slice(
  pool: &mut IdleConnPool<BenchSession>,
  keys: &[IdleKey],
  restored: &mut usize,
  wake_h: &mut Hist,
  phase_h: &mut Hist,
) -> Result<()> {
  for &key in keys {
    let elapsed = wake_parked_key(pool, key, restored)?;
    wake_h.record_duration(elapsed)?;
    phase_h.record_duration(elapsed)?;
  }
  Ok(())
}
