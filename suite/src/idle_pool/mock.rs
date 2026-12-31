//! Mock UDS driver and paged deep-sleep overlay pipeline for idle-pool benchmarks.

use core::hint::black_box;
use std::time::{Duration, Instant};

use anydb_base::now_ms;
use anydb_spi_net::{DehydratedOverlay, IdleSessionSpi};
use hio::{
  buf::{PageArena, page_byte},
  idle::IdleKey,
  r#trait::DriverCfg,
};
use hio_mock::MockDriver;
use hio_net::NetCore;
use hio_tcp::{TcpStream as MockTcpStream, idle::IdleTcpSet};

use super::{
  BenchSession, DEEP_SAMPLE_CNT, DEFAULT_CONNECT_BATCH, PoolOut, phase_counts, rss_byte,
};
use crate::{
  error::{Error, Result},
  hist::Hist,
};

const OVERLAY_BYTE: usize = 64;

struct DeepOverlay {
  page: PageArena,
  len: usize,
}

impl DeepOverlay {
  fn from_overlay(overlay: &DehydratedOverlay) -> Result<Self> {
    let len = overlay.payload.len();
    let Some(used) = len.checked_add(page_byte()) else {
      return Err(Error::Idle(String::from(
        "idle overlay exceeds address space",
      )));
    };
    let mut page =
      PageArena::try_new(used).map_err(|err| Error::Idle(format!("idle page arena: {err:?}")))?;
    if len > 0 {
      page.as_mut_slice()[..len].copy_from_slice(&overlay.payload);
    }
    let tail = len.next_multiple_of(page_byte());
    page
      .discard_range(tail, page.len().saturating_sub(tail))
      .map_err(|err| Error::Idle(format!("idle page discard: {err:?}")))?;
    Ok(Self { page, len })
  }

  fn into_overlay(self) -> DehydratedOverlay {
    let used = self.len.min(self.page.len());
    DehydratedOverlay {
      payload: self.page.as_slice()[..used].to_vec().into_boxed_slice(),
    }
  }
}

enum OverlayState {
  None,
  Hot(Box<DehydratedOverlay>),
  Deep(Box<DeepOverlay>),
}

impl OverlayState {
  fn into_overlay(self) -> Option<DehydratedOverlay> {
    match self {
      Self::None => None,
      Self::Hot(overlay) => Some(*overlay),
      Self::Deep(deep) => Some(deep.into_overlay()),
    }
  }
}

struct BenchSlot {
  session: BenchSession,
  overlay: OverlayState,
  deep_at_ms: u64,
}

impl BenchSlot {
  fn new(mut session: BenchSession, deep_at_ms: u64) -> Self {
    let overlay = session
      .dehydrate_overlay()
      .map_or(OverlayState::None, |overlay| {
        OverlayState::Hot(Box::new(overlay))
      });
    Self {
      session,
      overlay,
      deep_at_ms,
    }
  }

  fn deep_sleep_if_due(&mut self, now_ms: u64) -> Result<()> {
    if self.deep_at_ms == 0 || self.deep_at_ms > now_ms {
      return Ok(());
    }
    let OverlayState::Hot(overlay) = &self.overlay else {
      return Ok(());
    };
    self.overlay = OverlayState::Deep(Box::new(DeepOverlay::from_overlay(overlay)?));
    Ok(())
  }
}

fn mock_unpark_key(
  set: &mut IdleTcpSet<MockDriver, BenchSlot>,
  key: IdleKey,
  restored: &mut usize,
) -> Result<Duration> {
  let begin = Instant::now();
  let (stream, slot) = set.unpark_with(key)?;
  let BenchSlot {
    mut session,
    overlay,
    ..
  } = slot;
  if let Some(overlay) = overlay.into_overlay() {
    session
      .rehydrate_overlay(&overlay.payload)
      .map_err(|err| Error::Idle(format!("idle rehydrate: {err:?}")))?;
  }
  *restored = restored.saturating_add(session.rehydrated_byte);
  let elapsed = begin.elapsed();
  drop(stream);
  Ok(elapsed)
}

pub(crate) fn run_mock(conn_cnt: usize) -> Result<PoolOut> {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new())?;
  let core = NetCore::new(driver);
  let mut set = IdleTcpSet::<MockDriver, BenchSlot>::new(core.clone())?;
  let now = now_ms().max(1_000);
  let mut peer_li = Vec::with_capacity(conn_cnt);
  let mut key_li = Vec::with_capacity(conn_cnt);
  let mut park_hist = Hist::new()?;
  let mut wake_h = Hist::new()?;
  let rss_base_byte = rss_byte();
  for index in 0..conn_cnt {
    let (sock, peer) = core.driver().uds_pair()?;
    peer_li.push(peer);
    let deep_at_ms = if index < DEEP_SAMPLE_CNT { now } else { 0 };
    let slot = BenchSlot::new(BenchSession::new(OVERLAY_BYTE), deep_at_ms);
    let stream = MockTcpStream::from_raw_sock(core.clone(), sock);
    let begin = Instant::now();
    let key = set
      .park_with(stream, slot)
      .map_err(|(_stream, _slot, err)| Error::Idle(format!("idle park: {err:?}")))?;
    park_hist.record_duration(begin.elapsed())?;
    key_li.push(key);
  }
  let parked_cnt = set.len();
  let slot_page_cnt = set.page_cnt();
  let rss_hot_byte = rss_byte();
  for &key in &key_li {
    if let Some(slot) = set.get_mut(key) {
      slot.deep_sleep_if_due(now + 1)?;
    }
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
    wake_mock_slice(
      &mut set,
      &geo_keys[pos..end],
      &mut restored,
      &mut wake_h,
      &mut geo_h,
    )?;
    pos = end;
    wave = wave.saturating_mul(2);
  }
  for chunk in uniform_keys.chunks(DEFAULT_CONNECT_BATCH) {
    wake_mock_slice(&mut set, chunk, &mut restored, &mut wake_h, &mut uniform_h)?;
  }
  wake_mock_slice(&mut set, conc_keys, &mut restored, &mut wake_h, &mut conc_h)?;
  black_box(restored);
  let rss_wake_byte = rss_byte();
  let empty = set.is_empty();
  let begin = Instant::now();
  let reclaimed_page_cnt = set.reclaim_idle();
  let reclaim = begin.elapsed();
  let rss_after_byte = rss_byte();
  let probe_cnt = conn_cnt.min(16);
  let mut probe_key_li = Vec::with_capacity(probe_cnt);
  for _ in 0..probe_cnt {
    let (sock, _peer) = core.driver().uds_pair()?;
    let slot = BenchSlot::new(BenchSession::new(OVERLAY_BYTE), 0);
    let stream = MockTcpStream::from_raw_sock(core.clone(), sock);
    let parked = set.park_with(stream, slot);
    let key = parked.map_err(|(_, _, err)| Error::Idle(format!("probe park: {err:?}")))?;
    probe_key_li.push(key);
  }
  let disconnect_closed_cnt = probe_key_li
    .iter()
    .filter(|&&k| set.close(k).is_some())
    .count();
  if !set.is_empty() {
    return Err(Error::Idle(String::from(
      "mock disconnect probe left parked slots",
    )));
  }
  let disconnect_reclaimed_page_cnt = set.reclaim_idle();
  drop(peer_li);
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

fn wake_mock_slice(
  set: &mut IdleTcpSet<MockDriver, BenchSlot>,
  keys: &[IdleKey],
  restored: &mut usize,
  wake_h: &mut Hist,
  phase_h: &mut Hist,
) -> Result<()> {
  for &key in keys {
    let elapsed = mock_unpark_key(set, key, restored)?;
    wake_h.record_duration(elapsed)?;
    phase_h.record_duration(elapsed)?;
  }
  Ok(())
}
