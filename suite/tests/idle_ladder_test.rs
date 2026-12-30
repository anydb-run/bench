//! Idle ladder preflight, real loopback smoke, and metric helper checks.
//!
//! These tests live in their own integration binary so process-wide RSS tests
//! in sibling targets never share a process with a real loopback connection.

use core::result::Result as CoreResult;
use std::{
  net::{IpAddr, Ipv4Addr, TcpListener as StdTcpListener},
  time::Duration,
};

use anydb_bench::{
  BenchReport, Error, Result,
  hist::LatSummary,
  idle,
  idle_pool::{self, RealPoolCfg},
  idle_remote::{self, RemoteIdleCfg, RemoteIdleOut},
};
use anydb_pg_proto::{AuthKind, BeMessage, FeMessage, FeStartupPacket, TransactionStatus};
use hio::{
  RuntimeBuilder,
  buf::{ReadRentExt, WriteRentExt},
  current_net_core, spawn_blocking, spawn_local,
  tcp::{TcpListener, TcpStream},
};

fn cfg_with(conn_cnt: usize, listener_cnt: usize, bind_ips: Vec<IpAddr>) -> RealPoolCfg {
  RealPoolCfg {
    conn_cnt,
    listener_cnt,
    batch_size: idle_pool::DEFAULT_CONNECT_BATCH,
    bind_ips,
    ephemeral_port_span: idle_pool::DEFAULT_EPHEMERAL_PORT_SPAN,
  }
}

#[test]
fn real_ladder_steps_plan_inside_preflight() -> Result<()> {
  assert_eq!(idle_pool::REAL_LADDER_STEPS, [1, 20_000, 20_001, 1_000_000]);
  for conn_cnt in idle_pool::REAL_LADDER_STEPS {
    if conn_cnt > idle_pool::DEFAULT_REAL_POOL_LIMIT && !cfg!(target_os = "linux") {
      continue;
    }
    let cfg = RealPoolCfg::from_env(conn_cnt)?;
    assert!(cfg.conn_cnt == conn_cnt && cfg.listener_cnt >= 2);
    assert_eq!(cfg.batch_size, idle_pool::DEFAULT_CONNECT_BATCH);
    idle_pool::preflight_port_pool(&cfg)?;
  }
  assert!(RealPoolCfg::from_env(0).is_err());
  Ok(())
}

#[test]
fn preflight_rejects_insufficient_real_port_pool() {
  let one_ip = vec![IpAddr::V4(Ipv4Addr::LOCALHOST)];
  let mut listener_cfg = cfg_with(20_001, 2, one_ip.clone());
  listener_cfg.ephemeral_port_span = 10_000;
  assert!(idle_pool::preflight_port_pool(&listener_cfg).is_err());
  let no_ip_spread = cfg_with(1_000_000, 40, one_ip);
  let err = idle_pool::preflight_port_pool(&no_ip_spread).expect_err("one IP cannot cover 1M");
  assert!(err.to_string().contains("insufficient real port pool"));
  assert!(idle_pool::preflight_port_pool(&cfg_with(1_000_000, 0, Vec::new())).is_err());
}

#[test]
fn one_connection_real_loopback_releases_disconnect_slot() -> Result<()> {
  let rt = RuntimeBuilder::new().build()?;
  let out = rt.block_on(Box::pin(idle_pool::real_body(1, true)))?;
  assert_eq!((out.parked_cnt, out.wake.count), (1, 1));
  assert!(out.disconnect_closed_cnt >= 1);
  Ok(())
}

#[test]
fn invalid_real_pool_limit_fails_closed() -> Result<()> {
  assert!(matches!(
    idle_pool::parse_pool_limit_raw(Some("nope")),
    Err(Error::Idle(_))
  ));
  assert!(matches!(
    idle_pool::parse_pool_limit_raw(Some("0")),
    Err(Error::Idle(_))
  ));
  assert_eq!(idle_pool::parse_pool_limit_raw(Some("42"))?, 42);
  assert_eq!(
    idle_pool::parse_pool_limit_raw(None)?,
    idle_pool::DEFAULT_REAL_POOL_LIMIT
  );
  assert_eq!(idle_pool::REAL_LADDER_STEPS, [1, 20_000, 20_001, 1_000_000]);
  Ok(())
}

#[test]
fn metric_helpers_push_expected_rows() {
  let mut report = BenchReport::new("idle helpers", "test", false);
  let summary = LatSummary {
    count: 1,
    mean_us: 2.0,
    p50_us: 1.0,
    p95_us: 2.0,
    p99_us: 3.0,
    max_us: 3.0,
  };
  idle::push_lat_pair(&mut report, "x_p50", "x_p99", summary, "sample");
  idle::push_rss_metric(&mut report, "rss_x", Some(4.0), "B", "sample");
  idle::push_rss_metric(&mut report, "rss_y", None, "B", "sample");
  assert_eq!(report.row_li.len(), 4);
  assert_eq!(report.row_li[0].metric, "x_p50");
  assert_eq!(report.row_li[1].value, 3.0);
  assert_eq!(report.row_li[2].value, 4.0);
  assert!(report.row_li[3].value.is_nan());
}

#[test]
fn remote_target_parsing_and_preflight_checks() -> Result<()> {
  let target_li = idle_remote::parse_target_li(&[
    String::from("127.0.0.1:5432, [::1]:5433"),
    String::from("127.0.0.1:5432"),
  ])?;
  assert_eq!(target_li.len(), 2);
  assert!(idle_remote::parse_target_li(&[]).is_err());
  assert!(idle_remote::parse_target_li(&[String::from(" , ")]).is_err());
  assert!(idle_remote::parse_target_li(&[String::from("127.0.0.1")]).is_err());

  let bad_cap = RemoteIdleCfg {
    conn_cnt: 30_000,
    target_li: vec![target_li[0]],
    batch_size: 64,
    ephemeral_port_span: 20_000,
    sustain: Duration::ZERO,
    rounds: 1,
    user: String::from("anydb"),
    password: String::from("secret"),
    db: String::from("anydb"),
  };
  let err = idle_remote::preflight_remote_pool(&bad_cap)
    .expect_err("single target must reject 30k remote connections");
  assert!(
    err
      .to_string()
      .contains("insufficient remote 4-tuple capacity")
  );
  assert!(RemoteIdleCfg::from_env(0, &[String::from("127.0.0.1:5432")], 0, 1).is_err());
  assert!(RemoteIdleCfg::from_env(1, &[String::from("127.0.0.1:5432")], 0, 0).is_err());
  Ok(())
}

async fn send_be(stream: &mut TcpStream, msg: &BeMessage<'_>) -> Result<()> {
  let mut raw = Vec::new();
  msg
    .encode(&mut raw)
    .map_err(|err| Error::Wire(err.to_string()))?;
  let (res, _buf) = stream.write_all(raw).await;
  res.map_err(Error::Io)
}

async fn handle_pg_idle_peer(mut stream: TcpStream) -> Result<()> {
  let (res, len_raw) = stream.read_exact(vec![0_u8; 4]).await;
  res?;
  let pkt_len = u32::from_be_bytes([len_raw[0], len_raw[1], len_raw[2], len_raw[3]]) as usize;
  let (res, rest) = stream
    .read_exact(vec![0_u8; pkt_len.saturating_sub(4)])
    .await;
  res?;
  let mut startup_raw = len_raw;
  startup_raw.extend_from_slice(&rest);
  let _ = FeStartupPacket::parse_one(&startup_raw).map_err(|err| Error::Wire(err.to_string()))?;

  send_be(&mut stream, &BeMessage::AuthenticationOk).await?;
  send_be(
    &mut stream,
    &BeMessage::ReadyForQuery {
      status: TransactionStatus::Idle,
    },
  )
  .await?;

  loop {
    let (res, head) = stream.read_exact(vec![0_u8; 5]).await;
    res?;
    let frame_len = u32::from_be_bytes([head[1], head[2], head[3], head[4]]) as usize;
    let (res, body) = stream
      .read_exact(vec![0_u8; frame_len.saturating_sub(4)])
      .await;
    res?;
    let mut frame = head;
    frame.extend_from_slice(&body);
    match FeMessage::parse_frame(&frame, AuthKind::Password)
      .map_err(|err| Error::Wire(err.to_string()))?
    {
      FeMessage::Query { query } => {
        assert_eq!(query, "SELECT 1");
        send_be(&mut stream, &BeMessage::CommandComplete { tag: "SELECT 1" }).await?;
        send_be(
          &mut stream,
          &BeMessage::ReadyForQuery {
            status: TransactionStatus::Idle,
          },
        )
        .await?;
      }
      FeMessage::Terminate => break,
      other => return Err(Error::Wire(format!("unexpected frontend frame: {other:?}"))),
    }
  }
  let _ = stream.close().await;
  Ok(())
}

#[test]
fn remote_idle_loopback_pg_v3_wake_and_terminate() -> Result<()> {
  let std_listener = StdTcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
  let addr = std_listener.local_addr()?;
  let cfg = RemoteIdleCfg {
    conn_cnt: 2,
    target_li: vec![addr],
    batch_size: 1,
    ephemeral_port_span: idle_pool::DEFAULT_EPHEMERAL_PORT_SPAN,
    sustain: Duration::from_millis(5),
    rounds: 1,
    user: String::from("anydb"),
    password: String::from("secret"),
    db: String::from("anydb"),
  };
  let rt = RuntimeBuilder::new().build()?;
  let (report, out) = rt.block_on(Box::pin(async move {
    let listener = TcpListener::from_std(current_net_core(), std_listener)?;
    let client = spawn_blocking(
      move || -> CoreResult<(BenchReport, RemoteIdleOut), String> {
        let mut report = BenchReport::new("remote idle loopback", "idle-remote", false);
        let out = idle::run_remote_explicit(&mut report, &cfg).map_err(|err| err.to_string())?;
        Ok((report, out))
      },
    );
    let mut handle_li = Vec::with_capacity(2);
    for _ in 0..2 {
      let (stream, _peer) = listener.accept().await?;
      handle_li.push(spawn_local(handle_pg_idle_peer(stream)));
    }
    for handle in handle_li {
      let _ = handle.await;
    }
    client
      .await
      .map_err(|err| Error::Idle(format!("client blocking join: {err}")))?
      .map_err(Error::Idle)
  }))?;

  assert_eq!(out.round_li.len(), 1);
  assert_eq!(out.round_li[0].established_cnt, 2);
  assert_eq!(out.round_li[0].dropped_cnt, 0);
  assert_eq!(out.round_li[0].wake_ok_cnt, 2);
  assert_eq!(out.round_li[0].wake_err_cnt, 0);
  assert_eq!(out.round_li[0].timeout_cnt, 0);
  assert!(!out.round_li[0].generator_saturated);
  assert_eq!(
    out.round_li[0].rss_peak_byte_per_conn.is_some(),
    out.round_li[0].rss_peak_byte.is_some()
  );
  assert_eq!(
    out.round_li[0].rss_after_byte_per_conn.is_some(),
    out.round_li[0].rss_after_byte.is_some()
  );
  for metric in [
    "remote_timeout_cnt",
    "remote_cpu_util",
    "remote_generator_saturated",
    "remote_rss_peak_byte_per_conn",
    "remote_rss_after_byte_per_conn",
  ] {
    assert!(
      report.row_li.iter().any(|row| row.metric == metric),
      "missing metric {metric}"
    );
  }
  for check in [
    "remote_zero_timeout",
    "remote_generator_not_saturated",
    "remote_established_all",
  ] {
    assert!(
      report
        .check_li
        .iter()
        .any(|row| row.name == check && row.passed),
      "missing passing check {check}"
    );
  }
  assert!(report.passed());
  Ok(())
}
