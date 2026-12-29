//! Tests for OS2_02 tier-boundary S3 preset, `64 KiB` pattern contrast, and `/metrics` write amplification.

#[path = "zq1_09_s3_support/mod.rs"]
mod support;

use std::{
  io::{Read, Write},
  net::{Ipv4Addr, TcpListener as StdTcpListener, TcpStream as StdTcpStream},
  sync::{
    Arc,
    atomic::{AtomicBool, AtomicU64, Ordering},
  },
  thread,
};

use anydb_bench::s3::{
  AccessDist, INLINE_THRESHOLD_BYTE, PACK_THRESHOLD_BYTE, PayloadPattern, PlacementTier,
  S3BenchConfig, S3RunOpt, ServerMetricsSnapshot, ServerWriteAmpDelta, WorkloadMix,
  config::{
    PATTERN_CONTRAST_BYTE, TIER_BOUNDARY_CONCURRENCY_LI, TIER_BOUNDARY_OBJ_CNT,
    TIER_BOUNDARY_ROUND_SECS, TIER_BOUNDARY_SIZE_LI,
  },
  expected_digest_pattern, fill_payload_chunk_pattern, run_in_runtime_with_opt,
  verify_payload_chunk_pattern,
};
use hio::{RuntimeBuilder, current_net_core, tcp::TcpListener};
use support::{send_shutdown, serve};

#[test]
fn os2_02_tier_boundary_preset_and_classification() {
  let cfg = S3BenchConfig::tier_boundary();
  assert_eq!(cfg.mode, "tier-boundary");
  assert_eq!(cfg.obj_cnt, TIER_BOUNDARY_OBJ_CNT);
  assert_eq!(cfg.concurrency_li, TIER_BOUNDARY_CONCURRENCY_LI);
  assert_eq!(cfg.round_secs, TIER_BOUNDARY_ROUND_SECS);
  assert_eq!(cfg.round_cnt, 3);
  assert_eq!(
    cfg.size_li,
    vec![
      16_383, 16_384, 16_385, 65_536, 1_048_575, 1_048_576, 1_048_577
    ]
  );
  assert_eq!(cfg.size_li, TIER_BOUNDARY_SIZE_LI);
  assert_eq!(
    cfg.mix_li,
    vec![WorkloadMix::ReadWrite50, WorkloadMix::WriteOnly]
  );
  assert!(cfg.validate().is_ok());

  assert_eq!(
    PlacementTier::for_size(INLINE_THRESHOLD_BYTE - 1),
    PlacementTier::Inline
  );
  assert_eq!(
    PlacementTier::for_size(INLINE_THRESHOLD_BYTE),
    PlacementTier::Inline
  );
  assert_eq!(
    PlacementTier::for_size(INLINE_THRESHOLD_BYTE + 1),
    PlacementTier::Pack
  );
  assert_eq!(
    PlacementTier::for_size(PACK_THRESHOLD_BYTE - 1),
    PlacementTier::Pack
  );
  assert_eq!(
    PlacementTier::for_size(PACK_THRESHOLD_BYTE),
    PlacementTier::Pack
  );
  assert_eq!(
    PlacementTier::for_size(PACK_THRESHOLD_BYTE + 1),
    PlacementTier::Strip
  );
}

#[test]
fn os2_02_repeated_vs_uniform_64k_pattern_roundtrip() {
  let mut uniform_buf = vec![0_u8; PATTERN_CONTRAST_BYTE];
  let mut repeated_buf = vec![0_u8; PATTERN_CONTRAST_BYTE];
  let seed = 0xCAFE_BABE_0000_0001;
  fill_payload_chunk_pattern(PayloadPattern::Uniform, seed, 0, &mut uniform_buf);
  fill_payload_chunk_pattern(PayloadPattern::Repeated, seed, 0, &mut repeated_buf);
  assert_ne!(uniform_buf, repeated_buf);
  assert_eq!(&repeated_buf[..64], &repeated_buf[64..128]);
  assert!(verify_payload_chunk_pattern(
    PayloadPattern::Uniform,
    seed,
    0,
    &uniform_buf
  ));
  assert!(verify_payload_chunk_pattern(
    PayloadPattern::Repeated,
    seed,
    0,
    &repeated_buf
  ));
  assert!(!verify_payload_chunk_pattern(
    PayloadPattern::Uniform,
    seed,
    0,
    &repeated_buf
  ));
  assert_ne!(
    expected_digest_pattern(PayloadPattern::Uniform, seed, PATTERN_CONTRAST_BYTE as u64),
    expected_digest_pattern(PayloadPattern::Repeated, seed, PATTERN_CONTRAST_BYTE as u64)
  );
}

#[test]
fn os2_02_prometheus_metrics_parse_and_write_amp_delta() {
  let before_raw = "\
# TYPE anydb_kv_commit_total counter
anydb_kv_commit_total 10
anydb_kv_namespace_data_bytes 100
anydb_kv_namespace_catalog_meta_bytes 200
anydb_kv_namespace_obj_meta_bytes 1000
anydb_kv_namespace_write_rows 20
anydb_obj_pool_live_obj_cnt 2
anydb_obj_pool_logical_bytes 2000
anydb_obj_pool_stored_bytes 2000
anydb_obj_pool_physical_shard_bytes 3000
anydb_obj_pool_pack_total_bytes 4096
anydb_obj_pool_pack_live_bytes 3500
anydb_obj_pool_dedup_logical_bytes 0
anydb_obj_pool_dedup_unique_bytes 0
";
  let after_raw = "\
anydb_kv_commit_total 42
anydb_kv_namespace_data_bytes 100
anydb_kv_namespace_catalog_meta_bytes 500
anydb_kv_namespace_obj_meta_bytes 3048
anydb_kv_namespace_write_rows 60
anydb_obj_pool_live_obj_cnt 4
anydb_obj_pool_logical_bytes 102000
anydb_obj_pool_stored_bytes 52000
anydb_obj_pool_physical_shard_bytes 78000
anydb_obj_pool_pack_total_bytes 135168
anydb_obj_pool_pack_live_bytes 103500
anydb_obj_pool_dedup_logical_bytes 100000
anydb_obj_pool_dedup_unique_bytes 50000
";
  let before = ServerMetricsSnapshot::parse_prometheus(before_raw);
  let after = ServerMetricsSnapshot::parse_prometheus(after_raw);
  let delta = ServerWriteAmpDelta::from_samples(&before, &after, 100_000, 32);
  assert_eq!(delta.kv_commit_delta, 32);
  assert_eq!(delta.kv_obj_meta_bytes_delta, 2048);
  assert_eq!(delta.kv_catalog_meta_bytes_delta, 300);
  assert_eq!(delta.kv_write_rows_delta, 40);
  assert_eq!(delta.obj_live_cnt_delta, 2);
  assert_eq!(delta.obj_logical_bytes_delta, 100_000);
  assert_eq!(delta.obj_stored_bytes_delta, 50_000);
  assert_eq!(delta.obj_physical_shard_bytes_delta, 75_000);
  assert_eq!(delta.obj_pack_total_bytes_delta, 131_072);
  assert_eq!(delta.obj_pack_live_bytes_delta, 100_000);
  assert!((delta.gateway_write_amp - 0.77048).abs() < 1e-4);
  assert!((delta.obj_pool_write_amp - 0.75).abs() < 1e-6);
  assert!((delta.compression_ratio - 0.5).abs() < 1e-6);
}

#[test]
fn os2_02_boundary_and_metrics_loopback_end_to_end() {
  let stop_metrics = Arc::new(AtomicBool::new(false));
  let poll_cnt = Arc::new(AtomicU64::new(0));
  let metrics_listener = StdTcpListener::bind((Ipv4Addr::LOCALHOST, 0)).expect("bind metrics");
  let metrics_port = metrics_listener.local_addr().expect("metrics addr").port();
  let stop_flag = Arc::clone(&stop_metrics);
  let polls = Arc::clone(&poll_cnt);
  let metrics_thread = thread::Builder::new()
    .name(String::from("os2_02_metrics_mock"))
    .stack_size(2 * 1024 * 1024)
    .spawn(move || {
      while !stop_flag.load(Ordering::Acquire) {
        let Ok((mut stream, _)) = metrics_listener.accept() else {
          break;
        };
        if stop_flag.load(Ordering::Acquire) {
          break;
        }
        let mut req_buf = [0_u8; 512];
        let _ = stream.read(&mut req_buf);
        let n = polls.fetch_add(1, Ordering::AcqRel) + 1;
        let body = format!(
          "anydb_kv_commit_total {}\n\
           anydb_kv_namespace_obj_meta_bytes {}\n\
           anydb_kv_namespace_catalog_meta_bytes {}\n\
           anydb_kv_namespace_write_rows {}\n\
           anydb_obj_pool_live_obj_cnt {}\n\
           anydb_obj_pool_logical_bytes {}\n\
           anydb_obj_pool_stored_bytes {}\n\
           anydb_obj_pool_physical_shard_bytes {}\n\
           anydb_obj_pool_pack_total_bytes {}\n\
           anydb_obj_pool_pack_live_bytes {}\n",
          n * 10,
          n * 4_096,
          n * 512,
          n * 12,
          n,
          n * 65_536,
          n * 49_152,
          n * 73_728,
          n * 131_072,
          n * 65_536,
        );
        let reply = format!(
          "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
          body.len()
        );
        let _ = stream.write_all(reply.as_bytes());
      }
    })
    .expect("spawn metrics mock");

  let report = thread::Builder::new()
    .name(String::from("os2_02_s3_e2e"))
    .stack_size(8 * 1024 * 1024)
    .spawn(move || {
      let rt = RuntimeBuilder::new().build().expect("runtime");
      let std_listener = StdTcpListener::bind((Ipv4Addr::LOCALHOST, 0)).expect("bind s3");
      let port = std_listener.local_addr().expect("s3 addr").port();
      let config = S3BenchConfig {
        mode: String::from("tier-boundary"),
        host: String::from("127.0.0.1"),
        port,
        region: String::from("us-east-1"),
        access_key: String::from("bench-access"),
        secret_key: String::from("bench-secret-key"),
        bucket: String::from("os2-02-boundary"),
        obj_cnt: 7,
        concurrency_li: vec![1],
        size_li: TIER_BOUNDARY_SIZE_LI.to_vec(),
        dist_li: vec![AccessDist::Uniform],
        mix_li: vec![WorkloadMix::WriteOnly],
        round_cnt: 1,
        round_secs: 0,
        stream_window_bytes: 64 * 1024,
        cancel: false,
        cleanup: true,
      };
      let opt = S3RunOpt {
        admin_port: Some(metrics_port),
        compare_64k_patterns: true,
      };
      let out = rt.block_on(Box::pin(async {
        let server = rt.spawn_blocking(move || {
          let rt2 = RuntimeBuilder::new()
            .build()
            .map_err(|err| err.to_string())?;
          rt2.block_on(Box::pin(async move {
            let core = current_net_core();
            let listener =
              TcpListener::from_std(core, std_listener).map_err(|err| err.to_string())?;
            serve(listener).await
          }))
        });
        let result = run_in_runtime_with_opt(&config, &opt);
        send_shutdown(port);
        let joined = server.await.expect("blocking join");
        if let Err(err) = joined {
          panic!("mock server failed: {err}");
        }
        result.expect("tier boundary run")
      }));
      stop_metrics.store(true, Ordering::Release);
      let _ = StdTcpStream::connect((Ipv4Addr::LOCALHOST, metrics_port));
      metrics_thread.join().expect("join metrics mock");
      out
    })
    .expect("spawn e2e thread")
    .join()
    .expect("join e2e thread");

  assert_eq!(report.seeded_obj_cnt, 8);
  assert_eq!(report.tier_amp_li.len(), 8);
  assert!(report.tier_amp_li.iter().any(
    |entry| entry.pattern == PayloadPattern::Repeated && entry.summary.key.size_byte == 65_536
  ));
  assert!(
    report
      .tier_amp_li
      .iter()
      .any(|entry| entry.tier == PlacementTier::Inline)
  );
  assert!(
    report
      .tier_amp_li
      .iter()
      .any(|entry| entry.tier == PlacementTier::Pack)
  );
  assert!(
    report
      .tier_amp_li
      .iter()
      .any(|entry| entry.tier == PlacementTier::Strip)
  );
  let amp = report.server_write_amp.expect("server_write_amp");
  assert!(amp.kv_commit_delta > 0);
  assert!(amp.obj_physical_shard_bytes_delta > 0);
  assert!(amp.gateway_write_amp > 0.0);
  assert!(report.cleanup.clean);
  let json = report.to_json().expect("json");
  assert!(json.contains("tier_amp_li"));
  assert!(json.contains("server_write_amp"));
  let md = report.to_markdown();
  assert!(md.contains("## Tier placement & write amplification"));
  assert!(md.contains("repeated"));
  assert!(md.contains("uniform"));
}
