//! Deterministic coverage of the mixed-object S3 benchmark.
//!
//! A loopback mock S3 server runs on its own core while the benchmark drives
//! its own runtime, so the end-to-end test covers the isolated bucket, the
//! read-your-own-write check, the cold and warm rounds, both
//! cancel-after-first-chunk paths, the memory model ablation and the cleanup
//! inventory.

#[path = "zq1_09_s3_support/mod.rs"]
mod support;

use std::{
  hint::black_box,
  net::{Ipv4Addr, TcpListener as StdTcpListener},
  thread,
};

use anydb_bench::s3::{
  AccessDist, BottleneckKind, GroupKey, GroupSummary, INLINE_THRESHOLD_BYTE, MemoryModelAblation,
  ResourceDelta, RoundPhase, RoundSample, S3BenchConfig, S3BenchReport, STREAM_CHUNK_BYTE,
  SaturationCheck, SignInput, StreamDigest, UNSIGNED_PAYLOAD, WorkloadMix, classify_bottleneck,
  expected_digest, fill_payload_chunk, format_amz_date, key_index, payload_seed, run_in_runtime,
  sign_headers, snapshot, verify_payload_chunk,
};
use hio::{RuntimeBuilder, current_net_core, tcp::TcpListener};
use support::{send_shutdown, serve};

/// Configuration small enough for a deterministic loopback pass.
fn test_config(port: u16) -> S3BenchConfig {
  S3BenchConfig {
    mode: String::from("smoke"),
    host: String::from("127.0.0.1"),
    port,
    region: String::from("us-east-1"),
    access_key: String::from("bench-access"),
    secret_key: String::from("bench-secret-key"),
    bucket: String::from("s3-bench-test"),
    obj_cnt: 8,
    concurrency_li: vec![1, 2],
    size_li: vec![4_096, 65_536],
    dist_li: vec![AccessDist::Uniform, AccessDist::Hotspot90],
    mix_li: vec![
      WorkloadMix::ReadOnly,
      WorkloadMix::ReadWrite50,
      WorkloadMix::WriteOnly,
    ],
    round_cnt: 1,
    round_secs: 0,
    stream_window_bytes: 4_096,
    cancel: true,
    cleanup: true,
  }
}

#[test]
fn zq1_09_config_presets_and_validation() {
  let full = S3BenchConfig::full();
  assert_eq!(full.obj_cnt, 10_000);
  assert_eq!(full.concurrency_li, vec![1, 8, 32]);
  assert_eq!(full.size_li, vec![4_096, 65_536, 5_200_000]);
  assert_eq!(
    full.dist_li,
    vec![AccessDist::Uniform, AccessDist::Hotspot90]
  );
  assert_eq!(
    full.mix_li,
    vec![
      WorkloadMix::ReadOnly,
      WorkloadMix::ReadWrite50,
      WorkloadMix::WriteOnly
    ]
  );
  assert_eq!(full.round_cnt, 3);
  assert_eq!(full.round_secs, 60);
  assert_eq!(full.stream_window_bytes, 4 * 1024 * 1024);
  assert!(full.validate().is_ok());
  assert_eq!(full.group_cnt(), 3 * 2 * 3 * 3);
  assert!(
    full
      .size_li
      .iter()
      .any(|size| *size <= INLINE_THRESHOLD_BYTE)
  );
  assert!(
    full
      .size_li
      .iter()
      .any(|size| *size > INLINE_THRESHOLD_BYTE)
  );
  assert!(full.size_li.iter().any(|size| *size > STREAM_CHUNK_BYTE));

  let smoke = S3BenchConfig::smoke();
  assert_eq!(smoke.round_cnt, 2);
  assert_eq!(smoke.concurrency_li, vec![1, 8]);
  assert!(
    smoke
      .size_li
      .iter()
      .any(|size| *size <= INLINE_THRESHOLD_BYTE)
  );
  assert!(
    smoke
      .size_li
      .iter()
      .any(|size| *size > INLINE_THRESHOLD_BYTE)
  );
  assert!(smoke.size_li.iter().any(|size| *size > STREAM_CHUNK_BYTE));
  assert!(smoke.validate().is_ok());

  let index = smoke.class_object_index(1, 0);
  assert_eq!(smoke.size_index(index), 1);
  assert_eq!(smoke.size_of(index), 65_536);
  assert!(smoke.key_of(index).contains("65536"));
  assert_eq!(smoke.size_pos(65_536), Some(1));
  assert_eq!(
    smoke.class_cnt(),
    smoke.obj_cnt / smoke.size_li.len() as u64
  );

  let mut bad = S3BenchConfig::smoke();
  bad.obj_cnt = 0;
  assert!(bad.validate().is_err());
  let mut bad = S3BenchConfig::smoke();
  bad.size_li.clear();
  assert!(bad.validate().is_err());
  let mut bad = S3BenchConfig::smoke();
  bad.concurrency_li = vec![8, 1];
  assert!(bad.validate().is_err());
  let mut bad = S3BenchConfig::smoke();
  bad.concurrency_li = vec![1, 1];
  assert!(bad.validate().is_err());
  let mut bad = S3BenchConfig::smoke();
  bad.round_cnt = 0;
  assert!(bad.validate().is_err());
  let mut bad = S3BenchConfig::smoke();
  bad.stream_window_bytes = 0;
  assert!(bad.validate().is_err());
  let mut bad = S3BenchConfig::smoke();
  bad.obj_cnt = 2;
  assert!(bad.validate().is_err());
  let mut bad = S3BenchConfig::smoke();
  bad.bucket = String::from("bad bucket");
  assert!(bad.validate().is_err());
  let mut bad = S3BenchConfig::smoke();
  bad.port = 0;
  assert!(bad.validate().is_err());
}

#[test]
fn zq1_09_sigv4_signing_is_deterministic() {
  assert_eq!(
    format_amz_date(0),
    (String::from("19700101"), String::from("19700101T000000Z"))
  );
  assert_eq!(
    format_amz_date(1_700_000_000),
    (String::from("20231114"), String::from("20231114T221320Z"))
  );

  let input = SignInput {
    method: "GET",
    host: "127.0.0.1:9000",
    path: "/bench-bucket/obj/0/000000.bin",
    query: "",
    access_key: "bench-access",
    secret: b"bench-secret-key",
    region: "us-east-1",
    now_secs: 1_700_000_000,
    payload_sha256: UNSIGNED_PAYLOAD,
  };
  let signed = sign_headers(&input);
  assert_eq!(signed.amz_date, "20231114T221320Z");
  assert_eq!(signed.content_sha256, UNSIGNED_PAYLOAD);
  assert_eq!(
    signed.authorization,
    "AWS4-HMAC-SHA256 Credential=bench-access/20231114/us-east-1/s3/aws4_request, SignedHeaders=host;x-amz-content-sha256;x-amz-date, Signature=984cb3f6ab37e08dddf96af3abb2c358153fa5edce7fc25b67dc2533b931a5e9"
  );
  assert_eq!(sign_headers(&input), signed);
  let put = sign_headers(&SignInput {
    method: "PUT",
    ..input
  });
  assert_ne!(put.authorization, signed.authorization);
  let hashed = sign_headers(&SignInput {
    method: "PUT",
    payload_sha256: "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
    ..input
  });
  assert!(hashed.authorization.contains("Signature="));
  assert_ne!(hashed.authorization, put.authorization);

  // Canonical URI and query encoding.
  let encoded = sign_headers(&SignInput {
    method: "PUT",
    host: "s3.example.com",
    path: "/b/a%20b",
    query: "list-type=2&continuation-token=t",
    access_key: "ak",
    secret: b"sk",
    region: "us-east-1",
    now_secs: 1_700_000_000,
    payload_sha256: "",
  });
  assert!(
    encoded
      .authorization
      .ends_with("Signature=4c28c31383c7fa1318fe3014b60596f32fd00cee1759d368c3897182afa39f8c")
  );
  let raw_path = sign_headers(&SignInput {
    method: "PUT",
    host: "s3.example.com",
    path: "/b/a b",
    query: "continuation-token=t&list-type=2",
    access_key: "ak",
    secret: b"sk",
    region: "us-east-1",
    now_secs: 1_700_000_000,
    payload_sha256: "",
  });
  assert_eq!(raw_path.authorization, encoded.authorization);
}

#[test]
fn zq1_09_payload_generator_and_digest_are_streamable() {
  let seed = payload_seed(7);
  let mut full = vec![0u8; 10_000];
  fill_payload_chunk(seed, 0, &mut full);
  let mut piece = vec![0u8; 3_000];
  fill_payload_chunk(seed, 2_000, &mut piece);
  assert_eq!(&piece[..], &full[2_000..5_000]);
  assert!(verify_payload_chunk(seed, 0, &full));
  assert!(verify_payload_chunk(seed, 2_000, &piece));
  assert!(!verify_payload_chunk(seed, 2_001, &piece));
  assert_ne!(payload_seed(1), payload_seed(2));

  let mut digest = StreamDigest::new();
  for chunk in full.chunks(1_237) {
    digest.update(chunk);
  }
  assert_eq!(digest.byte_cnt(), 10_000);
  assert_eq!(digest.digest(), expected_digest(seed, 10_000));
  let mut whole = StreamDigest::new();
  whole.update(&full);
  assert_eq!(whole.digest(), digest.digest());
  assert_eq!(whole.digest(), expected_digest(seed, 10_000));
  assert_ne!(digest.digest(), expected_digest(seed + 1, 10_000));
}

#[test]
fn zq1_09_hotspot90_concentrates_requests_in_the_first_decile() {
  let obj_cnt = 1_000_u64;
  let hot_cnt = obj_cnt / 10;
  let sample_cnt = 10_000_u64;
  let mut hot_hits = 0_u64;
  let mut uniform_first_hits = 0_u64;
  let mut uniform_seen = vec![false; obj_cnt as usize];
  let mut hot_seen = vec![false; hot_cnt as usize];
  for seq in 0..sample_cnt {
    let hotspot = key_index(obj_cnt, AccessDist::Hotspot90, seq);
    assert!(hotspot < obj_cnt);
    if hotspot < hot_cnt {
      hot_hits += 1;
      hot_seen[hotspot as usize] = true;
    }
    let uniform = key_index(obj_cnt, AccessDist::Uniform, seq);
    assert!(uniform < obj_cnt);
    if uniform < hot_cnt {
      uniform_first_hits += 1;
    }
    uniform_seen[uniform as usize] = true;
  }
  let hot_share = hot_hits as f64 / sample_cnt as f64;
  assert!(
    hot_share > 0.80 && hot_share < 0.98,
    "hot share {hot_share}"
  );
  let uniform_share = uniform_first_hits as f64 / sample_cnt as f64;
  assert!(
    uniform_share > 0.05 && uniform_share < 0.20,
    "uniform share {uniform_share}"
  );
  assert!(uniform_seen.iter().all(|seen| *seen));
  assert!(hot_seen.iter().all(|seen| *seen));
  assert_eq!(key_index(1, AccessDist::Hotspot90, 42), 0);
}

#[test]
fn zq1_09_telemetry_snapshot_and_bottleneck_classification() {
  let before = snapshot();
  let mut probe = vec![0_u8; 64 * 1024];
  probe[0] = 1;
  black_box(&probe);
  let after = snapshot();
  let delta = ResourceDelta::between(&before, &after, 1.0);
  assert!(delta.elapsed_s > 0.0);
  assert!(after.heap_peak_byte >= probe.len());
  drop(probe);

  let net_only = ResourceDelta {
    net_rx_byte: 4_000,
    net_tx_byte: 2_000,
    ..ResourceDelta::default()
  };
  let disk_only = ResourceDelta {
    io_read_byte: 6_000,
    ..ResourceDelta::default()
  };
  let balanced = ResourceDelta {
    net_rx_byte: 3_000,
    io_write_byte: 2_500,
    ..ResourceDelta::default()
  };
  let idle = ResourceDelta::default();
  let healthy = SaturationCheck {
    cpu_util: 0.2,
    socket_error_cnt: 0,
    valid: true,
  };
  assert_eq!(
    classify_bottleneck(&healthy, &net_only),
    BottleneckKind::NetworkBound
  );
  assert_eq!(
    classify_bottleneck(&healthy, &disk_only),
    BottleneckKind::DiskBound
  );
  assert_eq!(
    classify_bottleneck(&healthy, &balanced),
    BottleneckKind::Balanced
  );
  assert_eq!(
    classify_bottleneck(&healthy, &idle),
    BottleneckKind::Unclassified
  );
  let saturated = SaturationCheck {
    cpu_util: 0.99,
    socket_error_cnt: 0,
    valid: false,
  };
  assert_eq!(
    classify_bottleneck(&saturated, &net_only),
    BottleneckKind::ClientSaturated
  );
  let socket_fail = SaturationCheck {
    cpu_util: 0.1,
    socket_error_cnt: 2,
    valid: false,
  };
  assert_eq!(
    classify_bottleneck(&socket_fail, &net_only),
    BottleneckKind::ClientSaturated
  );
  let no_ops = SaturationCheck {
    cpu_util: 0.1,
    socket_error_cnt: 0,
    valid: false,
  };
  assert_eq!(
    classify_bottleneck(&no_ops, &net_only),
    BottleneckKind::Unclassified
  );

  let busy = ResourceDelta {
    cpu_tick: 60,
    elapsed_s: 1.0,
    ..ResourceDelta::default()
  };
  let check = SaturationCheck::from_delta(&busy, 10, 0);
  assert!(check.cpu_util > 0.5);
  assert!(check.valid);
  let overloaded = SaturationCheck::from_delta(
    &ResourceDelta {
      cpu_tick: 200,
      elapsed_s: 1.0,
      ..ResourceDelta::default()
    },
    10,
    0,
  );
  assert!(overloaded.saturated());
  assert!(!overloaded.valid);
  let below_tick = SaturationCheck::from_delta(
    &ResourceDelta {
      cpu_tick: 1,
      elapsed_s: 0.001,
      ..ResourceDelta::default()
    },
    10,
    0,
  );
  assert_eq!(below_tick.cpu_util, 0.0);
  assert!(below_tick.valid);
  let errors = SaturationCheck::from_delta(
    &ResourceDelta {
      elapsed_s: 1.0,
      ..ResourceDelta::default()
    },
    10,
    1,
  );
  assert!(!errors.valid);
  assert_eq!(BottleneckKind::NetworkBound.name(), "network_bound");
  assert_eq!(BottleneckKind::ClientSaturated.name(), "client_saturated");
}

#[test]
fn zq1_09_run_in_runtime_end_to_end() {
  let report = thread::Builder::new()
    .name(String::from("zq1_09_s3_e2e"))
    .stack_size(8 * 1024 * 1024)
    .spawn(|| {
      let rt = RuntimeBuilder::new().build().expect("runtime");
      let std_listener = StdTcpListener::bind((Ipv4Addr::LOCALHOST, 0)).expect("bind");
      let port = std_listener.local_addr().expect("local_addr").port();
      let config = test_config(port);
      let report = rt.block_on(Box::pin(async {
        // `run_in_runtime` blocks its caller while driving its own runtime, so the
        // mock server owns a second core on the blocking pool.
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
        let result = run_in_runtime(&config);
        send_shutdown(port);
        let joined = server.await.expect("blocking join");
        if let Err(err) = joined {
          panic!("mock server failed: {err}");
        }
        result.expect("s3 benchmark run")
      }));
      (report, config)
    })
    .expect("spawn zq1_09 thread")
    .join()
    .expect("join zq1_09 thread");
  let (report, config) = report;

  assert!(report.bucket.starts_with("s3-bench-test-"));
  assert_ne!(report.bucket, config.bucket);
  assert_eq!(report.seeded_obj_cnt, config.obj_cnt as usize);
  assert_eq!(report.obj_cnt, config.obj_cnt as usize);

  assert!(report.ryow_passed, "{}", report.ryow_detail);
  assert_eq!(report.ryow_checked_cnt, config.size_li.len());

  assert_eq!(report.group_li.len(), config.group_cnt());
  assert_eq!(report.valid_group_cnt(), report.group_li.len());
  for group in &report.group_li {
    assert_eq!(group.cold.phase, RoundPhase::Cold);
    assert_eq!(group.warm.phase, RoundPhase::Warm);
    assert!(group.cold.op_cnt > 0);
    assert!(group.warm.op_cnt > 0);
    assert_eq!(group.warm.err_cnt, 0, "group {}", group.key.note());
    assert_eq!(group.warm.socket_error_cnt, 0);
    assert_eq!(group.warm_round_cnt, config.round_cnt);
    assert_eq!(group.warm_throughput_li.len(), config.round_cnt);
    assert!(group.warm.saturation.valid);
    assert!(group.median_throughput_byte_s > 0.0);
  }
  let key = GroupKey {
    size_byte: 65_536,
    dist: AccessDist::Hotspot90,
    mix: WorkloadMix::ReadWrite50,
    concurrency: 2,
  };
  let group = report.group(&key).expect("group summary");
  assert!(group.warm.p50_us >= 0.0);
  assert!(group.warm.first_byte_p99_us >= group.warm.first_byte_p50_us);
  assert_eq!(group.warm.byte_cnt, 2 * 65_536);

  assert!(report.cancel.executed);
  assert_eq!(report.cancel.range_status, 206);
  assert!(report.cancel.range_prefix_ok);
  assert!(report.cancel.range_terminal_chunk_absent);
  assert!(report.cancel.range_decoded_byte > 0);
  assert!(report.cancel.range_content_range.is_some());
  assert!(report.cancel.put_absent_ok);
  assert!(report.cancel.reread_ok);
  assert!(report.cancel.passed, "{}", report.cancel.detail());

  assert_eq!(report.cleanup.bucket, report.bucket);
  assert_eq!(report.cleanup.seeded_obj_cnt, config.obj_cnt as usize);
  assert_eq!(report.cleanup.listed_obj_cnt, config.obj_cnt as usize);
  assert_eq!(report.cleanup.deleted_obj_cnt, config.obj_cnt as usize);
  assert_eq!(report.cleanup.remaining_obj_cnt, 0);
  assert!(report.cleanup.bucket_deleted);
  assert!(report.cleanup.clean);

  assert_eq!(report.ablation.client_cnt, 2);
  assert_eq!(report.ablation.obj_byte, 65_536);
  assert_eq!(report.ablation.window_byte, 4_096);
  assert!(report.ablation.streamed_peak_byte < report.ablation.buffered_peak_byte);
  assert_eq!(report.ablation.buffered_status, 200);
  assert_eq!(report.ablation.streamed_status, 200);

  let bench = report.to_bench_report();
  assert!(
    bench.passed(),
    "failed checks: {:?}",
    bench
      .check_li
      .iter()
      .filter(|check| !check.passed)
      .map(|check| check.name)
      .collect::<Vec<_>>()
  );
  let heap_row_li: Vec<_> = bench
    .ablation_li
    .iter()
    .filter(|row| row.metric == "peak_heap_byte")
    .collect();
  assert_eq!(heap_row_li.len(), 2);
  assert!(
    heap_row_li
      .iter()
      .any(|row| row.baseline && row.variant == "buffered_o_client_times_object")
  );
  assert!(
    heap_row_li
      .iter()
      .any(|row| !row.baseline && row.variant == "streamed_o_client_times_window")
  );
  let streamed_row = heap_row_li
    .iter()
    .find(|row| !row.baseline)
    .expect("streamed row");
  assert!(streamed_row.ratio < 1.0);

  let json = report.to_json().expect("json");
  assert!(json.contains("\"ryow_passed\": true"));
  assert!(json.contains("\"clean\": true"));
  assert!(json.contains("\"group_li\""));
  let markdown = report.to_markdown();
  assert!(markdown.contains("## Groups"));
  assert!(markdown.contains("## Memory model ablation"));
  assert!(markdown.contains("## Cancel audit"));
  assert!(markdown.contains("## Assertions"));
}

#[test]
fn s3_report_rejects_group_errors_and_failed_ablation() {
  let config = S3BenchConfig {
    obj_cnt: 1,
    concurrency_li: vec![1],
    size_li: vec![4_096],
    dist_li: vec![AccessDist::Uniform],
    mix_li: vec![WorkloadMix::ReadOnly],
    round_cnt: 1,
    round_secs: 1,
    cancel: false,
    ..S3BenchConfig::smoke()
  };
  let mut report = S3BenchReport::new(&config, "s3-bench-test-0001", 1);
  report.ryow_passed = true;
  report.ryow_checked_cnt = 1;
  report.ryow_detail = String::from("ok");
  report.cleanup.clean = true;
  report.ablation = MemoryModelAblation {
    client_cnt: 1,
    obj_byte: 4_096,
    window_byte: 4_096,
    buffered_peak_byte: 8_192,
    streamed_peak_byte: 4_096,
    buffered_time_ns: 100,
    streamed_time_ns: 100,
    buffered_status: 200,
    streamed_status: 200,
  };
  let cold = RoundSample {
    phase: RoundPhase::Cold,
    round_idx: 0,
    op_cnt: 4,
    err_cnt: 0,
    socket_error_cnt: 0,
    byte_cnt: 16_384,
    elapsed_s: 1.0,
    p50_us: 10.0,
    p95_us: 20.0,
    p99_us: 30.0,
    first_byte_p50_us: 5.0,
    first_byte_p99_us: 15.0,
    throughput_byte_s: 16_384.0,
    saturation: SaturationCheck {
      cpu_util: 0.1,
      socket_error_cnt: 0,
      valid: true,
    },
    bottleneck: BottleneckKind::NetworkBound,
    resource: ResourceDelta::default(),
  };
  let warm = RoundSample {
    phase: RoundPhase::Warm,
    ..cold.clone()
  };
  report.group_li.push(GroupSummary {
    key: GroupKey {
      size_byte: 4_096,
      dist: AccessDist::Uniform,
      mix: WorkloadMix::ReadOnly,
      concurrency: 1,
    },
    cold,
    warm,
    median_throughput_byte_s: 16_384.0,
    fluctuation_pct: 0.0,
    cold_vs_warm_ratio: 1.0,
    bottleneck: BottleneckKind::NetworkBound,
    warm_round_cnt: 1,
    warm_throughput_li: vec![16_384.0],
  });
  assert_eq!(report.valid_group_cnt(), 1);
  assert!(report.passed());

  let mut cold_err = report.clone();
  cold_err.group_li[0].cold.err_cnt = 1;
  assert_eq!(cold_err.valid_group_cnt(), 0);
  assert!(!cold_err.passed());

  let mut warm_err = report.clone();
  warm_err.group_li[0].warm.err_cnt = 1;
  assert_eq!(warm_err.valid_group_cnt(), 0);
  assert!(!warm_err.passed());

  let mut bad_buffered = report.clone();
  bad_buffered.ablation.buffered_status = 403;
  assert!(!bad_buffered.passed());

  let mut bad_streamed = report.clone();
  bad_streamed.ablation.streamed_status = 500;
  assert!(!bad_streamed.passed());

  let mut zero_streamed = report;
  zero_streamed.ablation.streamed_status = 0;
  assert!(!zero_streamed.passed());
}
