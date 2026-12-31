//! Unit tests for `mail_smtp` transparency, payload safety, redaction, and report schema.

use std::error::Error;

use anydb_bench::mail_smtp::{
  GroupSummary, MailSmtpConfig, MailSmtpReport, SmtpRole, build_message_payload, data_terminator,
  dot_stuff,
};
use sonic_rs::{JsonContainerTrait, JsonType, JsonValueTrait, Value, from_str};

type TestResult = Result<(), Box<dyn Error>>;
type TlsLat = (Option<f64>, Option<f64>, Option<f64>);

/// Builds a synthetic group summary matching `role` and optional TLS percentiles.
fn make_group(role: SmtpRole, msg_bytes: usize, concurrency: usize, tls: TlsLat) -> GroupSummary {
  GroupSummary {
    role,
    msg_bytes,
    concurrency,
    op_cnt: 100,
    err_cnt: 0,
    last_err: None,
    qps: 100.0,
    throughput_byte_s: (100 * msg_bytes) as f64,
    p50_us: 10.0,
    p95_us: 20.0,
    p99_us: 30.0,
    tls_p50_us: tls.0,
    tls_p95_us: tls.1,
    tls_p99_us: tls.2,
    queue_p50_us: None,
    queue_p95_us: None,
    queue_p99_us: None,
  }
}

/// Checks whether a byte slice contains any CR not immediately followed by LF.
fn has_lone_cr(bytes: &[u8]) -> bool {
  bytes
    .iter()
    .enumerate()
    .any(|(idx, &byte)| byte == b'\r' && bytes.get(idx + 1) != Some(&b'\n'))
}

#[test]
fn dot_stuff_escapes_leading_and_crlf_dots() {
  assert_eq!(dot_stuff(b""), b"");
  assert_eq!(dot_stuff(b".leading"), b"..leading");
  assert_eq!(dot_stuff(b"."), b"..");
  assert_eq!(
    dot_stuff(b"line1\r\n.line2\r\n.\r\n"),
    b"line1\r\n..line2\r\n..\r\n"
  );
  assert_eq!(dot_stuff(b"a.b\r\nc.d"), b"a.b\r\nc.d");
  assert_eq!(
    dot_stuff(b"plain text\r\nsecond line"),
    b"plain text\r\nsecond line"
  );
}

#[test]
fn short_message_truncation_has_no_lone_cr_and_terminates_cleanly() {
  let from = "a@example.test";
  let to = "b@example.test";
  let full_header =
    format!("From: <{from}>\r\nTo: <{to}>\r\nSubject: anydb mail_smtp benchmark\r\n\r\n");
  for size in 0..=full_header.len() + 80 {
    let payload = build_message_payload(from, to, size);
    assert_ne!(payload.last(), Some(&b'\r'), "size={size} ended with CR");
    assert!(!has_lone_cr(&payload), "size={size} had lone CR");

    let stuffed = dot_stuff(&payload);
    let term = data_terminator(&stuffed);
    if stuffed.ends_with(b"\r\n") {
      assert_eq!(term, b".\r\n", "size={size}");
    } else {
      assert_eq!(term, b"\r\n.\r\n", "size={size}");
    }

    let mut wire = stuffed;
    wire.extend_from_slice(term);
    assert!(wire.ends_with(b"\r\n.\r\n"), "size={size}");
    assert!(!has_lone_cr(&wire), "size={size} wire had lone CR");
  }
}

#[test]
fn config_debug_redacts_auth_pass() {
  let mut cfg = MailSmtpConfig::smoke();
  let empty_debug = format!("{cfg:?}");
  assert!(empty_debug.contains("auth_pass: None"));

  let secret = "s3cr3t-smtp-password-token";
  cfg.auth_user = Some(String::from("bench-user"));
  cfg.auth_pass = Some(String::from(secret));
  let debug = format!("{cfg:?}");
  assert!(!debug.contains(secret));
  assert!(debug.contains("<redacted>"));
  assert!(debug.contains("bench-user"));
}

#[test]
fn report_json_matches_gate_mail_schema() -> TestResult {
  let mut cfg = MailSmtpConfig::smoke();
  cfg.concurrency_li = vec![1];
  let groups = vec![
    make_group(SmtpRole::Inbound25, cfg.msg_bytes, 1, (None, None, None)),
    make_group(
      SmtpRole::Submit465,
      cfg.msg_bytes,
      1,
      (Some(100.0), Some(150.0), Some(200.0)),
    ),
    make_group(
      SmtpRole::Submit587,
      cfg.msg_bytes,
      1,
      (Some(110.0), Some(160.0), Some(210.0)),
    ),
  ];
  let report = MailSmtpReport::from_groups(&cfg, groups);
  assert!(report.passed());

  let json = report.to_json()?;
  let value: Value = from_str(&json)?;
  assert_eq!(value["title"].as_str(), Some("anydb mail smtp benchmark"));
  assert_eq!(value["mode"].as_str(), Some("smoke"));
  assert_eq!(value["msg_bytes"].as_u64(), Some(cfg.msg_bytes as u64));
  assert_eq!(value["round_cnt"].as_u64(), Some(cfg.round_cnt as u64));
  assert_eq!(value["round_secs"].as_u64(), Some(cfg.round_secs));
  assert_eq!(
    value["expected_group_cnt"].as_u64(),
    Some(cfg.expected_group_cnt() as u64)
  );
  assert_eq!(value["live"].as_bool(), Some(true));

  let group_li = value["group_li"]
    .as_array()
    .ok_or("missing group_li array")?;
  assert_eq!(group_li.len(), 3);

  let inbound = &group_li[0];
  assert_eq!(inbound["role"].as_str(), Some("inbound_25"));
  assert_eq!(inbound["tls_p50_us"].get_type(), JsonType::Null);
  assert_eq!(inbound["tls_p95_us"].get_type(), JsonType::Null);
  assert_eq!(inbound["tls_p99_us"].get_type(), JsonType::Null);
  for group in group_li {
    assert_eq!(group["queue_p50_us"].get_type(), JsonType::Null);
    assert_eq!(group["queue_p95_us"].get_type(), JsonType::Null);
    assert_eq!(group["queue_p99_us"].get_type(), JsonType::Null);
  }

  let submit_465 = &group_li[1];
  assert_eq!(submit_465["role"].as_str(), Some("submit_465"));
  assert_eq!(submit_465["tls_p50_us"].as_f64(), Some(100.0));
  assert_eq!(submit_465["tls_p95_us"].as_f64(), Some(150.0));
  assert_eq!(submit_465["tls_p99_us"].as_f64(), Some(200.0));

  let submit_587 = &group_li[2];
  assert_eq!(submit_587["role"].as_str(), Some("submit_587"));
  assert_eq!(submit_587["tls_p50_us"].as_f64(), Some(110.0));
  assert_eq!(submit_587["tls_p95_us"].as_f64(), Some(160.0));
  assert_eq!(submit_587["tls_p99_us"].as_f64(), Some(210.0));
  Ok(())
}

#[test]
fn report_tls_check_requires_all_three_percentiles() {
  let mut cfg = MailSmtpConfig::smoke();
  cfg.concurrency_li = vec![1];

  let missing_p95 = vec![
    make_group(SmtpRole::Inbound25, cfg.msg_bytes, 1, (None, None, None)),
    make_group(
      SmtpRole::Submit465,
      cfg.msg_bytes,
      1,
      (Some(100.0), None, Some(200.0)),
    ),
    make_group(
      SmtpRole::Submit587,
      cfg.msg_bytes,
      1,
      (Some(110.0), Some(160.0), Some(210.0)),
    ),
  ];
  assert!(!MailSmtpReport::from_groups(&cfg, missing_p95).passed());

  let missing_p99 = vec![
    make_group(SmtpRole::Inbound25, cfg.msg_bytes, 1, (None, None, None)),
    make_group(
      SmtpRole::Submit465,
      cfg.msg_bytes,
      1,
      (Some(100.0), Some(150.0), Some(200.0)),
    ),
    make_group(
      SmtpRole::Submit587,
      cfg.msg_bytes,
      1,
      (Some(110.0), Some(160.0), None),
    ),
  ];
  assert!(!MailSmtpReport::from_groups(&cfg, missing_p99).passed());

  let leaked_inbound_p95 = vec![
    make_group(
      SmtpRole::Inbound25,
      cfg.msg_bytes,
      1,
      (None, Some(10.0), None),
    ),
    make_group(
      SmtpRole::Submit465,
      cfg.msg_bytes,
      1,
      (Some(100.0), Some(150.0), Some(200.0)),
    ),
    make_group(
      SmtpRole::Submit587,
      cfg.msg_bytes,
      1,
      (Some(110.0), Some(160.0), Some(210.0)),
    ),
  ];
  assert!(!MailSmtpReport::from_groups(&cfg, leaked_inbound_p95).passed());

  let leaked_inbound_p99 = vec![
    make_group(
      SmtpRole::Inbound25,
      cfg.msg_bytes,
      1,
      (None, None, Some(10.0)),
    ),
    make_group(
      SmtpRole::Submit465,
      cfg.msg_bytes,
      1,
      (Some(100.0), Some(150.0), Some(200.0)),
    ),
    make_group(
      SmtpRole::Submit587,
      cfg.msg_bytes,
      1,
      (Some(110.0), Some(160.0), Some(210.0)),
    ),
  ];
  assert!(!MailSmtpReport::from_groups(&cfg, leaked_inbound_p99).passed());
}
