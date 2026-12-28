//! Integration tests for [`anydb_bench::env_check`].

use anydb_bench::{
  Error,
  env_check::{ProbeInput, detect_build_profile, parse_probe_output},
};

#[test]
fn build_profile_prefers_explicit_then_hint() {
  assert_eq!(
    detect_build_profile(Some("perf"), Some("/tmp/target/release/anydbd")),
    "perf"
  );
  assert_eq!(
    detect_build_profile(
      None,
      Some("/home/u/anydb/target/x86_64-unknown-linux-gnu/perf/anydbd")
    ),
    "perf"
  );
  assert_eq!(
    detect_build_profile(None, Some("../anydb/target/release/anydbd")),
    "release"
  );
  assert_eq!(
    detect_build_profile(None, Some("../anydb/target/debug/anydbd")),
    "debug"
  );
}

#[test]
fn parse_probe_detects_warnings_and_clean_containers() {
  let sample = "\
NOFILE=8192
DISK_KB=5242880
GOVERNOR=powersave
DOCKER=1
PS=101 0.5 anydbd /tmp/anydbd -c anydb.nt
PS=202 2.0 qemu-system-x86 qemu-system-x86_64-headless -avd test
PS=303 80.0 rustc rustc foo.rs
PS=999 99.0 analytic ./analytic
CONTAINER=anydb-bench-pd|amd64|amd64|amd64|0|anydb/pd:tag
CONTAINER=anydb-bench-tikv|amd64|amd64|amd64|0|anydb/tikv:tag
";
  let input = ProbeInput::new("perf", "linux", "x86_64", 32, 999);
  let info = parse_probe_output(sample, &input);
  assert!(info.passed);
  info
    .ensure_no_qemu()
    .expect("clean containers must pass preflight");
  info
    .ensure_ready()
    .expect("clean containers must pass readiness preflight");
  assert_eq!(info.qemu_container_clean, Some(true));
  assert_eq!(info.conf_valid, None);
  assert_eq!(info.anydb_conf_dir, None);
  assert_eq!(info.worker_core_cnt, None);
  assert_eq!(info.conf_detail, "unchecked");
  assert_eq!(info.ulimit_nofile, Some(8192));
  assert_eq!(info.disk_free_gib, Some(5));
  assert_eq!(info.cpu_governor.as_deref(), Some("powersave"));
  assert_eq!(info.stale_anydbd_li.len(), 1);
  assert_eq!(info.high_cpu_proc_li.len(), 2);
  assert!(info.warning_li.iter().any(|w| w.contains("ulimit -n")));
  assert!(info.warning_li.iter().any(|w| w.contains("free disk")));
  assert!(info.warning_li.iter().any(|w| w.contains("powersave")));
  assert!(info.warning_li.iter().any(|w| w.contains("anydbd")));
  assert!(info.warning_li.iter().any(|w| w.contains("high-CPU")));

  let mut md = String::new();
  info.write_markdown(&mut md);
  assert!(md.contains("build_profile: `perf`"));
  assert!(md.contains("- anydb_conf_dir: `unchecked`"));
  assert!(md.contains("- worker_core_cnt: `unchecked`"));
  assert!(md.contains("- conf_detail: unchecked"));
  assert!(!md.contains("**"));
}

#[test]
fn parse_probe_rejects_qemu_and_arch_mismatch() {
  let sample_qemu = "\
DOCKER=1
CONTAINER=anydb-bench-pd|amd64|amd64|amd64|1|anydb/pd:tag
";
  let input = ProbeInput::new("release", "linux", "x86_64", 16, 1);
  let info = parse_probe_output(sample_qemu, &input);
  assert!(!info.passed);
  assert_eq!(info.qemu_container_clean, Some(false));
  assert!(matches!(
    info.ensure_no_qemu(),
    Err(Error::Input(ref msg))
      if msg.contains("QEMU emulation") && msg.contains("anydb-bench-pd")
  ));

  let sample_mismatch = "\
DOCKER=1
CONTAINER=anydb-bench-tikv|arm64|amd64|amd64|0|anydb/tikv:tag
";
  let input2 = ProbeInput::new("release", "macos", "aarch64", 8, 1);
  let info2 = parse_probe_output(sample_mismatch, &input2);
  assert!(!info2.passed);
  assert!(info2.qemu_detail.contains("does not match"));
  assert!(matches!(
    info2.ensure_no_qemu(),
    Err(Error::Input(ref msg))
      if msg.contains("does not match") && msg.contains("anydb-bench-tikv")
  ));
}
