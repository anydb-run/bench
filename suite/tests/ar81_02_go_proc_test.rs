//! Integration tests for shared Go toolchain build helpers and timeout cleanup.

use std::{
  env::temp_dir,
  fs::{create_dir_all, read_to_string, remove_dir_all},
  path::Path,
  process::id,
  time::{Duration, Instant},
};

use anydb_bench::{
  proc_util::{
    BUILD_TIMEOUT, GO_TPC_PKG, GO_YCSB_PKG, build_go_arg_li, build_go_bin, run_build,
    run_build_with_timeout,
  },
  tpcc::build_go_tpc_arg_li as tpcc_arg_li,
  tpch::build_go_tpc_arg_li as tpch_arg_li,
  ycsb::build_go_ycsb_arg_li as ycsb_arg_li,
};
use hio::RuntimeBuilder;

#[test]
fn build_go_arg_li_matches_tpc_and_ycsb_wrappers() {
  assert_eq!(BUILD_TIMEOUT, Duration::from_secs(3_600));
  let src = Path::new("src/go");
  let out = Path::new("bin/tool");
  assert_eq!(
    build_go_arg_li(src, out, GO_TPC_PKG),
    vec!["build", "-C", "src/go", "-o", "bin/tool", "./cmd/go-tpc"]
  );
  assert_eq!(tpcc_arg_li(src, out), build_go_arg_li(src, out, GO_TPC_PKG));
  assert_eq!(tpch_arg_li(src, out), build_go_arg_li(src, out, GO_TPC_PKG));
  assert_eq!(
    ycsb_arg_li(src, out),
    build_go_arg_li(src, out, GO_YCSB_PKG)
  );
}

#[test]
fn run_build_handles_success_env_exit_and_signal() {
  let rt = RuntimeBuilder::new().build().expect("runtime");
  let sh = Path::new("sh");

  let ok_args = [String::from("-c"), String::from("exit 0")];
  rt.block_on(Box::pin(run_build(&rt, sh, &ok_args, &[])))
    .expect("zero exit must succeed");

  let env_args = [
    String::from("-c"),
    String::from("test \"$GO_PROC_TEST_ENV\" = ready"),
  ];
  let env_li = [(String::from("GO_PROC_TEST_ENV"), String::from("ready"))];
  rt.block_on(Box::pin(run_build(&rt, sh, &env_args, &env_li)))
    .expect("env var must be forwarded");

  let fail_args = [String::from("-c"), String::from("exit 7")];
  let err = rt
    .block_on(Box::pin(run_build(&rt, sh, &fail_args, &[])))
    .expect_err("non-zero exit must fail");
  assert!(err.contains("exited with 7"), "unexpected error: {err}");

  let sig_args = [String::from("-c"), String::from("kill -TERM $$")];
  let err = rt
    .block_on(Box::pin(run_build(&rt, sh, &sig_args, &[])))
    .expect_err("signaled child must fail");
  assert!(err.contains("killed by signal"), "unexpected error: {err}");
}

#[test]
fn run_build_with_timeout_kills_and_reaps_timed_out_child() {
  let rt = RuntimeBuilder::new().build().expect("runtime");
  let dir = temp_dir().join(format!("go-proc-timeout-{}", id()));
  let _ = remove_dir_all(&dir);
  create_dir_all(&dir).expect("create temp dir");
  let pid_file = dir.join("child.pid");

  let script = format!("echo $$ > '{}'; exec sleep 30", pid_file.display());
  let args = [String::from("-c"), script];
  let started = Instant::now();
  let err = rt
    .block_on(Box::pin(run_build_with_timeout(
      &rt,
      Path::new("sh"),
      &args,
      &[],
      Duration::from_millis(250),
    )))
    .expect_err("timed out build must fail");
  let elapsed = started.elapsed();

  assert!(err.contains("did not finish"), "unexpected error: {err}");
  assert!(
    elapsed < Duration::from_secs(5),
    "timeout took too long: {elapsed:?}"
  );

  let pid_text = read_to_string(&pid_file).expect("child pid file written");
  let child_pid: u32 = pid_text.trim().parse().expect("valid child pid");
  let proc_path = Path::new("/proc").join(child_pid.to_string());
  assert!(
    !proc_path.exists(),
    "timed out child pid {child_pid} must be terminated and reaped"
  );

  let _ = remove_dir_all(&dir);
}

#[test]
fn build_go_bin_creates_parent_directory_before_running_go() {
  let rt = RuntimeBuilder::new().build().expect("runtime");
  let dir = temp_dir().join(format!("go-proc-build-bin-{}", id()));
  let _ = remove_dir_all(&dir);
  let out_bin = dir.join("nested").join("bin").join("go-tpc");
  let missing_src = dir.join("nonexistent-src");

  let err = rt
    .block_on(Box::pin(build_go_bin(
      &rt,
      &missing_src,
      &out_bin,
      GO_TPC_PKG,
      Some("test"),
    )))
    .expect_err("missing source dir must fail");
  assert!(!err.is_empty());
  assert!(
    out_bin.parent().is_some_and(Path::is_dir),
    "parent directory of out_bin must be created before spawning go"
  );

  let _ = remove_dir_all(&dir);
}
