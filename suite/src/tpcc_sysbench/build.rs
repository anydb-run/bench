//! Toolchain build steps for `go-tpc` and `sysbench`.

use std::path::Path;

use anydb_bench::{
  proc_util::{GO_TPC_PKG, absolute_path, build_go_bin, run_build},
  sysbench::DEFAULT_SYSBENCH_SRC,
};
use hio::Runtime;

use super::report::progress;

/// Compiles `go-tpc` from `src_dir` into `out_bin`.
pub(crate) async fn build_go_tpc(
  rt: &Runtime,
  src_dir: &Path,
  out_bin: &Path,
) -> Result<(), String> {
  build_go_bin(rt, src_dir, out_bin, GO_TPC_PKG, Some("tpcc-sysbench")).await
}

/// Builds `sysbench` into `out_bin` through the repository build script.
pub(crate) async fn build_sysbench(rt: &Runtime, out_bin: &Path) -> Result<(), String> {
  let script = Path::new("docker/build_sysbench.sh");
  if !script.is_file() {
    return Err(String::from(
      "docker/build_sysbench.sh not found; run the runner from the bench directory",
    ));
  }
  let abs_out = absolute_path(out_bin)?;
  let env_li = [(
    String::from("SYSBENCH_BIN"),
    abs_out.to_string_lossy().into_owned(),
  )];
  progress(&format!(
    "building {} -> {}",
    DEFAULT_SYSBENCH_SRC,
    abs_out.display()
  ));
  let arg_li = vec![script.to_string_lossy().into_owned()];
  run_build(rt, Path::new("bash"), &arg_li, &env_li).await?;
  progress(&format!("built {}", abs_out.display()));
  Ok(())
}
