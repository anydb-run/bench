//! Toolchain build steps for `go-tpc` and `sysbench`.

use std::{fs, path::Path};

use anydb_bench::{sysbench::DEFAULT_SYSBENCH_SRC, tpcc::build_go_tpc_arg_li};
use hio::Runtime;

use super::{
  proc::{absolute_path, run_build},
  report::progress,
};

/// Compiles `go-tpc` from `src_dir` into `out_bin`.
pub(crate) async fn build_go_tpc(
  rt: &Runtime,
  src_dir: &Path,
  out_bin: &Path,
) -> Result<(), String> {
  let abs_out = absolute_path(out_bin)?;
  if let Some(parent) = abs_out.parent()
    && !parent.as_os_str().is_empty()
  {
    fs::create_dir_all(parent).map_err(|err| format!("mkdir {}: {err}", parent.display()))?;
  }
  let arg_li = build_go_tpc_arg_li(src_dir, &abs_out);
  progress(&format!(
    "building {} -> {}",
    src_dir.display(),
    abs_out.display()
  ));
  run_build(rt, Path::new("go"), &arg_li, &[]).await?;
  progress(&format!("built {}", abs_out.display()));
  Ok(())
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
