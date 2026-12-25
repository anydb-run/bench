//! Report persistence and diagnostics output for the comparison runner.

use std::io::{self, Write};

use anydb_bench::proc_util;
pub(crate) use anydb_bench::proc_util::report_base;

/// Writes one JSON and Markdown projection pair.
pub(crate) fn write_report_pair(
  base: &str,
  suffix: &str,
  json: &str,
  markdown: &str,
) -> Result<(), String> {
  let json_path = format!("{base}-{suffix}.json");
  let md_path = format!("{base}-{suffix}.md");
  proc_util::write_file(&json_path, json.as_bytes())?;
  proc_util::write_file(&md_path, markdown.as_bytes())?;
  progress(&format!("wrote {json_path} and {md_path}"));
  Ok(())
}

/// Writes one progress line to standard error.
pub(crate) fn progress(text: &str) {
  proc_util::progress(Some("tpcc-sysbench"), text);
}

/// Writes one report to standard output.
pub(crate) fn write_stdout(markdown: &str) -> Result<(), String> {
  let mut out = io::stdout().lock();
  write!(out, "{markdown}").map_err(|err| format!("stdout: {err}"))?;
  out.flush().map_err(|err| format!("stdout: {err}"))
}
