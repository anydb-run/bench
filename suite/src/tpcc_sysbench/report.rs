//! Report persistence and diagnostics output for the comparison runner.

use std::{
  fs,
  io::{self, Write},
  path::Path,
};

/// Normalizes `out` to a report base path.
pub(crate) fn report_base(out: &str) -> String {
  if let Some(stem) = out.strip_suffix(".json") {
    stem.to_owned()
  } else if let Some(stem) = out.strip_suffix(".md") {
    stem.to_owned()
  } else {
    out.to_owned()
  }
}

/// Writes one JSON and Markdown projection pair.
pub(crate) fn write_report_pair(
  base: &str,
  suffix: &str,
  json: &str,
  markdown: &str,
) -> Result<(), String> {
  let json_path = format!("{base}-{suffix}.json");
  let md_path = format!("{base}-{suffix}.md");
  write_file(&json_path, json.as_bytes())?;
  write_file(&md_path, markdown.as_bytes())?;
  progress(&format!("wrote {json_path} and {md_path}"));
  Ok(())
}

/// Writes one file, creating its parent directory.
fn write_file(path: &str, data: &[u8]) -> Result<(), String> {
  if let Some(parent) = Path::new(path).parent()
    && !parent.as_os_str().is_empty()
  {
    fs::create_dir_all(parent).map_err(|err| format!("mkdir {}: {err}", parent.display()))?;
  }
  fs::write(path, data).map_err(|err| format!("write {path}: {err}"))
}

/// Writes one progress line to standard error.
pub(crate) fn progress(text: &str) {
  let _ = writeln!(io::stderr(), "[tpcc-sysbench] {text}");
}

/// Writes one report to standard output.
pub(crate) fn write_stdout(markdown: &str) -> Result<(), String> {
  let mut out = io::stdout().lock();
  write!(out, "{markdown}").map_err(|err| format!("stdout: {err}"))?;
  out.flush().map_err(|err| format!("stdout: {err}"))
}
