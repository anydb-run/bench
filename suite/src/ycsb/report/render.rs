//! Markdown and hotspot table rendering for [`YcsbReport`].

use std::fmt::Write;

use zmij::Buffer as FloatBuffer;

use crate::{
  report::{fmt_geomean, fmt_geomean_x},
  ycsb::report::{Hotspot, YcsbReport},
};

impl YcsbReport {
  /// Renders the report as a Markdown document.
  #[must_use]
  pub fn to_markdown(&self) -> String {
    let mut out = String::new();
    let _ = writeln!(out, "# {}", self.title);
    let _ = writeln!(out);
    let _ = writeln!(
      out,
      "- record_cnt: `{}`\n- op_cnt: `{}`\n- warmup_s: `{}`\n- generated_unix_s: `{}`\n- assertions: `{}/{}`",
      self.record_cnt,
      self.op_cnt,
      self.warmup_s,
      self.generated_unix_s,
      self.check_li.iter().filter(|check| check.passed).count(),
      self.check_li.len()
    );
    let _ = writeln!(out);
    if let Some(env) = &self.env {
      env.write_markdown(&mut out);
    }
    self.write_summary(&mut out);
    self.write_throughput(&mut out);
    self.write_latency(&mut out);
    self.write_ratio(&mut out);
    self.write_assertions(&mut out);
    self.write_profile(&mut out);
    out
  }

  /// Renders the geometric-mean summary table.
  fn write_summary(&self, out: &mut String) {
    let summary = self.summary();
    let _ = writeln!(out, "## Summary (Geometric Mean)");
    let _ = writeln!(out);
    let _ = writeln!(out, "| metric | value | direction |");
    let _ = writeln!(out, "|---|---:|---|");
    let _ = writeln!(
      out,
      "| score_vs_tidb (ops ratio geomean) | {} | higher is better (> 1.0x beats TiDB) |",
      fmt_geomean_x(summary.ops_ratio_geomean)
    );
    let _ = writeln!(
      out,
      "| p50 ratio geomean | {} | lower is better (< 1.0x beats TiDB) |",
      fmt_geomean_x(summary.p50_ratio_geomean)
    );
    let _ = writeln!(
      out,
      "| p95 ratio geomean | {} | lower is better (< 1.0x beats TiDB) |",
      fmt_geomean_x(summary.p95_ratio_geomean)
    );
    let _ = writeln!(
      out,
      "| p99 ratio geomean | {} | lower is better (< 1.0x beats TiDB) |",
      fmt_geomean_x(summary.p99_ratio_geomean)
    );
    let _ = writeln!(
      out,
      "| anydbd OPS geomean | {} | higher is better |",
      fmt_geomean(summary.anydb_ops_geomean)
    );
    let _ = writeln!(
      out,
      "| tidb-server OPS geomean | {} | baseline |",
      fmt_geomean(summary.tidb_ops_geomean)
    );
    let _ = writeln!(
      out,
      "| anydbd p50 geomean us | {} | lower is better |",
      fmt_geomean(summary.anydb_p50_geomean_us)
    );
    let _ = writeln!(
      out,
      "| anydbd p99 geomean us | {} | lower is better |",
      fmt_geomean(summary.anydb_p99_geomean_us)
    );
    let _ = writeln!(
      out,
      "| OPS wins | {}/{} | higher is better |",
      summary.ops_win_cnt, summary.pair_cnt
    );
    let _ = writeln!(out);
  }

  /// Renders the throughput table.
  fn write_throughput(&self, out: &mut String) {
    let mut fmt = FloatBuffer::new();
    let _ = writeln!(out, "## Throughput");
    let _ = writeln!(out);
    let _ = writeln!(out, "Ratios are `anydbd / tidb-server`; higher is better.");
    let _ = writeln!(out);
    let _ = writeln!(
      out,
      "| workload | threads | anydbd OPS | tidb-server OPS | ratio |"
    );
    let _ = writeln!(out, "|---|---:|---:|---:|---:|");
    for row in &self.row_li {
      let anydb_ops = fmt.format(row.anydb.total.ops).to_owned();
      let tidb_ops = fmt.format(row.tidb.total.ops).to_owned();
      let ops_ratio = fmt.format(row.ops_ratio).to_owned();
      let _ = writeln!(
        out,
        "| {} | {} | {anydb_ops} | {tidb_ops} | {ops_ratio} |",
        row.workload.name(),
        row.thread_cnt
      );
    }
    let _ = writeln!(out);
  }

  /// Renders the tail-latency table.
  fn write_latency(&self, out: &mut String) {
    let mut fmt = FloatBuffer::new();
    let _ = writeln!(out, "## Tail latency (microseconds)");
    let _ = writeln!(out);
    let _ = writeln!(
      out,
      "| workload | threads | anydbd p50 | anydbd p95 | anydbd p99 | tidb-server p50 | tidb-server p95 | tidb-server p99 |"
    );
    let _ = writeln!(out, "|---|---:|---:|---:|---:|---:|---:|---:|");
    for row in &self.row_li {
      let anydb_p50 = fmt.format(row.anydb.total.p50_us).to_owned();
      let anydb_p95 = fmt.format(row.anydb.total.p95_us).to_owned();
      let anydb_p99 = fmt.format(row.anydb.total.p99_us).to_owned();
      let tidb_p50 = fmt.format(row.tidb.total.p50_us).to_owned();
      let tidb_p95 = fmt.format(row.tidb.total.p95_us).to_owned();
      let tidb_p99 = fmt.format(row.tidb.total.p99_us).to_owned();
      let _ = writeln!(
        out,
        "| {} | {} | {anydb_p50} | {anydb_p95} | {anydb_p99} | {tidb_p50} | {tidb_p95} | {tidb_p99} |",
        row.workload.name(),
        row.thread_cnt
      );
    }
    let _ = writeln!(out);
  }

  /// Renders the pairwise latency-ratio table.
  fn write_ratio(&self, out: &mut String) {
    let mut fmt = FloatBuffer::new();
    let _ = writeln!(out, "## Latency ratios");
    let _ = writeln!(out);
    let _ = writeln!(out, "Ratios are `anydbd / tidb-server`; lower is better.");
    let _ = writeln!(out);
    let _ = writeln!(
      out,
      "| workload | threads | p50 ratio | p95 ratio | p99 ratio |"
    );
    let _ = writeln!(out, "|---|---:|---:|---:|---:|");
    for row in &self.row_li {
      let p50_ratio = fmt.format(row.p50_ratio).to_owned();
      let p95_ratio = fmt.format(row.p95_ratio).to_owned();
      let p99_ratio = fmt.format(row.p99_ratio).to_owned();
      let _ = writeln!(
        out,
        "| {} | {} | {p50_ratio} | {p95_ratio} | {p99_ratio} |",
        row.workload.name(),
        row.thread_cnt
      );
    }
    let _ = writeln!(out);
  }

  /// Renders the assertion table.
  fn write_assertions(&self, out: &mut String) {
    let _ = writeln!(out, "## Assertions");
    let _ = writeln!(out);
    let _ = writeln!(out, "| assertion | status | detail |");
    let _ = writeln!(out, "|---|---|---|");
    for check in &self.check_li {
      let status = if check.passed { "PASS" } else { "FAIL" };
      let _ = writeln!(out, "| {} | {} | {} |", check.name, status, check.detail);
    }
    let _ = writeln!(out);
  }

  /// Renders the ranked CPU profiles, when profiling was requested.
  fn write_profile(&self, out: &mut String) {
    if self.profile_li.is_empty() {
      return;
    }
    let _ = writeln!(out, "## CPU profiles");
    let _ = writeln!(out);
    let _ = writeln!(
      out,
      "Sampled with `perf record -F 99 -e cpu-clock:u --call-graph dwarf,16384 -p <server pid>` and ranked with `perf report --stdio --no-children -g folded`. Overhead is self time."
    );
    let _ = writeln!(out);
    for profile in &self.profile_li {
      let _ = writeln!(
        out,
        "### {} {} {}T",
        profile.target.name(),
        profile.workload.name(),
        profile.thread_cnt
      );
      let _ = writeln!(out);
      let _ = writeln!(out, "| rank | self overhead | symbol |");
      let _ = writeln!(out, "|---:|---:|---|");
      for (rank, hotspot) in profile.hotspot_li.iter().enumerate() {
        let _ = writeln!(
          out,
          "| {} | {:.2}% | `{}` |",
          rank + 1,
          hotspot.overhead_pct,
          hotspot.symbol
        );
      }
      let _ = writeln!(out);
      let _ = writeln!(out, "- `{}`", profile.hotspot_path);
      let _ = writeln!(out);
    }
  }
}

/// Renders the ranked hotspots as a compact text table.
#[must_use]
pub fn render_hotspot_li(hotspot_li: &[Hotspot]) -> String {
  let mut out = String::new();
  for (index, hotspot) in hotspot_li.iter().enumerate() {
    let _ = writeln!(
      out,
      "{:>2} {:>6.2}%  {}",
      index + 1,
      hotspot.overhead_pct,
      hotspot.symbol
    );
  }
  out
}
