//! Report aggregation, meter-delta calculation, assertions, and JSON/Markdown
//! serialization for `valkey_tcp`.

use core::fmt::Write as FmtWrite;
use std::{
  fs,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_bench::{env_check::EnvInfo, report::float_value};
use sonic_rs::{
  Array, JsonContainerTrait, JsonValueTrait, Object, Value, from_str, to_string_pretty,
};

use super::{
  cli::{CliCfg, CmdKind, TargetKind},
  probe::ValkeyPersistenceProbe,
  resp::{GroupSpec, SampleRun, div_f, median_f64},
};

type MeterCfgKey = (Option<usize>, Option<usize>);

/// Aggregated measurement row emitted into `group_li` and Markdown tables.
pub(super) struct GroupRow {
  pub(super) spec: GroupSpec,
  pub(super) durability_tier: &'static str,
  pub(super) metrics: [f64; 5],
  pub(super) peak_rss_byte: Option<u64>,
  pub(super) competitor_qps_ratio: Option<f64>,
  pub(super) redis_qps_ratio: Option<f64>,
  pub(super) err_cnt: u64,
  pub(super) conn_reset_cnt: u64,
  pub(super) mismatch_cnt: u64,
  pub(super) appendonly: String,
  pub(super) appendfsync: String,
}

/// Optional TCP-vs-in-process `valkey-meter` comparison row.
pub(super) struct MeterDelta {
  scenario: &'static str,
  pipeline: usize,
  sessions: usize,
  meter_qps: f64,
  tcp_qps: f64,
  qps_ratio: f64,
  meter_p99_us: f64,
  p99_ratio: f64,
}

/// Aggregates repeat runs for one matrix point using per-metric medians.
pub(super) fn aggregate_repeats(
  cfg: &CliCfg,
  spec: GroupSpec,
  runs: &[SampleRun],
  pers: &ValkeyPersistenceProbe,
) -> GroupRow {
  let mut metrics = [0.0_f64; 5];
  for (idx, slot) in metrics.iter_mut().enumerate() {
    let mut vals: Vec<f64> = runs.iter().map(|r| r.0[idx]).collect();
    *slot = median_f64(&mut vals);
  }
  GroupRow {
    spec,
    durability_tier: cfg.group_durability_tier(spec.target, &pers.appendfsync),
    metrics,
    peak_rss_byte: runs.iter().filter_map(|r| r.1).max(),
    competitor_qps_ratio: None,
    redis_qps_ratio: None,
    err_cnt: runs.iter().map(|r| r.2).sum(),
    conn_reset_cnt: runs.iter().map(|r| r.3).sum(),
    mismatch_cnt: runs.iter().map(|r| r.4).sum(),
    appendonly: pers.appendonly.clone(),
    appendfsync: pers.appendfsync.clone(),
  }
}

fn opt_usize_field(obj: &Value, key: &str) -> Result<Option<usize>, String> {
  let Some(v) = obj.get(key) else {
    return Ok(None);
  };
  let n = v
    .as_u64()
    .ok_or_else(|| format!("valkey-meter field '{key}' must be an unsigned integer"))?;
  usize::try_from(n)
    .map(Some)
    .map_err(|_| format!("valkey-meter field '{key}' overflows usize"))
}

/// Computes `metering_delta` rows against a prior `valkey-meter` JSON report.
pub(super) fn load_meter_delta(
  path: &str,
  group_li: &[GroupRow],
) -> Result<Vec<MeterDelta>, String> {
  let text = fs::read_to_string(path).map_err(|e| format!("read {path}: {e}"))?;
  let root: Value = from_str(&text).map_err(|e| format!("valkey-meter json: {e}"))?;
  let raw_li = root
    .get("raw_rep_li")
    .and_then(JsonContainerTrait::as_array)
    .ok_or("valkey-meter lacks raw_rep_li")?;
  let (def_pipe, def_sess) = match root.get("params") {
    Some(params) => (
      opt_usize_field(params, "pipeline")?,
      opt_usize_field(params, "sessions")?,
    ),
    None => (None, None),
  };

  let mut out = Vec::new();
  for (sc, cmd) in [
    ("point_read", CmdKind::Get),
    ("overwrite_write", CmdKind::Set),
    ("script", CmdKind::Evalsha),
  ] {
    let mut cfg_li: Vec<MeterCfgKey> = Vec::new();
    for item in raw_li {
      if item.get("scenario").and_then(JsonValueTrait::as_str) != Some(sc) {
        continue;
      }
      let pipe = opt_usize_field(item, "pipeline")?.or(def_pipe);
      let sess = opt_usize_field(item, "sessions")?.or(def_sess);
      if !cfg_li.contains(&(pipe, sess)) {
        cfg_li.push((pipe, sess));
      }
    }
    for (pipe_opt, sess_opt) in cfg_li {
      let (mut mq, mut mp) = (Vec::new(), Vec::new());
      for item in raw_li {
        if item.get("scenario").and_then(JsonValueTrait::as_str) != Some(sc) {
          continue;
        }
        let pipe = opt_usize_field(item, "pipeline")?.or(def_pipe);
        let sess = opt_usize_field(item, "sessions")?.or(def_sess);
        if pipe != pipe_opt || sess != sess_opt {
          continue;
        }
        if let Some(q) = item.get("requests_per_s").and_then(JsonValueTrait::as_f64) {
          mq.push(q);
        }
        if let Some(p) = item.get("p99_us").and_then(JsonValueTrait::as_f64) {
          mp.push(p);
        }
      }
      if mq.is_empty() || mp.is_empty() {
        continue;
      }
      let matches: Vec<&GroupRow> = group_li
        .iter()
        .filter(|r| {
          r.spec.target == TargetKind::AnyDb
            && r.spec.cmd == cmd
            && pipe_opt.is_none_or(|p| r.spec.pipeline == p)
            && sess_opt.is_none_or(|s| r.spec.sessions == s)
        })
        .collect();
      if matches.len() > 1 {
        return Err(format!(
          "valkey-meter lacks pipeline/sessions to disambiguate {} AnyDb {} configs",
          matches.len(),
          cmd.name()
        ));
      }
      let Some(tcp) = matches.first().copied() else {
        continue;
      };
      let (m_qps, m_p99) = (median_f64(&mut mq), median_f64(&mut mp));
      out.push(MeterDelta {
        scenario: sc,
        pipeline: tcp.spec.pipeline,
        sessions: tcp.spec.sessions,
        meter_qps: m_qps,
        tcp_qps: tcp.metrics[0],
        qps_ratio: div_f(tcp.metrics[0], m_qps),
        meter_p99_us: m_p99,
        p99_ratio: div_f(tcp.metrics[3], m_p99),
      });
    }
  }
  Ok(out)
}

/// Evaluates correctness, completeness, durability tagging, and RSS leak checks.
pub(super) fn eval_checks(
  group_li: &[GroupRow],
  expected_cnt: usize,
  rss_trace: &[u64],
  pers_probes: &[(&'static str, ValkeyPersistenceProbe)],
) -> Vec<(&'static str, bool, String)> {
  let err_tot: u64 = group_li.iter().map(|g| g.err_cnt).sum();
  let reset_tot: u64 = group_li.iter().map(|g| g.conn_reset_cnt).sum();
  let mismatch_tot: u64 = group_li.iter().map(|g| g.mismatch_cnt).sum();
  let pers_ok = !pers_probes.is_empty() && pers_probes.iter().all(|(_, p)| p.verified);
  let pers_detail = pers_probes
    .iter()
    .map(|(t, p)| format!("{t}:aof={},fsync={}", p.appendonly, p.appendfsync))
    .collect::<Vec<_>>()
    .join("; ");
  let tier_ok = !group_li.is_empty()
    && group_li.iter().all(|g| match g.spec.target {
      TargetKind::AnyDb => matches!(g.durability_tier, "strong_wal_local" | "quorum_3node"),
      TargetKind::Valkey | TargetKind::Redis => matches!(
        g.durability_tier,
        "competitor_aof_always" | "competitor_aof_everysec"
      ),
    });
  let leak = rss_trace.len() >= 3
    && rss_trace.windows(2).all(|w| w[1] > w[0])
    && rss_trace
      .last()
      .is_some_and(|&last| last > rss_trace[0].saturating_mul(2));
  vec![
    (
      "valkey_tcp_matrix_complete",
      group_li.len() == expected_cnt && !group_li.is_empty(),
      format!("{} of {expected_cnt} groups", group_li.len()),
    ),
    (
      "durability_tier_tagged",
      tier_ok,
      format!("{} tagged groups", group_li.len()),
    ),
    ("zero_errors", err_tot == 0, format!("err_cnt={err_tot}")),
    (
      "zero_payload_mismatches",
      mismatch_tot == 0,
      format!("mismatch_cnt={mismatch_tot}"),
    ),
    (
      "zero_connection_resets",
      reset_tot == 0,
      format!("conn_reset_cnt={reset_tot}"),
    ),
    ("valkey_persistence_verified", pers_ok, pers_detail),
    (
      "rss_no_monotonic_leak",
      !leak,
      format!("samples={} monotonic_2x_leak={leak}", rss_trace.len()),
    ),
  ]
}

/// Renders the `<out>-valkey-tcp.json` payload consumed by `docker/gate.py`.
pub(super) fn render_json(
  cfg: &CliCfg,
  git_sha: &str,
  group_li: &[GroupRow],
  checks: &[(&str, bool, String)],
  delta_li: &[MeterDelta],
) -> Result<String, String> {
  let mut root = Object::new();
  let ts = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_secs());
  root.insert("benchmark", "valkey_tcp");
  root.insert("title", "anydb valkey tcp benchmark");
  root.insert("git_sha", git_sha);
  root.insert("generated_unix_s", ts);
  let mismatch_tot: u64 = group_li.iter().map(|g| g.mismatch_cnt).sum();
  root.insert("mismatch_cnt", mismatch_tot);
  root.insert(
    "driver",
    if cfg.native_resp {
      "native_resp"
    } else {
      "memtier_benchmark"
    },
  );

  let mut params = Object::new();
  for (k, v) in [
    ("ops", cfg.ops as u64),
    ("warmup", cfg.warmup as u64),
    ("keys", cfg.keys as u64),
    ("repeats", cfg.repeats as u64),
  ] {
    params.insert(k, v);
  }
  for (k, li) in [
    ("sessions", &cfg.sessions_li),
    ("pipeline", &cfg.pipeline_li),
  ] {
    let mut arr = Array::new();
    for &n in li {
      arr.push(n as u64);
    }
    params.insert(k, arr);
  }
  let mut cmd_arr = Array::new();
  for &cmd in &cfg.cmd_li {
    cmd_arr.push(cmd.name());
  }
  params.insert("commands", cmd_arr);
  params.insert("durability_tier", cfg.report_durability_tier());
  params.insert("persistence_tier", cfg.persistence_tier);
  params.insert("topology_tier", cfg.topology_tier);
  params.insert("metering_enabled", cfg.metering);
  params.insert("competitor_only", cfg.anydb_addr.is_none());
  root.insert("params", params);

  let mut chk_arr = Array::new();
  for (name, passed, detail) in checks {
    let mut c = Object::new();
    c.insert("name", *name);
    c.insert("passed", *passed);
    c.insert("detail", detail.as_str());
    chk_arr.push(c.into_value());
  }
  root.insert("checks", chk_arr);

  let mut grp_arr = Array::new();
  for g in group_li {
    let mut o = Object::new();
    o.insert("target", g.spec.target.name());
    o.insert("durability_tier", g.durability_tier);
    o.insert("persistence_tier", cfg.persistence_tier);
    o.insert("topology_tier", cfg.topology_tier);
    o.insert("command", g.spec.cmd.name());
    o.insert("pipeline", g.spec.pipeline as u64);
    o.insert("sessions", g.spec.sessions as u64);
    for (idx, k) in ["qps", "p50_us", "p95_us", "p99_us", "p999_us"]
      .iter()
      .enumerate()
    {
      o.insert(*k, float_value(g.metrics[idx]));
    }
    o.insert(
      "peak_rss_byte",
      g.peak_rss_byte.map_or_else(Value::new_null, Value::new_u64),
    );
    o.insert(
      "competitor_qps_ratio",
      g.competitor_qps_ratio
        .map_or_else(Value::new_null, float_value),
    );
    o.insert(
      "redis_qps_ratio",
      g.redis_qps_ratio.map_or_else(Value::new_null, float_value),
    );
    o.insert("err_cnt", g.err_cnt);
    o.insert("conn_reset_cnt", g.conn_reset_cnt);
    o.insert("mismatch_cnt", g.mismatch_cnt);
    o.insert("appendonly", g.appendonly.as_str());
    o.insert("appendfsync", g.appendfsync.as_str());
    grp_arr.push(o.into_value());
  }
  root.insert("group_li", grp_arr);

  if !delta_li.is_empty() {
    let mut d_arr = Array::new();
    for d in delta_li {
      let mut o = Object::new();
      o.insert("scenario", d.scenario);
      o.insert("pipeline", d.pipeline as u64);
      o.insert("sessions", d.sessions as u64);
      o.insert("meter_qps", float_value(d.meter_qps));
      o.insert("tcp_qps", float_value(d.tcp_qps));
      o.insert("qps_ratio", float_value(d.qps_ratio));
      o.insert("meter_p99_us", float_value(d.meter_p99_us));
      o.insert("p99_ratio", float_value(d.p99_ratio));
      d_arr.push(o.into_value());
    }
    root.insert("metering_delta", d_arr);
  }
  to_string_pretty(&root.into_value()).map_err(|e| format!("json: {e}"))
}

/// Renders the human-readable `<out>-valkey-tcp.md` report.
pub(super) fn render_markdown(
  cfg: &CliCfg,
  git_sha: &str,
  group_li: &[GroupRow],
  checks: &[(&str, bool, String)],
  env_info: &EnvInfo,
) -> String {
  let mut out = String::new();
  let _ = writeln!(
    out,
    "# anydb valkey tcp benchmark\n\n- git_sha: `{git_sha}`\n- durability_tier: `{}`\n- persistence_tier: `{}`\n- topology_tier: `{}`\n- metering_enabled: `{}`\n- ops: `{}` warmup: `{}` keys: `{}` repeats: `{}`\n",
    cfg.report_durability_tier(),
    cfg.persistence_tier,
    cfg.topology_tier,
    cfg.metering,
    cfg.ops,
    cfg.warmup,
    cfg.keys,
    cfg.repeats
  );
  let _ = writeln!(
    out,
    "| target | durability | cmd | pipe | sess | qps | p50 us | p95 us | p99 us | p999 us | rss byte | vs valkey | vs redis |\n|---|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|"
  );
  for g in group_li {
    let rss = g
      .peak_rss_byte
      .map_or_else(|| String::from("n/a"), |v| v.to_string());
    let vk = g
      .competitor_qps_ratio
      .map_or_else(|| String::from("n/a"), |v| format!("{v:.3}x"));
    let rd = g
      .redis_qps_ratio
      .map_or_else(|| String::from("n/a"), |v| format!("{v:.3}x"));
    let _ = writeln!(
      out,
      "| {} | {} | {} | {} | {} | {:.1} | {:.1} | {:.1} | {:.1} | {:.1} | {} | {} | {} |",
      g.spec.target.name(),
      g.durability_tier,
      g.spec.cmd.name(),
      g.spec.pipeline,
      g.spec.sessions,
      g.metrics[0],
      g.metrics[1],
      g.metrics[2],
      g.metrics[3],
      g.metrics[4],
      rss,
      vk,
      rd
    );
  }
  let _ = writeln!(out, "\n## Assertions\n");
  for (name, passed, detail) in checks {
    let _ = writeln!(
      out,
      "- {} `{name}`: {detail}",
      if *passed { "PASS" } else { "FAIL" }
    );
  }
  let _ = writeln!(out);
  env_info.write_markdown(&mut out);
  out
}
