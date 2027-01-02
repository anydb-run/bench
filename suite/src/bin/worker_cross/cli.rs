//! Command line parser, URL/endpoint parser, and workload types for `worker_cross`.

use core::fmt::Display;
use std::{
  env,
  net::{SocketAddr, ToSocketAddrs},
};

use anydb_bench::tpcc::config::DEFAULT_HOST;

/// Default report stem (`<out>-worker-cross.{json,md}`).
const DEFAULT_OUT: &str = "target/worker-cross";
/// Default Worker HTTP data-plane port.
const DEFAULT_EMBEDDED_PORT: u16 = 8080;

/// Usage text printed on `-h` / `--help`.
pub(super) const USAGE: &str = "\
Usage: worker_cross [OPTIONS]

Measure EV1_07 cross-protocol Worker performance across:
  A: embedded_worker (zero loopback TCP)
  B: external_tcp_anydb (external HTTP service over TCP to anydbd)
  C: external_tcp_competitor (external HTTP service over TCP to PG/TiDB/RustFS/Valkey/Redis)

Options:
  -h, --help                     Show help and exit
      --smoke                    Use fast smoke sizing
      --json                     Print JSON instead of Markdown
      --out <base>               Output base path (default target/worker-cross)
      --embedded-url <url>       Group A Worker HTTP endpoint
      --tenant-id <n>            Group A Worker tenant id (default 1)
      --module <name>            Group A Worker module name (default worker_cross)
      --external-anydb-url <url> Optional Group B external AnyDB HTTP endpoint
      --pg-ref-url <url>         Optional Group C PostgreSQL reference HTTP endpoint
      --tidb-url <url>           Optional Group C TiDB HTTP endpoint
      --rustfs-url <url>         Optional Group C RustFS HTTP endpoint
      --valkey-url <url>         Optional Group C Valkey 9.2.2 HTTP endpoint
      --redis-url <url>          Optional Group C Redis HTTP endpoint
      --competitor <name=url>    Optional additional Group C named HTTP endpoint
      --deploy-url <url>         Optional admin deploy URL (POST /api/v1/worker/deploy)
      --admin-token <token>      Optional Bearer token for --deploy-url (or ANYDB_ADMIN_TOKEN)
      --bundle-json <path>       Optional ESM bundle JSON deployed before Group A
      --anydb-pid <pid>          Target anydbd PID for --trace-syscall
      --b-pid <pid>              Optional Group B process PID
      --c-pid <pid>              Optional Group C target PID for CPU/RSS/syscall trace
      --competitor-pid <name=pid> Per-competitor PID override for CPU/RSS/syscall trace
      --trace-syscall            Sample bpftrace/perf in steady window (required for zero_tcp_verified)
      --persistence-tier <tier>  strong_always (default) or ref_everysec
      --c-persistence-tier <t>   Override Group C persistence tier label
      --group-persistence <k=t>  Override persistence tier per group or competitor name
      --topology-tier <tier>     single_node_wal (default) or three_node_quorum
      --workloads <csv>          pg_point_rw,s3_small_mid_rw,valkey_kv_lua,composite_biz
      --requests <n>             Measured requests per group
      --warmup <n>               Warm-up requests per group
      --concurrency <csv>        Concurrency levels (default 8,32,64)
      --payload-bytes <csv>      S3 object payload size(s) in bytes (default 4096, e.g. 4096,65536)
      --s3-medium-bytes <n>      Optional medium S3 payload size in bytes (e.g. 65536)
      --build-profile <name>     Build profile metadata (perf, release, debug)
";

/// Three comparison groups defined by EV1_07.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum GroupKind {
  EmbeddedWorker,
  ExternalTcpAnydb,
  ExternalTcpCompetitor,
}

impl GroupKind {
  pub(super) const fn name(self) -> &'static str {
    match self {
      Self::EmbeddedWorker => "embedded_worker",
      Self::ExternalTcpAnydb => "external_tcp_anydb",
      Self::ExternalTcpCompetitor => "external_tcp_competitor",
    }
  }
}

/// Four standard cross-protocol workloads defined by EV1_07.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum WorkloadKind {
  PgPointRw,
  S3SmallMidRw,
  ValkeyKvLua,
  CompositeBiz,
}

impl WorkloadKind {
  pub(super) const ALL: [Self; 4] = [
    Self::PgPointRw,
    Self::S3SmallMidRw,
    Self::ValkeyKvLua,
    Self::CompositeBiz,
  ];

  pub(super) const fn name(self) -> &'static str {
    match self {
      Self::PgPointRw => "pg_point_rw",
      Self::S3SmallMidRw => "s3_small_mid_rw",
      Self::ValkeyKvLua => "valkey_kv_lua",
      Self::CompositeBiz => "composite_biz",
    }
  }

  pub(super) const fn id(self) -> u8 {
    self as u8
  }

  fn parse(raw: &str) -> Result<Self, String> {
    match raw.trim() {
      "pg_point_rw" => Ok(Self::PgPointRw),
      "s3_small_mid_rw" => Ok(Self::S3SmallMidRw),
      "valkey_kv_lua" => Ok(Self::ValkeyKvLua),
      "composite_biz" => Ok(Self::CompositeBiz),
      other => Err(format!("unknown workload '{other}'")),
    }
  }
}

/// Parsed HTTP endpoint target.
#[derive(Clone)]
pub(super) struct HttpEndpoint {
  pub(super) host: String,
  pub(super) port: u16,
  pub(super) base_path: String,
  pub(super) addr: SocketAddr,
}

/// Target specification in the comparison plan.
#[derive(Clone)]
pub(super) struct TargetSpec {
  pub(super) group: GroupKind,
  pub(super) competitor_name: String,
  pub(super) endpoint: HttpEndpoint,
  pub(super) pid: Option<u32>,
  pub(super) persistence_tier: &'static str,
  pub(super) persistence_params: &'static str,
  pub(super) supported_workloads: &'static [WorkloadKind],
}

impl TargetSpec {
  /// Returns the subset of `requested` workloads supported by this target.
  pub(super) fn effective_workloads(&self, requested: &[WorkloadKind]) -> Vec<WorkloadKind> {
    requested
      .iter()
      .copied()
      .filter(|w| self.supported_workloads.contains(w))
      .collect()
  }
}

/// Maps well-known single-protocol competitor names to their supported workload(s).
fn supported_for_competitor(name: &str) -> &'static [WorkloadKind] {
  const PG_ONLY: &[WorkloadKind] = &[WorkloadKind::PgPointRw];
  const S3_ONLY: &[WorkloadKind] = &[WorkloadKind::S3SmallMidRw];
  const VALKEY_ONLY: &[WorkloadKind] = &[WorkloadKind::ValkeyKvLua];
  match name {
    "pg_ref" | "tidb" => PG_ONLY,
    "rustfs" => S3_ONLY,
    "valkey" | "redis" => VALKEY_ONLY,
    _ => &WorkloadKind::ALL,
  }
}

/// Validated CLI configuration.
#[derive(Clone)]
pub(super) struct CliCfg {
  pub(super) json: bool,
  pub(super) trace_syscall: bool,
  pub(super) out: String,
  pub(super) tenant_id: u64,
  pub(super) module_name: String,
  pub(super) persistence_tier: &'static str,
  pub(super) topology_tier: &'static str,
  pub(super) persistence_params: &'static str,
  pub(super) workload_mix: String,
  pub(super) workload_li: Vec<WorkloadKind>,
  pub(super) requests: usize,
  pub(super) warmup: usize,
  pub(super) concurrency_li: Vec<usize>,
  pub(super) payload_bytes: usize,
  pub(super) s3_size_li: Vec<usize>,
  pub(super) deploy_url: Option<String>,
  pub(super) admin_token: Option<String>,
  pub(super) bundle_json: Option<String>,
  pub(super) build_profile: Option<String>,
  pub(super) target_li: Vec<TargetSpec>,
}

/// Formats any displayable error into `String`.
pub(super) fn err_s(err: impl Display) -> String {
  err.to_string()
}

/// Parses `http://host:port/path` or `host:port/path` into [`HttpEndpoint`].
pub(super) fn parse_http_url(raw: &str) -> Result<HttpEndpoint, String> {
  let trimmed = raw.trim();
  if trimmed.is_empty() {
    return Err(String::from("empty URL"));
  }
  let body = if let Some(rest) = trimmed.strip_prefix("http://") {
    rest
  } else if trimmed.contains("://") {
    return Err(format!(
      "unsupported URL scheme in '{trimmed}'; expected http://"
    ));
  } else {
    trimmed
  };
  let (authority, path_raw) = match body.split_once('/') {
    Some((auth, p)) => (auth, p),
    None => (body, ""),
  };
  let clean_path = path_raw.trim_end_matches('/');
  let base_path = if clean_path.is_empty() {
    String::new()
  } else {
    format!("/{clean_path}")
  };
  let (host, port) = if let Some(rest) = authority.strip_prefix('[') {
    let (h, after) = rest.split_once(']').ok_or("invalid IPv6 URL host")?;
    let p = match after.strip_prefix(':') {
      Some(ps) => ps.parse().map_err(|_| String::from("invalid port"))?,
      None if after.is_empty() => 80,
      None => return Err(String::from("invalid IPv6 URL authority")),
    };
    (h.to_owned(), p)
  } else if let Some((h, ps)) = authority.rsplit_once(':') {
    let p = ps.parse().map_err(|_| String::from("invalid port"))?;
    (if h.is_empty() { DEFAULT_HOST } else { h }.to_owned(), p)
  } else {
    (authority.to_owned(), 80)
  };
  if host.is_empty() {
    return Err(format!("empty host in '{trimmed}'"));
  }
  let addr = (host.as_str(), port)
    .to_socket_addrs()
    .map_err(|e| format!("resolve {host}:{port}: {e}"))?
    .next()
    .ok_or_else(|| format!("no address resolved for {host}:{port}"))?;
  Ok(HttpEndpoint {
    host,
    port,
    base_path,
    addr,
  })
}

fn parse_csv_usize(text: &str, flag: &str) -> Result<Vec<usize>, String> {
  let out: Vec<usize> = text
    .split(',')
    .map(|p| p.trim().parse().map_err(|e| format!("{flag}: {e}")))
    .collect::<Result<_, _>>()?;
  if out.is_empty() || out.contains(&0) {
    return Err(format!("{flag}: values must be positive"));
  }
  Ok(out)
}

fn parse_named_pair(raw: &str, flag: &str) -> Result<(String, String), String> {
  let (name, val) = raw
    .split_once('=')
    .ok_or_else(|| format!("{flag} '{raw}' must be formatted as name=value"))?;
  let name_clean = name.trim();
  let val_clean = val.trim();
  if name_clean.is_empty() || val_clean.is_empty() {
    return Err(format!("{flag} name and value must not be empty"));
  }
  Ok((name_clean.to_owned(), val_clean.to_owned()))
}

fn parse_tier(raw: &str, flag: &str) -> Result<&'static str, String> {
  match raw.trim() {
    "strong_always" => Ok("strong_always"),
    "ref_everysec" => Ok("ref_everysec"),
    other => Err(format!(
      "unsupported {flag} '{other}'; expected strong_always or ref_everysec"
    )),
  }
}

fn params_for_tier(tier: &str) -> &'static str {
  match tier {
    "strong_always" => {
      "pg:fsync=on,synchronous_commit=on;valkey/redis:appendonly=yes,appendfsync=always;rustfs:sync=always"
    }
    _ => {
      "pg:fsync=on,synchronous_commit=local;valkey/redis:appendonly=yes,appendfsync=everysec;rustfs:sync=everysec"
    }
  }
}

/// Parses CLI options into [`CliCfg`], or `None` when help is requested.
pub(super) fn parse_cli() -> Result<Option<CliCfg>, String> {
  let mut args = env::args().skip(1);
  let (mut smoke, mut json, mut trace_syscall) = (false, false, false);
  let mut out = String::from(DEFAULT_OUT);
  let mut embedded_url = format!("http://{DEFAULT_HOST}:{DEFAULT_EMBEDDED_PORT}");
  let (mut tenant_id, mut module_name) = (1_u64, String::from("worker_cross"));
  let mut external_anydb_url = None;
  let mut comp_raw_li: Vec<(String, String)> = Vec::new();
  let mut comp_pid_li: Vec<(String, u32)> = Vec::new();
  let mut group_pers_li: Vec<(String, &'static str)> = Vec::new();
  let (mut deploy_url, mut admin_token, mut bundle_json, mut build_profile) =
    (None, None, None, None);
  let (mut anydb_pid, mut b_pid, mut c_pid) = (None, None, None);
  let (mut persistence_tier, mut c_persistence_tier, mut topology_tier) =
    ("strong_always", None, "single_node_wal");
  let (mut requests, mut warmup) = (None, None);
  let (mut s3_size_li, mut s3_medium_bytes): (Option<Vec<usize>>, Option<usize>) = (None, None);
  let (mut concurrency_li, mut workload_li) = (None, None);

  while let Some(arg) = args.next() {
    let mut val = || {
      args
        .next()
        .ok_or_else(|| format!("missing value for {arg}"))
    };
    let num = |s: String| s.trim().parse::<usize>().map_err(|e| format!("{arg}: {e}"));
    match arg.as_str() {
      "-h" | "--help" => return Ok(None),
      "--smoke" => smoke = true,
      "--json" => json = true,
      "--trace-syscall" => trace_syscall = true,
      "--out" => out = val()?,
      "--embedded-url" => embedded_url = val()?,
      "--tenant-id" => {
        tenant_id = val()?
          .trim()
          .parse::<u64>()
          .map_err(|e| format!("--tenant-id: {e}"))?;
        if tenant_id == 0 {
          return Err(String::from("--tenant-id must be positive"));
        }
      }
      "--module" => {
        let m = val()?.trim().to_owned();
        if m.is_empty() || m.contains('/') {
          return Err(String::from("--module must be non-empty without '/'"));
        }
        module_name = m;
      }
      "--external-anydb-url" => external_anydb_url = Some(val()?),
      "--pg-ref-url" => comp_raw_li.push((String::from("pg_ref"), val()?)),
      "--tidb-url" => comp_raw_li.push((String::from("tidb"), val()?)),
      "--rustfs-url" => comp_raw_li.push((String::from("rustfs"), val()?)),
      "--valkey-url" => comp_raw_li.push((String::from("valkey"), val()?)),
      "--redis-url" => comp_raw_li.push((String::from("redis"), val()?)),
      "--competitor" => comp_raw_li.push(parse_named_pair(&val()?, "--competitor")?),
      "--deploy-url" => deploy_url = Some(val()?),
      "--admin-token" => admin_token = Some(val()?),
      "--bundle-json" => bundle_json = Some(val()?),
      "--build-profile" => build_profile = Some(val()?),
      "--anydb-pid" => {
        anydb_pid = Some(
          val()?
            .trim()
            .parse::<u32>()
            .map_err(|e| format!("--anydb-pid: {e}"))?,
        );
      }
      "--b-pid" => {
        b_pid = Some(
          val()?
            .trim()
            .parse::<u32>()
            .map_err(|e| format!("--b-pid: {e}"))?,
        );
      }
      "--c-pid" => {
        c_pid = Some(
          val()?
            .trim()
            .parse::<u32>()
            .map_err(|e| format!("--c-pid: {e}"))?,
        );
      }
      "--competitor-pid" => {
        let (k, v) = parse_named_pair(&val()?, "--competitor-pid")?;
        let pid = v
          .parse::<u32>()
          .map_err(|e| format!("--competitor-pid: {e}"))?;
        comp_pid_li.push((k, pid));
      }
      "--persistence-tier" => persistence_tier = parse_tier(&val()?, "--persistence-tier")?,
      "--c-persistence-tier" => {
        c_persistence_tier = Some(parse_tier(&val()?, "--c-persistence-tier")?);
      }
      "--group-persistence" => {
        let (k, v) = parse_named_pair(&val()?, "--group-persistence")?;
        group_pers_li.push((k, parse_tier(&v, "--group-persistence")?));
      }
      "--topology-tier" => {
        topology_tier = match val()?.trim() {
          "single_node_wal" => "single_node_wal",
          "three_node_quorum" => "three_node_quorum",
          other => {
            return Err(format!(
              "unsupported --topology-tier '{other}'; expected single_node_wal or three_node_quorum"
            ));
          }
        };
      }
      "--requests" => requests = Some(num(val()?)?),
      "--warmup" => warmup = Some(num(val()?)?),
      "--payload-bytes" => s3_size_li = Some(parse_csv_usize(&val()?, &arg)?),
      "--s3-medium-bytes" => s3_medium_bytes = Some(num(val()?)?),
      "--concurrency" => concurrency_li = Some(parse_csv_usize(&val()?, &arg)?),
      "--workloads" => {
        workload_li = Some(
          val()?
            .split(',')
            .map(WorkloadKind::parse)
            .collect::<Result<Vec<_>, _>>()?,
        );
      }
      _ => return Err(format!("unknown argument: {arg}")),
    }
  }

  let workload_li = workload_li.unwrap_or_else(|| WorkloadKind::ALL.to_vec());
  let requests = requests.unwrap_or(if smoke { 400 } else { 10_000 });
  let warmup = warmup.unwrap_or(if smoke { 40 } else { 500 });
  let concurrency_li =
    concurrency_li.unwrap_or_else(|| if smoke { vec![8] } else { vec![8, 32, 64] });
  let mut dedup_sizes = Vec::new();
  for sz in s3_size_li.unwrap_or_else(|| vec![4096]) {
    if !dedup_sizes.contains(&sz) {
      dedup_sizes.push(sz);
    }
  }
  if let Some(med) = s3_medium_bytes {
    if med == 0 {
      return Err(String::from("--s3-medium-bytes must be positive"));
    }
    if !dedup_sizes.contains(&med) {
      dedup_sizes.push(med);
    }
  }
  let payload_bytes = dedup_sizes[0];
  if requests == 0 || payload_bytes == 0 || workload_li.is_empty() {
    return Err(String::from(
      "--requests, --payload-bytes must be positive and --workloads non-empty",
    ));
  }

  let tier_for = |group: GroupKind, comp: &str| -> &'static str {
    if let Some((_, t)) = group_pers_li.iter().rfind(|(k, _)| k == comp) {
      return t;
    }
    if let Some((_, t)) = group_pers_li.iter().rfind(|(k, _)| k == group.name()) {
      return t;
    }
    if group == GroupKind::ExternalTcpCompetitor
      && let Some(t) = c_persistence_tier
    {
      return t;
    }
    persistence_tier
  };

  let mut embedded_ep = parse_http_url(&embedded_url)?;
  if !embedded_ep.base_path.starts_with("/w/") {
    let sub = embedded_ep.base_path.trim_end_matches('/');
    embedded_ep.base_path = format!("/w/{tenant_id}/{module_name}{sub}");
  }
  let emb_tier = tier_for(GroupKind::EmbeddedWorker, "anydb_worker");
  let mut target_li = vec![TargetSpec {
    group: GroupKind::EmbeddedWorker,
    competitor_name: String::from("anydb_worker"),
    endpoint: embedded_ep,
    pid: anydb_pid,
    persistence_tier: emb_tier,
    persistence_params: params_for_tier(emb_tier),
    supported_workloads: &WorkloadKind::ALL,
  }];
  if let Some(url) = external_anydb_url {
    let b_tier = tier_for(GroupKind::ExternalTcpAnydb, "anydb_tcp");
    target_li.push(TargetSpec {
      group: GroupKind::ExternalTcpAnydb,
      competitor_name: String::from("anydb_tcp"),
      endpoint: parse_http_url(&url)?,
      pid: b_pid.or(anydb_pid),
      persistence_tier: b_tier,
      persistence_params: params_for_tier(b_tier),
      supported_workloads: &WorkloadKind::ALL,
    });
  }
  for (name, url) in comp_raw_li {
    let cp = comp_pid_li
      .iter()
      .rfind(|(k, _)| k == &name)
      .map(|(_, p)| *p)
      .or(c_pid);
    let c_tier = tier_for(GroupKind::ExternalTcpCompetitor, &name);
    let supported_workloads = supported_for_competitor(&name);
    target_li.push(TargetSpec {
      group: GroupKind::ExternalTcpCompetitor,
      competitor_name: name,
      endpoint: parse_http_url(&url)?,
      pid: cp,
      persistence_tier: c_tier,
      persistence_params: params_for_tier(c_tier),
      supported_workloads,
    });
  }

  let admin_token =
    admin_token.or_else(|| env::var("ANYDB_ADMIN_TOKEN").ok().filter(|s| !s.is_empty()));
  let persistence_params = params_for_tier(persistence_tier);
  let workload_mix = if workload_li.len() == WorkloadKind::ALL.len() {
    String::from("all")
  } else {
    workload_li
      .iter()
      .map(|w| w.name())
      .collect::<Vec<_>>()
      .join(",")
  };

  Ok(Some(CliCfg {
    json,
    trace_syscall,
    out,
    tenant_id,
    module_name,
    persistence_tier,
    topology_tier,
    persistence_params,
    workload_mix,
    workload_li,
    requests,
    warmup,
    concurrency_li,
    payload_bytes,
    s3_size_li: dedup_sizes,
    deploy_url,
    admin_token,
    bundle_json,
    build_profile,
    target_li,
  }))
}
