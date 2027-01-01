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
      --external-anydb-url <url> Optional Group B external AnyDB HTTP endpoint
      --pg-ref-url <url>         Optional Group C PostgreSQL reference HTTP endpoint
      --tidb-url <url>           Optional Group C TiDB HTTP endpoint
      --rustfs-url <url>         Optional Group C RustFS HTTP endpoint
      --valkey-url <url>         Optional Group C Valkey 9.2.2 HTTP endpoint
      --redis-url <url>          Optional Group C Redis HTTP endpoint
      --competitor <name=url>    Optional additional Group C named HTTP endpoint
      --deploy-url <url>         Optional admin deploy URL (POST /api/v1/worker/deploy)
      --bundle-json <path>       Optional ESM bundle JSON deployed before Group A
      --anydb-pid <pid>          Target anydbd PID for --trace-syscall
      --trace-syscall            Sample perf stat / bpftrace in steady window
      --persistence-tier <tier>  strong_always (default) or ref_everysec
      --topology-tier <tier>     single_node_wal (default) or three_node_quorum
      --workloads <csv>          pg_point_rw,s3_small_mid_rw,valkey_kv_lua,composite_biz
      --requests <n>             Measured requests per group
      --warmup <n>               Warm-up requests per group
      --concurrency <csv>        Concurrency levels (default 8,32,64)
      --payload-bytes <n>        S3 object payload size in bytes (default 4096)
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
}

/// Validated CLI configuration.
#[derive(Clone)]
pub(super) struct CliCfg {
  pub(super) json: bool,
  pub(super) trace_syscall: bool,
  pub(super) out: String,
  pub(super) persistence_tier: &'static str,
  pub(super) topology_tier: &'static str,
  pub(super) persistence_params: &'static str,
  pub(super) workload_mix: String,
  pub(super) workload_li: Vec<WorkloadKind>,
  pub(super) requests: usize,
  pub(super) warmup: usize,
  pub(super) concurrency_li: Vec<usize>,
  pub(super) payload_bytes: usize,
  pub(super) anydb_pid: Option<u32>,
  pub(super) deploy_url: Option<String>,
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

fn parse_named_competitor(raw: &str) -> Result<(String, String), String> {
  let (name, url) = raw
    .split_once('=')
    .ok_or_else(|| format!("--competitor '{raw}' must be formatted as name=url"))?;
  let name_clean = name.trim();
  let url_clean = url.trim();
  if name_clean.is_empty() || url_clean.is_empty() {
    return Err(String::from("--competitor name and url must not be empty"));
  }
  Ok((name_clean.to_owned(), url_clean.to_owned()))
}

/// Parses CLI options into [`CliCfg`], or `None` when help is requested.
pub(super) fn parse_cli() -> Result<Option<CliCfg>, String> {
  let mut args = env::args().skip(1);
  let (mut smoke, mut json, mut trace_syscall) = (false, false, false);
  let mut out = String::from(DEFAULT_OUT);
  let mut embedded_url = format!("http://{DEFAULT_HOST}:{DEFAULT_EMBEDDED_PORT}");
  let mut external_anydb_url = None;
  let mut comp_raw_li: Vec<(String, String)> = Vec::new();
  let (mut deploy_url, mut bundle_json, mut build_profile) = (None, None, None);
  let mut anydb_pid = None;
  let (mut persistence_tier, mut topology_tier) = ("strong_always", "single_node_wal");
  let (mut requests, mut warmup, mut payload_bytes) = (None, None, 4096_usize);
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
      "--external-anydb-url" => external_anydb_url = Some(val()?),
      "--pg-ref-url" => comp_raw_li.push((String::from("pg_ref"), val()?)),
      "--tidb-url" => comp_raw_li.push((String::from("tidb"), val()?)),
      "--rustfs-url" => comp_raw_li.push((String::from("rustfs"), val()?)),
      "--valkey-url" => comp_raw_li.push((String::from("valkey"), val()?)),
      "--redis-url" => comp_raw_li.push((String::from("redis"), val()?)),
      "--competitor" => comp_raw_li.push(parse_named_competitor(&val()?)?),
      "--deploy-url" => deploy_url = Some(val()?),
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
      "--persistence-tier" => {
        persistence_tier = match val()?.trim() {
          "strong_always" => "strong_always",
          "ref_everysec" => "ref_everysec",
          other => {
            return Err(format!(
              "unsupported --persistence-tier '{other}'; expected strong_always or ref_everysec"
            ));
          }
        };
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
      "--payload-bytes" => payload_bytes = num(val()?)?,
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
  if requests == 0 || payload_bytes == 0 || workload_li.is_empty() {
    return Err(String::from(
      "--requests, --payload-bytes must be positive and --workloads non-empty",
    ));
  }

  let mut target_li = vec![TargetSpec {
    group: GroupKind::EmbeddedWorker,
    competitor_name: String::from("anydb_worker"),
    endpoint: parse_http_url(&embedded_url)?,
  }];
  if let Some(url) = external_anydb_url {
    target_li.push(TargetSpec {
      group: GroupKind::ExternalTcpAnydb,
      competitor_name: String::from("anydb_tcp"),
      endpoint: parse_http_url(&url)?,
    });
  }
  for (name, url) in comp_raw_li {
    target_li.push(TargetSpec {
      group: GroupKind::ExternalTcpCompetitor,
      competitor_name: name,
      endpoint: parse_http_url(&url)?,
    });
  }

  let persistence_params = match persistence_tier {
    "strong_always" => {
      "pg:fsync=on,synchronous_commit=on;valkey/redis:appendonly=yes,appendfsync=always;rustfs:sync=always"
    }
    _ => {
      "pg:fsync=on,synchronous_commit=local;valkey/redis:appendonly=yes,appendfsync=everysec;rustfs:sync=everysec"
    }
  };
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
    persistence_tier,
    topology_tier,
    persistence_params,
    workload_mix,
    workload_li,
    requests,
    warmup,
    concurrency_li,
    payload_bytes,
    anydb_pid,
    deploy_url,
    bundle_json,
    build_profile,
    target_li,
  }))
}
