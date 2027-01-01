//! Command line parser and endpoint resolution for `valkey_tcp`.

use core::fmt::Display;
use std::{
  env,
  net::{SocketAddr, ToSocketAddrs},
  path::PathBuf,
};

use anydb_bench::tpcc::config::DEFAULT_HOST;

/// Default report base path.
const DEFAULT_OUT: &str = "target/valkey-tcp";
/// Default Valkey/Redis TCP port.
const DEFAULT_PORT: u16 = 6379;

/// Usage text printed on `-h` / `--help`.
pub(super) const USAGE: &str = "\
Usage: valkey_tcp [OPTIONS]

Run paired or standalone Valkey TCP (:6379) benchmarks via memtier_benchmark
or native hio RESP2 pipelines and emit <out>-valkey-tcp.{json,md}.

Options:
  -h, --help                     Show help and exit
      --smoke                    Use fast smoke sizing
      --json                     Print JSON instead of Markdown
      --out <base>               Output base path (default target/valkey-tcp)
      --anydb-addr <host:port>   AnyDB Valkey TCP endpoint
      --valkey-addr <host:port>  Optional paired valkey-server 9.2.2 endpoint
      --redis-addr <host:port>   Optional paired redis-server endpoint
      --persistence-tier <tier>  strong_always (default) or ref_everysec
      --topology-tier <tier>     single_node_wal (default) or three_node_quorum
      --metering                 Enable metering mode and optional delta compare
      --valkey-meter-prev <path> Optional prior valkey-meter JSON path
      --native-resp              Use native hio async TCP RESP2 pipeline driver
      --memtier-bin <path>       Path to memtier_benchmark binary
      --auth <secret>            Optional AUTH password (or VALKEY_PASSWORD env)
      --ops <n>                  Measured operations per group
      --warmup <n>               Warm-up operations per group
      --sessions <csv>           Session list (default 8,32,64)
      --pipeline <csv>           Pipeline depth list (default 1,16,64)
      --commands <csv>           GET,SET,INCR,HSET,LPUSH,ZADD,EVALSHA
      --keys <n>                 Keyspace cardinality
      --repeats <n>              Repetitions per matrix point
      --build-profile <name>     Build profile metadata (perf, release, debug)
";

/// Exercised Valkey/Redis commands.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum CmdKind {
  Get,
  Set,
  Incr,
  Hset,
  Lpush,
  Zadd,
  Evalsha,
}

impl CmdKind {
  /// Full default command matrix.
  pub(super) const ALL: [Self; 7] = [
    Self::Get,
    Self::Set,
    Self::Incr,
    Self::Hset,
    Self::Lpush,
    Self::Zadd,
    Self::Evalsha,
  ];

  /// Uppercase protocol command name.
  pub(super) const fn name(self) -> &'static str {
    match self {
      Self::Get => "GET",
      Self::Set => "SET",
      Self::Incr => "INCR",
      Self::Hset => "HSET",
      Self::Lpush => "LPUSH",
      Self::Zadd => "ZADD",
      Self::Evalsha => "EVALSHA",
    }
  }

  /// Parses one command token case-insensitively.
  fn parse(raw: &str) -> Result<Self, String> {
    match raw.trim().to_ascii_uppercase().as_str() {
      "GET" => Ok(Self::Get),
      "SET" => Ok(Self::Set),
      "INCR" => Ok(Self::Incr),
      "HSET" => Ok(Self::Hset),
      "LPUSH" => Ok(Self::Lpush),
      "ZADD" => Ok(Self::Zadd),
      "EVALSHA" => Ok(Self::Evalsha),
      other => Err(format!("unknown command '{other}'")),
    }
  }
}

/// Compared endpoint roles covered by `valkey_tcp`.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum TargetKind {
  AnyDb,
  Valkey,
  Redis,
}

impl TargetKind {
  /// Canonical target label emitted in JSON and Markdown reports.
  pub(super) const fn name(self) -> &'static str {
    match self {
      Self::AnyDb => "anydb",
      Self::Valkey => "valkey_9_2_2",
      Self::Redis => "redis_server",
    }
  }
}

/// Resolved TCP target endpoint.
#[derive(Clone)]
pub(super) struct Endpoint {
  pub(super) host: String,
  pub(super) port: u16,
  pub(super) addr: SocketAddr,
}

/// Validated CLI configuration.
#[derive(Clone)]
pub(super) struct CliCfg {
  pub(super) json: bool,
  pub(super) native_resp: bool,
  pub(super) metering: bool,
  pub(super) out: String,
  pub(super) anydb_addr: String,
  pub(super) valkey_addr: Option<String>,
  pub(super) redis_addr: Option<String>,
  pub(super) auth: Option<String>,
  pub(super) memtier_bin: Option<PathBuf>,
  pub(super) meter_prev: Option<String>,
  pub(super) build_profile: Option<String>,
  pub(super) persistence_tier: &'static str,
  pub(super) topology_tier: &'static str,
  pub(super) ops: usize,
  pub(super) warmup: usize,
  pub(super) sessions_li: Vec<usize>,
  pub(super) pipeline_li: Vec<usize>,
  pub(super) cmd_li: Vec<CmdKind>,
  pub(super) keys: usize,
  pub(super) repeats: usize,
}

/// Formats any displayable error into `String`.
pub(super) fn err_s(err: impl Display) -> String {
  err.to_string()
}

/// Parses `host:port`, `[ipv6]:port`, or bare `host` into [`Endpoint`].
pub(super) fn parse_endpoint(raw: &str) -> Result<Endpoint, String> {
  let trimmed = raw.trim();
  let (host, port) = if let Some(rest) = trimmed.strip_prefix('[') {
    let (h, after) = rest.split_once(']').ok_or("invalid IPv6 address")?;
    let p = match after.strip_prefix(':') {
      Some(ps) => ps.parse().map_err(|_| String::from("invalid port"))?,
      None if after.is_empty() => DEFAULT_PORT,
      None => return Err(String::from("invalid IPv6 endpoint")),
    };
    (h.to_owned(), p)
  } else if let Some((h, ps)) = trimmed.rsplit_once(':') {
    let p = ps.parse().map_err(|_| String::from("invalid port"))?;
    (if h.is_empty() { DEFAULT_HOST } else { h }.to_owned(), p)
  } else {
    (
      if trimmed.is_empty() {
        DEFAULT_HOST
      } else {
        trimmed
      }
      .to_owned(),
      DEFAULT_PORT,
    )
  };
  let addr = (host.as_str(), port)
    .to_socket_addrs()
    .map_err(|e| format!("resolve {host}:{port}: {e}"))?
    .next()
    .ok_or_else(|| format!("no address resolved for {host}:{port}"))?;
  Ok(Endpoint { host, port, addr })
}

/// Locates `memtier_benchmark` from CLI override, `MEMTIER_BIN`, `bin/`, or `PATH`.
pub(super) fn resolve_memtier(explicit: Option<PathBuf>) -> Option<PathBuf> {
  if let Some(p) = explicit {
    return p.is_file().then_some(p);
  }
  if let Ok(p) = env::var("MEMTIER_BIN").map(PathBuf::from)
    && p.is_file()
  {
    return Some(p);
  }
  let local = PathBuf::from("bin/memtier_benchmark");
  if local.is_file() {
    return Some(local);
  }
  env::split_paths(&env::var_os("PATH")?)
    .map(|dir| dir.join("memtier_benchmark"))
    .find(|p| p.is_file())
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

/// Parses process arguments into [`CliCfg`], or `None` on `-h` / `--help`.
pub(super) fn parse_cli() -> Result<Option<CliCfg>, String> {
  let mut args = env::args().skip(1);
  let (mut smoke, mut json, mut native_resp, mut metering) = (false, false, false, false);
  let (mut out, mut anydb_addr) = (
    String::from(DEFAULT_OUT),
    format!("{DEFAULT_HOST}:{DEFAULT_PORT}"),
  );
  let (mut valkey_addr, mut redis_addr, mut auth) = (None, None, None);
  let (mut memtier_bin, mut meter_prev, mut build_profile) = (None, None, None);
  let (mut persistence_tier, mut topology_tier) = ("strong_always", "single_node_wal");
  let (mut ops, mut warmup, mut keys, mut repeats) = (None, None, None, None);
  let (mut sessions_li, mut pipeline_li, mut cmd_li) = (None, None, None);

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
      "--native-resp" => native_resp = true,
      "--metering" => metering = true,
      "--out" => out = val()?,
      "--anydb-addr" => anydb_addr = val()?,
      "--valkey-addr" => valkey_addr = Some(val()?),
      "--redis-addr" => redis_addr = Some(val()?),
      "--auth" => auth = Some(val()?),
      "--memtier-bin" => memtier_bin = Some(PathBuf::from(val()?)),
      "--valkey-meter-prev" => meter_prev = Some(val()?),
      "--build-profile" => build_profile = Some(val()?),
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
      "--ops" => ops = Some(num(val()?)?),
      "--warmup" => warmup = Some(num(val()?)?),
      "--keys" => keys = Some(num(val()?)?),
      "--repeats" => repeats = Some(num(val()?)?),
      "--sessions" => sessions_li = Some(parse_csv_usize(&val()?, &arg)?),
      "--pipeline" => pipeline_li = Some(parse_csv_usize(&val()?, &arg)?),
      "--commands" => {
        cmd_li = Some(
          val()?
            .split(',')
            .map(CmdKind::parse)
            .collect::<Result<Vec<_>, _>>()?,
        );
      }
      _ => return Err(format!("unknown argument: {arg}")),
    }
  }
  let auth = auth.or_else(|| {
    env::var("ANYDB_VALKEY_PASSWORD")
      .or_else(|_| env::var("VALKEY_PASSWORD"))
      .ok()
      .filter(|s| !s.is_empty())
  });
  let cfg = CliCfg {
    json,
    native_resp,
    metering,
    out,
    anydb_addr,
    valkey_addr,
    redis_addr,
    auth,
    memtier_bin,
    meter_prev,
    build_profile,
    persistence_tier,
    topology_tier,
    ops: ops.unwrap_or(if smoke { 500 } else { 10_000 }),
    warmup: warmup.unwrap_or(if smoke { 50 } else { 500 }),
    sessions_li: sessions_li.unwrap_or_else(|| if smoke { vec![8] } else { vec![8, 32, 64] }),
    pipeline_li: pipeline_li.unwrap_or_else(|| if smoke { vec![1, 16] } else { vec![1, 16, 64] }),
    cmd_li: cmd_li.unwrap_or_else(|| CmdKind::ALL.to_vec()),
    keys: keys.unwrap_or(if smoke { 1_000 } else { 10_000 }),
    repeats: repeats.unwrap_or(if smoke { 1 } else { 3 }),
  };
  if cfg.ops == 0 || cfg.keys == 0 || cfg.repeats == 0 || cfg.cmd_li.is_empty() {
    return Err(String::from(
      "--ops, --keys, --repeats must be positive and --commands non-empty",
    ));
  }
  Ok(Some(cfg))
}
