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
      --competitor-only          Benchmark configured competitor endpoints without AnyDB
      --skip-anydb               Alias for --competitor-only
      --out <base>               Output base path (default target/valkey-tcp)
      --anydb-addr <host:port>   AnyDB Valkey TCP endpoint (empty or 'none' to skip)
      --valkey-addr <host:port>  Optional paired valkey-server 9.2.2 endpoint
      --redis-addr <host:port>   Optional paired redis-server endpoint
      --persistence-tier <tier>  strong_always (default) or ref_everysec
      --topology-tier <tier>     single_node_wal (default) or three_node_quorum
      --durability-tier <tier>   strong_wal_local, quorum_3node, competitor_aof_always, or competitor_aof_everysec
      --metering                 Enable metering mode and optional delta compare
      --valkey-meter-prev <path> Optional prior valkey-meter JSON path
      --native-resp              Use native hio async TCP RESP2 pipeline driver
      --memtier-bin <path>       Path to memtier_benchmark binary
      --auth <cred>              Fallback AUTH (<pass>, :<pass>, or <resource_id>:<token>)
      --anydb-auth <cred>        AnyDB Valkey AUTH (<resource_id>:<token>, or ANYDB_VALKEY_AUTH)
      --competitor-auth <cred>   Competitor AUTH password (or VALKEY_COMPETITOR_AUTH)
      --valkey-auth <cred>       Override AUTH for --valkey-addr (or VALKEY_PASSWORD)
      --redis-auth <cred>        Override AUTH for --redis-addr (or REDIS_PASSWORD)
      --ops <n>                  Measured operations per group
      --warmup <n>               Warm-up operations per group
      --sessions <csv>           Session list (default 8,32,64)
      --pipeline <csv>           Pipeline depth list (default 1,16,64)
      --commands <csv>           GET,SET,INCR,DEL,EXISTS,TTL,HSET,HGET,LPUSH,ZADD,EVALSHA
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
  Del,
  Exists,
  Ttl,
  Hset,
  Hget,
  Lpush,
  Zadd,
  Evalsha,
}

impl CmdKind {
  /// Full default command matrix.
  pub(super) const ALL: [Self; 11] = [
    Self::Get,
    Self::Set,
    Self::Incr,
    Self::Del,
    Self::Exists,
    Self::Ttl,
    Self::Hset,
    Self::Hget,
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
      Self::Del => "DEL",
      Self::Exists => "EXISTS",
      Self::Ttl => "TTL",
      Self::Hset => "HSET",
      Self::Hget => "HGET",
      Self::Lpush => "LPUSH",
      Self::Zadd => "ZADD",
      Self::Evalsha => "EVALSHA",
    }
  }

  /// Key namespace prefix used for this workload.
  pub(super) const fn key_prefix(self) -> &'static str {
    match self {
      Self::Get | Self::Set | Self::Exists => "vk:",
      Self::Del => "vk:del:",
      Self::Ttl => "vk:ttl:",
      Self::Incr => "vk:cnt:",
      Self::Hset | Self::Hget => "vk:h:",
      Self::Lpush => "vk:l:",
      Self::Zadd => "vk:z:",
      Self::Evalsha => "vk:lua:",
    }
  }

  /// Parses one command token case-insensitively.
  fn parse(raw: &str) -> Result<Self, String> {
    match raw.trim().to_ascii_uppercase().as_str() {
      "GET" => Ok(Self::Get),
      "SET" => Ok(Self::Set),
      "INCR" => Ok(Self::Incr),
      "DEL" => Ok(Self::Del),
      "EXISTS" => Ok(Self::Exists),
      "TTL" => Ok(Self::Ttl),
      "HSET" => Ok(Self::Hset),
      "HGET" => Ok(Self::Hget),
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

/// Parsed Redis/Valkey `AUTH` credential.
#[derive(Clone)]
pub(super) enum AuthSpec {
  /// Single-argument `AUTH <password>` (used by `valkey-server` / `redis-server`).
  Single(String),
  /// Two-argument `AUTH <resource_id_or_user> <token_or_password>` (required by AnyDB Valkey).
  Pair { user: String, pass: String },
}

impl AuthSpec {
  /// Formats the credential for `memtier_benchmark -a` (`<user>:<pass>` or `:<pass>`).
  pub(super) fn to_memtier_arg(&self) -> String {
    match self {
      Self::Single(pass) => {
        if pass.contains(':') {
          format!(":{pass}")
        } else {
          pass.clone()
        }
      }
      Self::Pair { user, pass } => format!("{user}:{pass}"),
    }
  }
}

/// Validated CLI configuration.
#[derive(Clone)]
pub(super) struct CliCfg {
  pub(super) json: bool,
  pub(super) native_resp: bool,
  pub(super) metering: bool,
  pub(super) out: String,
  pub(super) anydb_addr: Option<String>,
  pub(super) valkey_addr: Option<String>,
  pub(super) redis_addr: Option<String>,
  pub(super) auth_anydb: Option<AuthSpec>,
  pub(super) auth_valkey: Option<AuthSpec>,
  pub(super) auth_redis: Option<AuthSpec>,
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

impl CliCfg {
  /// Returns the credential configured for `target`, if any.
  pub(super) fn auth_for(&self, target: TargetKind) -> Option<&AuthSpec> {
    match target {
      TargetKind::AnyDb => self.auth_anydb.as_ref(),
      TargetKind::Valkey => self.auth_valkey.as_ref(),
      TargetKind::Redis => self.auth_redis.as_ref(),
    }
  }

  /// Explicit report-level durability tier tag emitted in `params.durability_tier`.
  pub(super) fn report_durability_tier(&self) -> &'static str {
    if self.anydb_addr.is_none() {
      return match self.persistence_tier {
        "ref_everysec" => "competitor_aof_everysec",
        _ => "competitor_aof_always",
      };
    }
    match (self.persistence_tier, self.topology_tier) {
      ("ref_everysec", _) => "competitor_aof_everysec",
      (_, "three_node_quorum") => "quorum_3node",
      _ => "strong_wal_local",
    }
  }

  /// Explicit per-target durability tier tag emitted in each `group_li` entry.
  pub(super) fn group_durability_tier(
    &self,
    target: TargetKind,
    appendfsync: &str,
  ) -> &'static str {
    match target {
      TargetKind::AnyDb => match self.topology_tier {
        "three_node_quorum" => "quorum_3node",
        _ => "strong_wal_local",
      },
      TargetKind::Valkey | TargetKind::Redis => match appendfsync {
        "everysec" => "competitor_aof_everysec",
        _ => "competitor_aof_always",
      },
    }
  }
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

fn parse_auth_spec(raw: &str, flag: &str) -> Result<AuthSpec, String> {
  if let Some(pass) = raw.strip_prefix(':') {
    if pass.is_empty() {
      return Err(format!("{flag}: password after ':' must not be empty"));
    }
    return Ok(AuthSpec::Single(pass.to_owned()));
  }
  if let Some((user, pass)) = raw.split_once(':') {
    if user.is_empty() || pass.is_empty() {
      return Err(format!(
        "{flag}: expected <resource_id>:<token> with non-empty user and token"
      ));
    }
    return Ok(AuthSpec::Pair {
      user: user.to_owned(),
      pass: pass.to_owned(),
    });
  }
  if raw.is_empty() {
    return Err(format!("{flag}: credential must not be empty"));
  }
  Ok(AuthSpec::Single(raw.to_owned()))
}

fn env_auth(name: &str) -> Result<Option<AuthSpec>, String> {
  match env::var(name) {
    Ok(v) if !v.is_empty() => parse_auth_spec(&v, name).map(Some),
    _ => Ok(None),
  }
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

type DurabilitySpec = (&'static str, Option<&'static str>);

fn parse_durability_flag(raw: &str) -> Result<DurabilitySpec, String> {
  match raw.trim() {
    "strong_wal_local" => Ok(("strong_always", Some("single_node_wal"))),
    "quorum_3node" => Ok(("strong_always", Some("three_node_quorum"))),
    "competitor_aof_always" => Ok(("strong_always", None)),
    "competitor_aof_everysec" => Ok(("ref_everysec", None)),
    other => Err(format!(
      "unsupported --durability-tier '{other}'; expected strong_wal_local, quorum_3node, competitor_aof_always, or competitor_aof_everysec"
    )),
  }
}

/// Parses process arguments into [`CliCfg`], or `None` on `-h` / `--help`.
pub(super) fn parse_cli() -> Result<Option<CliCfg>, String> {
  let mut args = env::args().skip(1);
  let (mut smoke, mut json, mut native_resp, mut metering, mut competitor_only) =
    (false, false, false, false, false);
  let (mut out, mut anydb_addr, mut anydb_addr_explicit) = (
    String::from(DEFAULT_OUT),
    Some(format!("{DEFAULT_HOST}:{DEFAULT_PORT}")),
    false,
  );
  let (mut valkey_addr, mut redis_addr) = (None, None);
  let (mut shared_auth, mut anydb_auth, mut comp_auth, mut valkey_auth, mut redis_auth) =
    (None, None, None, None, None);
  let (mut memtier_bin, mut meter_prev, mut build_profile) = (None, None, None);
  let (mut persistence_opt, mut topology_opt, mut durability_opt) = (None, None, None);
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
      "--competitor-only" | "--skip-anydb" => competitor_only = true,
      "--native-resp" => native_resp = true,
      "--metering" => metering = true,
      "--out" => out = val()?,
      "--anydb-addr" => {
        let raw = val()?;
        anydb_addr_explicit = true;
        let trimmed = raw.trim();
        anydb_addr = if trimmed.is_empty() || trimmed.eq_ignore_ascii_case("none") {
          None
        } else {
          Some(trimmed.to_owned())
        };
      }
      "--valkey-addr" => valkey_addr = Some(val()?),
      "--redis-addr" => redis_addr = Some(val()?),
      "--auth" => shared_auth = Some(parse_auth_spec(&val()?, "--auth")?),
      "--anydb-auth" => anydb_auth = Some(parse_auth_spec(&val()?, "--anydb-auth")?),
      "--competitor-auth" => comp_auth = Some(parse_auth_spec(&val()?, "--competitor-auth")?),
      "--valkey-auth" => valkey_auth = Some(parse_auth_spec(&val()?, "--valkey-auth")?),
      "--redis-auth" => redis_auth = Some(parse_auth_spec(&val()?, "--redis-auth")?),
      "--memtier-bin" => memtier_bin = Some(PathBuf::from(val()?)),
      "--valkey-meter-prev" => meter_prev = Some(val()?),
      "--build-profile" => build_profile = Some(val()?),
      "--persistence-tier" => {
        persistence_opt = Some(match val()?.trim() {
          "strong_always" => "strong_always",
          "ref_everysec" => "ref_everysec",
          other => {
            return Err(format!(
              "unsupported --persistence-tier '{other}'; expected strong_always or ref_everysec"
            ));
          }
        });
      }
      "--topology-tier" => {
        topology_opt = Some(match val()?.trim() {
          "single_node_wal" => "single_node_wal",
          "three_node_quorum" => "three_node_quorum",
          other => {
            return Err(format!(
              "unsupported --topology-tier '{other}'; expected single_node_wal or three_node_quorum"
            ));
          }
        });
      }
      "--durability-tier" => durability_opt = Some(parse_durability_flag(&val()?)?),
      "--ops" => ops = Some(num(val()?)?),
      "--warmup" => warmup = Some(num(val()?)?),
      "--keys" => keys = Some(num(val()?)?),
      "--repeats" => repeats = Some(num(val()?)?),
      "--sessions" => sessions_li = Some(parse_csv_usize(&val()?, &arg)?),
      "--pipeline" => pipeline_li = Some(parse_csv_usize(&val()?, &arg)?),
      "--commands" => {
        let mut parsed = Vec::new();
        for tok in val()?.split(',') {
          let cmd = CmdKind::parse(tok)?;
          if !parsed.contains(&cmd) {
            parsed.push(cmd);
          }
        }
        cmd_li = Some(parsed);
      }
      _ => return Err(format!("unknown argument: {arg}")),
    }
  }

  let mut persistence_tier = "strong_always";
  let mut topology_tier = "single_node_wal";
  if let Some(p) = persistence_opt {
    persistence_tier = p;
  }
  if let Some(t) = topology_opt {
    topology_tier = t;
  }
  if let Some((d_pers, d_topo)) = durability_opt {
    if let Some(p) = persistence_opt
      && p != d_pers
    {
      return Err(format!(
        "--durability-tier requires persistence '{d_pers}', conflicts with --persistence-tier '{p}'"
      ));
    }
    if let (Some(dt), Some(t)) = (d_topo, topology_opt)
      && t != dt
    {
      return Err(format!(
        "--durability-tier requires topology '{dt}', conflicts with --topology-tier '{t}'"
      ));
    }
    persistence_tier = d_pers;
    if let Some(dt) = d_topo {
      topology_tier = dt;
    }
  }

  if competitor_only {
    if anydb_addr_explicit && anydb_addr.is_some() {
      return Err(String::from(
        "--competitor-only conflicts with non-empty --anydb-addr",
      ));
    }
    anydb_addr = None;
  }
  if anydb_addr.is_none() && valkey_addr.is_none() && redis_addr.is_none() {
    return Err(String::from(
      "at least one endpoint (--anydb-addr, --valkey-addr, or --redis-addr) is required",
    ));
  }

  let auth_anydb = anydb_auth
    .or(env_auth("ANYDB_VALKEY_AUTH")?)
    .or(env_auth("ANYDB_VALKEY_PASSWORD")?)
    .or_else(|| shared_auth.clone());
  let auth_valkey = valkey_auth
    .or_else(|| comp_auth.clone())
    .or_else(|| shared_auth.clone())
    .or(env_auth("VALKEY_AUTH")?)
    .or(env_auth("VALKEY_COMPETITOR_AUTH")?)
    .or(env_auth("VALKEY_PASSWORD")?);
  let auth_redis = redis_auth
    .or(comp_auth)
    .or(shared_auth)
    .or(env_auth("REDIS_AUTH")?)
    .or(env_auth("VALKEY_COMPETITOR_AUTH")?)
    .or(env_auth("REDIS_PASSWORD")?);
  let mut cfg = CliCfg {
    json,
    native_resp,
    metering,
    out,
    anydb_addr,
    valkey_addr,
    redis_addr,
    auth_anydb,
    auth_valkey,
    auth_redis,
    memtier_bin,
    meter_prev,
    build_profile,
    persistence_tier,
    topology_tier,
    ops: if smoke { 500 } else { 10_000 },
    warmup: if smoke { 50 } else { 500 },
    sessions_li: if smoke { vec![8] } else { vec![8, 32, 64] },
    pipeline_li: if smoke { vec![1, 16] } else { vec![1, 16, 64] },
    cmd_li: CmdKind::ALL.to_vec(),
    keys: if smoke { 1_000 } else { 10_000 },
    repeats: if smoke { 1 } else { 3 },
  };
  if let Some(v) = ops {
    cfg.ops = v;
  }
  if let Some(v) = warmup {
    cfg.warmup = v;
  }
  if let Some(v) = sessions_li {
    cfg.sessions_li = v;
  }
  if let Some(v) = pipeline_li {
    cfg.pipeline_li = v;
  }
  if let Some(v) = cmd_li {
    cfg.cmd_li = v;
  }
  if let Some(v) = keys {
    cfg.keys = v;
  }
  if let Some(v) = repeats {
    cfg.repeats = v;
  }
  if cfg.ops == 0 || cfg.keys == 0 || cfg.repeats == 0 || cfg.cmd_li.is_empty() {
    return Err(String::from(
      "--ops, --keys, --repeats must be positive and --commands non-empty",
    ));
  }
  Ok(Some(cfg))
}
