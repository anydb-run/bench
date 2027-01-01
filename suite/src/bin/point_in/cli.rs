//! Command line parser for the `point_in` PostgreSQL benchmark runner.

use std::env;

use anydb_bench::{
  clickbench::client::ClientCfg,
  persistence::PersistenceTier,
  target::Target,
  tpcc::config::{DEFAULT_ANYDB_DB, DEFAULT_ANYDB_PASSWORD, DEFAULT_ANYDB_USER, DEFAULT_HOST},
};

/// Default dataset row count.
const DEFAULT_ROWS: usize = 10_000;
/// Default measured operation count per `IN` size.
const DEFAULT_OPS: usize = 1_000;
/// Default warm-up operation count per `IN` size.
const DEFAULT_WARMUP: usize = 100;
/// Default `IN`-list sizes covering single-key, batch and fallback thresholds.
const DEFAULT_IN_SIZES: [usize; 7] = [1, 4, 16, 64, 256, 1_024, 1_025];
/// Default connect, read and write timeout in seconds.
const DEFAULT_TIMEOUT_S: u64 = 30;

/// Usage text printed on `-h` / `--help`.
pub(super) const USAGE: &str = "\
Usage: point_in [OPTIONS]

Benchmark PostgreSQL v3 extended-protocol parameterized point lookups and IN
lists (Parse / Bind / Execute / Sync) against the prepared PointSelectFastPlan
path.

Options:
  -h, --help                Show this help message and exit
      --endpoint <addr>     Target host:port, [ipv6]:port, or postgres:// URI
                            (default 127.0.0.1:5432)
      --rows <n>            Rows seeded in point_in_bench (default 10000)
      --ops <n>             Measured operations per IN size (default 1000)
      --warmup <n>          Warm-up operations per IN size (default 100)
      --in-sizes <csv>      Comma-separated IN-list sizes
                            (default 1,4,16,64,256,1024,1025)
      --explicit-txn        Run each size inside one BEGIN ... COMMIT block
      --unique-idx          Probe a unique secondary index instead of primary key
      --json <path>         Write JSON report to <path>
      --user <name>         Login user (overrides env/URI/default)
      --password <secret>   Login password (overrides env/URI/default)
      --db <name>           Database name (overrides env/URI/default)
      --persistence-tier <t>  strong_always (default) or ref_everysec
";

/// Parsed CLI action.
pub(super) enum CliAction {
  /// Print usage and exit zero.
  Help,
  /// Execute the benchmark with the parsed configuration.
  Run(Box<CliConfig>),
}

/// Validated benchmark configuration.
pub(super) struct CliConfig {
  /// PostgreSQL connection configuration.
  pub(super) pg: ClientCfg,
  /// Seeded table row count.
  pub(super) rows: usize,
  /// Measured operations per `IN` size.
  pub(super) ops: usize,
  /// Warm-up operations per `IN` size.
  pub(super) warmup: usize,
  /// `IN`-list sizes to measure in order.
  pub(super) in_size_li: Vec<usize>,
  /// Whether to run warmup and measured operations inside one `BEGIN`/`COMMIT`.
  pub(super) explicit_txn: bool,
  /// Whether to probe a secondary unique index instead of the primary key.
  pub(super) unique_idx: bool,
  /// Optional path for the JSON output file.
  pub(super) json_path: Option<String>,
  /// Declared durability tier enforced before seeding/measuring.
  pub(super) persistence_tier: PersistenceTier,
}

/// Parses process arguments into [`CliAction`].
pub(super) fn parse_cli() -> Result<CliAction, String> {
  let raw_li: Vec<String> = env::args().skip(1).collect();
  let mut help = false;
  let mut endpoint = String::new();
  let mut rows = DEFAULT_ROWS;
  let mut ops = DEFAULT_OPS;
  let mut warmup = DEFAULT_WARMUP;
  let mut in_size_li = DEFAULT_IN_SIZES.to_vec();
  let mut explicit_txn = false;
  let mut unique_idx = false;
  let mut json_path = None;
  let mut user_override = None;
  let mut password_override = None;
  let mut db_override = None;
  let mut persistence_tier = PersistenceTier::StrongAlways;

  let mut idx = 0;
  while idx < raw_li.len() {
    let arg = raw_li[idx].as_str();
    match arg {
      "-h" | "--help" => {
        help = true;
        break;
      }
      "--endpoint" => endpoint = take_value(&raw_li, &mut idx, arg)?,
      "--rows" => rows = parse_usize(&take_value(&raw_li, &mut idx, arg)?, arg)?,
      "--ops" => ops = parse_usize(&take_value(&raw_li, &mut idx, arg)?, arg)?,
      "--warmup" => warmup = parse_usize(&take_value(&raw_li, &mut idx, arg)?, arg)?,
      "--in-sizes" => {
        in_size_li = parse_in_sizes(&take_value(&raw_li, &mut idx, arg)?, arg)?;
      }
      "--explicit-txn" => explicit_txn = true,
      "--unique-idx" => unique_idx = true,
      "--json" => json_path = Some(take_value(&raw_li, &mut idx, arg)?),
      "--user" => user_override = Some(take_value(&raw_li, &mut idx, arg)?),
      "--password" => password_override = Some(take_value(&raw_li, &mut idx, arg)?),
      "--db" => db_override = Some(take_value(&raw_li, &mut idx, arg)?),
      "--persistence-tier" => {
        persistence_tier = PersistenceTier::parse(&take_value(&raw_li, &mut idx, arg)?)?;
      }
      _ => return Err(format!("unknown argument: {arg}")),
    }
    idx += 1;
  }
  if help {
    return Ok(CliAction::Help);
  }
  if rows == 0 {
    return Err(String::from("--rows must be positive"));
  }
  if ops == 0 {
    return Err(String::from("--ops must be positive"));
  }
  let mut pg = resolve_endpoint(&endpoint)?;
  if let Some(user) = user_override {
    pg.user = user;
  }
  if let Some(password) = password_override {
    pg.password = password;
  }
  if let Some(db) = db_override {
    pg.db = db;
  }
  if pg.host.is_empty() || pg.user.is_empty() || pg.db.is_empty() {
    return Err(String::from("host, user and db must not be empty"));
  }
  Ok(CliAction::Run(Box::new(CliConfig {
    pg,
    rows,
    ops,
    warmup,
    in_size_li,
    explicit_txn,
    unique_idx,
    json_path,
    persistence_tier,
  })))
}

/// Resolves `raw` (`host`, `host:port`, `[ipv6]:port`, or `postgres://...`)
/// into a [`ClientCfg`] using `ANYDB_BENCH_*` environment defaults.
fn resolve_endpoint(raw: &str) -> Result<ClientCfg, String> {
  let trimmed = raw.trim();
  let mut host = String::from(DEFAULT_HOST);
  let mut port = Target::AnyDb.port();
  let mut db = env::var("ANYDB_BENCH_DB").unwrap_or_else(|_| String::from(DEFAULT_ANYDB_DB));
  let mut user = env::var("ANYDB_BENCH_USER").unwrap_or_else(|_| String::from(DEFAULT_ANYDB_USER));
  let mut password = env::var("ANYDB_BENCH_PASSWORD")
    .or_else(|_| env::var("ANYDB_PASSWORD"))
    .unwrap_or_else(|_| String::from(DEFAULT_ANYDB_PASSWORD));

  if !trimmed.is_empty() {
    let body = if let Some(scheme_pos) = trimmed.find("://") {
      let prefix = &trimmed[..scheme_pos];
      if !prefix.contains(['/', '?', '#', '@']) {
        if prefix.eq_ignore_ascii_case("postgres") || prefix.eq_ignore_ascii_case("postgresql") {
          &trimmed[scheme_pos + 3..]
        } else {
          return Err(String::from(
            "unsupported endpoint scheme; expected postgres:// or postgresql://",
          ));
        }
      } else {
        trimmed
      }
    } else {
      trimmed
    };
    let no_query = match body.split_once(['?', '#']) {
      Some((head, _)) => head,
      None => body,
    };
    let (authority, path_part) = match no_query.split_once('/') {
      Some((auth, path)) => (auth, Some(path)),
      None => (no_query, None),
    };
    if let Some(path) = path_part {
      let db_name = path.trim();
      if !db_name.is_empty() {
        db = db_name.to_owned();
      }
    }
    let host_port = match authority.rsplit_once('@') {
      Some((creds, hp)) => {
        if let Some((u, p)) = creds.split_once(':') {
          if !u.is_empty() {
            user = u.to_owned();
          }
          password = p.to_owned();
        } else if !creds.is_empty() {
          user = creds.to_owned();
        }
        hp
      }
      None => authority,
    };
    if host_port.is_empty() {
      return Err(String::from("invalid endpoint host"));
    }
    if let Some(rest) = host_port.strip_prefix('[') {
      let Some((ipv6, after)) = rest.split_once(']') else {
        return Err(String::from("invalid IPv6 endpoint"));
      };
      if ipv6.is_empty() {
        return Err(String::from("invalid IPv6 endpoint"));
      }
      host = ipv6.to_owned();
      if !after.is_empty() {
        let Some(port_str) = after.strip_prefix(':') else {
          return Err(String::from("invalid IPv6 endpoint"));
        };
        port = port_str
          .parse::<u16>()
          .map_err(|_| String::from("invalid port in endpoint"))?;
      }
    } else if let Some((h, port_str)) = host_port.rsplit_once(':') {
      if !h.is_empty() {
        host = h.to_owned();
      }
      port = port_str
        .parse::<u16>()
        .map_err(|_| String::from("invalid port in endpoint"))?;
    } else {
      host = host_port.to_owned();
    }
  }

  Ok(ClientCfg {
    target: Target::AnyDb,
    host,
    port,
    db,
    user,
    password,
    timeout_s: DEFAULT_TIMEOUT_S,
  })
}

fn take_value(raw_li: &[String], idx: &mut usize, flag: &str) -> Result<String, String> {
  *idx += 1;
  raw_li
    .get(*idx)
    .cloned()
    .ok_or_else(|| format!("missing value for {flag}"))
}

fn parse_usize(text: &str, flag: &str) -> Result<usize, String> {
  text.trim().parse().map_err(|err| format!("{flag}: {err}"))
}

/// Maximum parameter count representable in a PostgreSQL v3 `Int16` count field.
const MAX_PARAM_CNT: usize = 32_767;

fn parse_in_sizes(text: &str, flag: &str) -> Result<Vec<usize>, String> {
  let mut out = Vec::new();
  for part in text.split(',') {
    let trimmed = part.trim();
    if trimmed.is_empty() {
      return Err(format!("{flag}: empty list entry"));
    }
    let size = parse_usize(trimmed, flag)?;
    if size == 0 || size > MAX_PARAM_CNT {
      return Err(format!(
        "{flag}: size {size} must be in 1..={MAX_PARAM_CNT}"
      ));
    }
    out.push(size);
  }
  Ok(out)
}
