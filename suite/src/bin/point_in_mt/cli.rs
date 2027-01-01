//! Command line parser and endpoint resolution for `point_in_mt`.

use std::env;

use anydb_bench::{
  clickbench::client::ClientCfg,
  persistence::PersistenceTier,
  target::Target,
  tpcc::config::{DEFAULT_ANYDB_DB, DEFAULT_ANYDB_PASSWORD, DEFAULT_ANYDB_USER, DEFAULT_HOST},
};

/// Usage text printed on `-h` / `--help`.
pub(super) const USAGE: &str = "\
Usage: point_in_mt [--endpoint host:port] [--db DB] [--user USER] [--json PATH]
  [--concurrency 1,8,32] [--pipeline 1,16] [--ops 1000] [--warmup 100] [--rows 10000]
  [--in-sizes 1,4,16,64,256,1024,1025] [--mode pk|any_arr|mixed_in|covering|heap_fetch|all]
  [--persistence-tier strong_always|ref_everysec]\n";

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Mode {
  Pk,
  AnyArr,
  MixedIn,
  Covering,
  HeapFetch,
}

impl Mode {
  pub(super) const fn name(self) -> &'static str {
    match self {
      Self::Pk => "pk",
      Self::AnyArr => "any_arr",
      Self::MixedIn => "mixed_in",
      Self::Covering => "covering",
      Self::HeapFetch => "heap_fetch",
    }
  }
}

/// Case parameters: `(mode, concurrency, pipeline, in_size)`.
#[derive(Clone, Copy)]
pub(super) struct Spec(
  pub(super) Mode,
  pub(super) usize,
  pub(super) usize,
  pub(super) usize,
);

#[derive(Clone)]
pub(super) struct Cfg {
  pub(super) pg: ClientCfg,
  pub(super) conc: Vec<usize>,
  pub(super) pipe: Vec<usize>,
  pub(super) ops: usize,
  pub(super) warmup: usize,
  pub(super) rows: usize,
  pub(super) in_li: Vec<usize>,
  pub(super) modes: Vec<Mode>,
  pub(super) json: Option<String>,
  pub(super) persistence_tier: PersistenceTier,
}

pub(super) fn parse_cli() -> Result<Option<Cfg>, String> {
  let mut args = env::args().skip(1);
  let (mut ep, mut db, mut user, mut json) = (String::new(), None, None, None);
  let (mut conc, mut pipe) = (vec![1, 8, 32], vec![1, 16]);
  let (mut ops, mut warmup, mut rows) = (1_000_usize, 100_usize, 10_000_usize);
  let (mut in_li, mut modes) = (vec![1, 4, 16, 64, 256, 1024, 1025], vec![Mode::Pk]);
  let mut persistence_tier = PersistenceTier::StrongAlways;
  while let Some(arg) = args.next() {
    let mut val = || args.next().ok_or_else(|| format!("missing {arg}"));
    let num = |s: String| s.trim().parse().map_err(|e| format!("{arg}: {e}"));
    match arg.as_str() {
      "-h" | "--help" => return Ok(None),
      "--endpoint" => ep = val()?,
      "--db" => db = Some(val()?),
      "--user" => user = Some(val()?),
      "--concurrency" => conc = parse_csv(&val()?, &arg, 1024)?,
      "--pipeline" => pipe = parse_csv(&val()?, &arg, 4096)?,
      "--ops" => ops = num(val()?)?,
      "--warmup" => warmup = num(val()?)?,
      "--rows" => rows = num(val()?)?,
      "--in-sizes" => in_li = parse_csv(&val()?, &arg, 32_767)?,
      "--mode" => modes = parse_modes(&val()?)?,
      "--json" => json = Some(val()?),
      "--persistence-tier" => persistence_tier = PersistenceTier::parse(&val()?)?,
      _ => return Err(format!("unknown argument: {arg}")),
    }
  }
  if rows == 0 || ops == 0 {
    return Err(String::from("--rows and --ops must be positive"));
  }
  let pg = resolve_endpoint(&ep, user, db)?;
  Ok(Some(Cfg {
    pg,
    conc,
    pipe,
    ops,
    warmup,
    rows,
    in_li,
    modes,
    json,
    persistence_tier,
  }))
}

fn resolve_endpoint(
  raw: &str,
  user_o: Option<String>,
  db_o: Option<String>,
) -> Result<ClientCfg, String> {
  let env_or = |k: &str, d: &str| env::var(k).unwrap_or_else(|_| d.into());
  let s = raw.trim();
  let s = s
    .strip_prefix("postgres://")
    .or_else(|| s.strip_prefix("postgresql://"))
    .unwrap_or(s);
  let (hp_part, db_p) = s.split_once('/').unwrap_or((s, ""));
  let db_u = (!db_p.trim().is_empty()).then(|| db_p.trim().into());
  let db = db_o
    .or(db_u)
    .unwrap_or_else(|| env_or("ANYDB_BENCH_DB", DEFAULT_ANYDB_DB));
  let user = user_o.unwrap_or_else(|| env_or("ANYDB_BENCH_USER", DEFAULT_ANYDB_USER));
  let pw_e = env::var("ANYDB_BENCH_PASSWORD").or_else(|_| env::var("ANYDB_PASSWORD"));
  let password = pw_e.unwrap_or_else(|_| DEFAULT_ANYDB_PASSWORD.into());
  let hp = hp_part.rsplit_once('@').map_or(hp_part, |(_, r)| r);
  let (h, p) = match hp.strip_prefix('[') {
    Some(r) => r
      .split_once(']')
      .map(|(a, b)| (a, b.strip_prefix(':')))
      .ok_or("invalid IPv6")?,
    None => hp
      .rsplit_once(':')
      .map_or((hp, None), |(a, b)| (a, Some(b))),
  };
  let host = if h.is_empty() { DEFAULT_HOST } else { h }.to_owned();
  let port = match p {
    Some(v) => v.parse().map_err(|_| String::from("bad port"))?,
    None => Target::AnyDb.port(),
  };
  if host.is_empty() || user.is_empty() || db.is_empty() {
    return Err(String::from("empty host/user/db"));
  }
  Ok(ClientCfg {
    target: Target::AnyDb,
    host,
    port,
    db,
    user,
    password,
    timeout_s: 30,
  })
}

fn parse_csv(text: &str, flag: &str, max_val: usize) -> Result<Vec<usize>, String> {
  let out: Vec<usize> = text
    .split(',')
    .map(|p| p.trim().parse().map_err(|e| format!("{flag}: {e}")))
    .collect::<Result<_, _>>()?;
  if out.is_empty() || out.iter().any(|&v| v == 0 || v > max_val) {
    return Err(format!("{flag}: 1..={max_val}"));
  }
  Ok(out)
}

fn parse_modes(s: &str) -> Res<Vec<Mode>> {
  use Mode::*;
  let mut out = Vec::new();
  for p in s.split(',') {
    match p.trim() {
      "all" => out.extend([Pk, AnyArr, MixedIn, Covering, HeapFetch]),
      "pk" => out.push(Pk),
      "any_arr" => out.push(AnyArr),
      "mixed_in" => out.push(MixedIn),
      "covering" => out.push(Covering),
      "heap_fetch" => out.push(HeapFetch),
      other => return Err(format!("unknown mode {other:?}")),
    }
  }
  (!out.is_empty())
    .then_some(out)
    .ok_or_else(|| String::from("empty --mode"))
}

type Res<T> = Result<T, String>;
