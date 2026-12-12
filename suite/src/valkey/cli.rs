//! Command-line grammar of the live Valkey comparison runner.

use std::{env, path::PathBuf, time::Duration};

use anydb_bench::{
  valkey::{
    invocation::{DataKind, MemtierCase},
    plan::ValkeyConfig,
    run::{DEFAULT_ANYDB_CMD, DEFAULT_TIMEOUT, FlameMode, RunOpt},
  },
  ycsb::Workload,
};

/// Usage message printed on `-h` / `--help`.
pub(super) const USAGE: &str = "\
Usage: valkey_bench [OPTIONS]

Compare live anydbd (RESP2, 6379), valkey-server (16379) and kvrocks (16666)
with memtier_benchmark and go-ycsb on a shared TiKV 9 / PD cluster, then run
the 100M container invariants and record the CPU hotspots.

Options:
  -h, --help                 Show this help message and exit
      --smoke                Use fast smoke sizing
      --keep                 Keep the temporary measurement directory on exit
      --out <base>           Output path base for <base>.json and <base>.md
      --note <text>          Operator note for non-baseline diagnostics only
      --work-dir <dir>       Explicit non-existent directory for raw outputs
      --build-tools          Build memtier_benchmark and go-ycsb before the run
      --no-compose           Do not manage the Docker Compose project
      --methods <list>       Comma-separated subset of get-set-1-10, get-set-1-1,
                             hset-hget-1-10, hset-hget-1-1, zadd
      --workloads <list>     Comma-separated subset of A,B,C
      --datatypes <list>     Comma-separated subset of string,hash
      --parallel <list>      Strictly ascending memtier connection counts
      --test-time <sec>      memtier measurement window
      --data-size <n>        memtier value width in bytes
      --key-max <n>          Largest generated memtier key
      --memtier <path>       memtier_benchmark binary
      --go-ycsb <path>       go-ycsb binary
      --workload-dir <dir>   go-ycsb workload directory
      --host <host>          Shared server host (default 127.0.0.1)
      --anydb-port <port>    anydbd RESP port (default 6379)
      --valkey-port <port>   valkey-server port (default 16379)
      --kvrocks-port <port>  kvrocks port (default 16666)
      --password <pass>      Server password; empty disables AUTH
      --container-keys <n>   Logical element count of the invariant container
      --sample-keys <n>      Materialized keys of that container
      --batch-size <n>       One in-flight write batch
      --op-count <n>         Measured operations of one invariant
      --idle-conns <n>       Simultaneously parked idle connections
      --ycsb-recordcount <n> Rows loaded per workload and datatype
      --ycsb-operationcount <n>  Measured operations per run
      --ycsb-warmup <sec>    Warm-up seconds excluded from histograms
      --field-count <n>      go-ycsb fields of one record
      --field-length <n>     go-ycsb field width in bytes
      --ycsb-threads <list>  Strictly ascending go-ycsb worker counts
      --ycsb-load-threads <n> go-ycsb load concurrency
      --anydbd-cmd <cmd>     Spawn and stop anydbd around the run
      --anydbd-pid <pid>     Existing anydbd PID, never stopped
      --flamegraph <mode>    off or anydbd (default off)
      --skip-memtier         Skip the memtier phase
      --skip-ycsb            Skip the go-ycsb phase
      --skip-invariant       Skip the container invariants
      --skip-idle            Skip the idle-connection RSS sample
      --timeout <sec>        Connection and process timeout
";

/// Top-level command action parsed from CLI flags.
pub(super) enum CliAction {
  /// Print usage text and exit zero.
  Help,
  /// Execute the live comparative benchmark.
  Run(Box<RunOpt>),
}

/// Parses the command line.
pub(super) fn parse_cli() -> Result<CliAction, String> {
  let raw_li: Vec<String> = env::args().skip(1).collect();
  if raw_li.iter().any(|arg| arg == "-h" || arg == "--help") {
    return Ok(CliAction::Help);
  }
  let is_smoke = raw_li.iter().any(|arg| arg == "--smoke");
  let config = if is_smoke {
    ValkeyConfig::smoke()
  } else {
    ValkeyConfig::full()
  };
  let mut opt = RunOpt {
    config,
    method_li: MemtierCase::LIST.to_vec(),
    workload_li: vec![Workload::A, Workload::B, Workload::C],
    data_li: DataKind::LIST.to_vec(),
    anydbd_cmd: Some(String::from(DEFAULT_ANYDB_CMD)),
    anydbd_pid: None,
    compose: true,
    build_tool: false,
    flame: FlameMode::Off,
    out: String::from("target/valkey-report"),
    work_dir: None,
    keep: false,
    timeout: DEFAULT_TIMEOUT,
    skip_memtier: false,
    skip_ycsb: false,
    skip_invariant: false,
    skip_idle: false,
    is_smoke,
    note: String::new(),
  };
  let mut idx = 0;
  while idx < raw_li.len() {
    let arg = raw_li[idx].as_str();
    match arg {
      "--smoke" => {}
      "--keep" => opt.keep = true,
      "--build-tools" => opt.build_tool = true,
      "--no-compose" => opt.compose = false,
      "--skip-memtier" => opt.skip_memtier = true,
      "--skip-ycsb" => opt.skip_ycsb = true,
      "--skip-invariant" => opt.skip_invariant = true,
      "--skip-idle" => opt.skip_idle = true,
      "--out" => opt.out = take_value(&raw_li, &mut idx, arg)?,
      "--note" => opt.note = take_value(&raw_li, &mut idx, arg)?,
      "--work-dir" => opt.work_dir = Some(PathBuf::from(take_value(&raw_li, &mut idx, arg)?)),
      "--methods" => opt.method_li = parse_method_li(&take_value(&raw_li, &mut idx, arg)?)?,
      "--workloads" => {
        opt.workload_li = parse_workload_li(&take_value(&raw_li, &mut idx, arg)?)?;
      }
      "--datatypes" => opt.data_li = parse_data_li(&take_value(&raw_li, &mut idx, arg)?)?,
      "--parallel" => {
        opt.config.parallel_li = parse_u32_li(&take_value(&raw_li, &mut idx, arg)?, arg)?;
      }
      "--test-time" => {
        opt.config.test_time_s = parse_u64(&take_value(&raw_li, &mut idx, arg)?, arg)?;
      }
      "--data-size" => {
        opt.config.data_size = parse_u64(&take_value(&raw_li, &mut idx, arg)?, arg)?;
      }
      "--key-max" => {
        opt.config.key_max = parse_u64(&take_value(&raw_li, &mut idx, arg)?, arg)?;
      }
      "--memtier" => opt.config.memtier = PathBuf::from(take_value(&raw_li, &mut idx, arg)?),
      "--go-ycsb" => opt.config.go_ycsb = PathBuf::from(take_value(&raw_li, &mut idx, arg)?),
      "--workload-dir" => {
        opt.config.workload_dir = PathBuf::from(take_value(&raw_li, &mut idx, arg)?);
      }
      "--host" => opt.config.host = take_value(&raw_li, &mut idx, arg)?,
      "--anydb-port" => {
        opt.config.anydb_port = parse_u16(&take_value(&raw_li, &mut idx, arg)?, arg)?;
      }
      "--valkey-port" => {
        opt.config.valkey_port = parse_u16(&take_value(&raw_li, &mut idx, arg)?, arg)?;
      }
      "--kvrocks-port" => {
        opt.config.kvrocks_port = parse_u16(&take_value(&raw_li, &mut idx, arg)?, arg)?;
      }
      "--password" => opt.config.password = take_value(&raw_li, &mut idx, arg)?,
      "--container-keys" => {
        opt.config.container_key_cnt = parse_u64(&take_value(&raw_li, &mut idx, arg)?, arg)?;
      }
      "--sample-keys" => {
        opt.config.sample_key_cnt = parse_u64(&take_value(&raw_li, &mut idx, arg)?, arg)?;
      }
      "--batch-size" => {
        opt.config.batch_size = parse_usize(&take_value(&raw_li, &mut idx, arg)?, arg)?;
      }
      "--op-count" => {
        opt.config.op_cnt = parse_u64(&take_value(&raw_li, &mut idx, arg)?, arg)?;
      }
      "--idle-conns" => {
        opt.config.idle_conn_cnt = parse_u32(&take_value(&raw_li, &mut idx, arg)?, arg)?;
      }
      "--ycsb-recordcount" => {
        opt.config.ycsb_record_cnt = parse_u64(&take_value(&raw_li, &mut idx, arg)?, arg)?;
      }
      "--ycsb-operationcount" => {
        opt.config.ycsb_op_cnt = parse_u64(&take_value(&raw_li, &mut idx, arg)?, arg)?;
      }
      "--ycsb-warmup" => {
        opt.config.ycsb_warmup_s = parse_u64(&take_value(&raw_li, &mut idx, arg)?, arg)?;
      }
      "--field-count" => {
        opt.config.field_cnt = parse_u64(&take_value(&raw_li, &mut idx, arg)?, arg)?;
      }
      "--field-length" => {
        opt.config.field_len = parse_u64(&take_value(&raw_li, &mut idx, arg)?, arg)?;
      }
      "--ycsb-threads" => {
        opt.config.ycsb_thread_li = parse_u32_li(&take_value(&raw_li, &mut idx, arg)?, arg)?;
      }
      "--ycsb-load-threads" => {
        opt.config.ycsb_load_thread_cnt = parse_u32(&take_value(&raw_li, &mut idx, arg)?, arg)?;
      }
      "--anydbd-cmd" => opt.anydbd_cmd = Some(take_value(&raw_li, &mut idx, arg)?),
      "--anydbd-pid" => {
        opt.anydbd_pid = Some(parse_u32(&take_value(&raw_li, &mut idx, arg)?, arg)?);
      }
      "--flamegraph" => {
        let text = take_value(&raw_li, &mut idx, arg)?;
        opt.flame = FlameMode::parse(&text)
          .ok_or_else(|| format!("{arg}: expected off or anydbd, got {text}"))?;
      }
      "--timeout" => {
        opt.timeout = Duration::from_secs(parse_u64(&take_value(&raw_li, &mut idx, arg)?, arg)?);
      }
      _ => {
        return Err(format!(
          "unknown argument {arg}; run --help for the accepted flags"
        ));
      }
    }
    idx += 1;
  }
  Ok(CliAction::Run(Box::new(opt)))
}

/// Consumes the value of `flag`.
fn take_value(raw_li: &[String], idx: &mut usize, flag: &str) -> Result<String, String> {
  *idx += 1;
  raw_li
    .get(*idx)
    .cloned()
    .ok_or_else(|| format!("missing value for {flag}"))
}

/// Parses a comma-separated memtier method list.
fn parse_method_li(text: &str) -> Result<Vec<MemtierCase>, String> {
  let mut method_li = Vec::new();
  for part in text.split(',') {
    let part = part.trim();
    if part.is_empty() {
      continue;
    }
    method_li
      .push(MemtierCase::parse(part).ok_or_else(|| format!("unknown memtier method {part}"))?);
  }
  if method_li.is_empty() {
    return Err(String::from("--methods must name at least one method"));
  }
  Ok(method_li)
}

/// Parses a comma-separated go-ycsb workload list.
fn parse_workload_li(text: &str) -> Result<Vec<Workload>, String> {
  let mut workload_li = Vec::new();
  for part in text.split(',') {
    let part = part.trim();
    if part.is_empty() {
      continue;
    }
    workload_li.push(Workload::parse(part).ok_or_else(|| format!("unknown workload {part}"))?);
  }
  if workload_li.is_empty() {
    return Err(String::from("--workloads must name at least one workload"));
  }
  Ok(workload_li)
}

/// Parses a comma-separated go-ycsb datatype list.
fn parse_data_li(text: &str) -> Result<Vec<DataKind>, String> {
  let mut data_li = Vec::new();
  for part in text.split(',') {
    let part = part.trim();
    if part.is_empty() {
      continue;
    }
    data_li.push(DataKind::parse(part).ok_or_else(|| format!("unknown datatype {part}"))?);
  }
  if data_li.is_empty() {
    return Err(String::from("--datatypes must name at least one datatype"));
  }
  Ok(data_li)
}

/// Parses a comma-separated unsigned 32-bit list.
fn parse_u32_li(text: &str, flag: &str) -> Result<Vec<u32>, String> {
  let mut value_li = Vec::new();
  for part in text.split(',') {
    let part = part.trim();
    if part.is_empty() {
      continue;
    }
    value_li.push(parse_u32(part, flag)?);
  }
  if value_li.is_empty() {
    return Err(format!("{flag} must name at least one value"));
  }
  Ok(value_li)
}

/// Parses one unsigned 64-bit value.
fn parse_u64(text: &str, flag: &str) -> Result<u64, String> {
  text.parse().map_err(|err| format!("{flag}: {err}"))
}

/// Parses one unsigned 32-bit value.
fn parse_u32(text: &str, flag: &str) -> Result<u32, String> {
  text.parse().map_err(|err| format!("{flag}: {err}"))
}

/// Parses one unsigned 16-bit value.
fn parse_u16(text: &str, flag: &str) -> Result<u16, String> {
  text.parse().map_err(|err| format!("{flag}: {err}"))
}

/// Parses one usize value.
fn parse_usize(text: &str, flag: &str) -> Result<usize, String> {
  text.parse().map_err(|err| format!("{flag}: {err}"))
}
