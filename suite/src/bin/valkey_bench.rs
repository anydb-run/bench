//! Live symmetric Valkey 9 comparison runner.
//!
//! ```text
//! cargo run --release -p anydb_bench --bin valkey_bench -- --smoke
//! cargo run --release -p anydb_bench --bin valkey_bench -- \
//!   --out baseline/valkey-8core --flamegraph anydbd
//! ```
//!
//! The runner starts the `anydb-bench-valkey` Compose project, the anydbd child,
//! memtier and go-ycsb, then records the throughput, the container invariants,
//! the idle-connection RSS sample and the CPU hotspots into
//! `<base>.{json,md}`. Every container and owned child is stopped before exit.

#[path = "../valkey/cli.rs"]
mod cli;

use std::{
  io::{self, Write},
  process::ExitCode,
};

use anydb_bench::valkey::run::execute;
use cli::{CliAction, USAGE, parse_cli};

/// Runs the harness and returns a process-level error message on failure.
fn real_main() -> Result<(), String> {
  match parse_cli()? {
    CliAction::Help => {
      let mut out = io::stdout().lock();
      write!(out, "{USAGE}").map_err(|err| format!("stdout: {err}"))?;
      out.flush().map_err(|err| format!("stdout: {err}"))?;
      Ok(())
    }
    CliAction::Run(opt) => execute(*opt),
  }
}

fn main() -> ExitCode {
  match real_main() {
    Ok(()) => ExitCode::SUCCESS,
    Err(message) => {
      let mut out = io::stderr();
      let _ = writeln!(out, "valkey_bench: {message}");
      ExitCode::FAILURE
    }
  }
}
