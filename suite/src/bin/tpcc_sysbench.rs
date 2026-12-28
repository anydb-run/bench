//! Live comparative TPC-C and sysbench runner for `anydbd` and `tidb-server`.
//!
//! ```text
//! cargo run -p anydb_bench --bin tpcc_sysbench -- --smoke
//! cargo run -p anydb_bench --bin tpcc_sysbench -- --out target/tpcc-sysbench
//! cargo run -p anydb_bench --bin tpcc_sysbench -- \
//!   --anydbd-cmd '../anydb/target/release/anydbd --conf-dir ./docker/conf/pg' \
//!   --tidb-cmd '../tidb/bin/tidb-server -P 14000'
//! cargo run -p anydb_bench --bin tpcc_sysbench -- \
//!   --primary anydbd-mariadb \
//!   --anydb-mariadb-cmd '../anydb/target/release/anydbd --conf-dir ./docker/conf/mariadb' \
//!   --tidb-cmd '../tidb/bin/tidb-server -P 14000'
//! ```
//!
//! Each test configuration directory must contain node.nt. The MariaDB
//! example requires a build with a MariaDB listener.
//!
//! Both servers must already listen on their configured ports, or be supplied
//! as `--anydbd-cmd` / `--anydb-mariadb-cmd` / `--tidb-cmd`. `--primary`
//! selects the AnyDB PostgreSQL or MariaDB listener for both sections. The
//! runner owns the children it starts, stops them before it exits, and removes
//! its temporary directory unless `--keep` is set. Each section writes
//! `<out>-tpcc.{json,md}` and `<out>-sysbench.{json,md}`.
//!
//! The binary keeps only argument parsing and dispatch; process lifecycle,
//! build steps, section runners and report projection live in the
//! `tpcc_sysbench` module directory next to this file.

use std::{
  io::{self, Write},
  process::ExitCode,
};

#[path = "../tpcc_sysbench/mod.rs"]
mod tpcc_sysbench;

fn main() -> ExitCode {
  match tpcc_sysbench::real_main() {
    Ok(()) => ExitCode::SUCCESS,
    Err(message) => {
      let mut out = io::stderr();
      let _ = writeln!(out, "tpcc_sysbench: {message}");
      ExitCode::FAILURE
    }
  }
}
