//! Live comparative TPC-C and sysbench runner modules.
//!
//! The binary owns only argument parsing and dispatch; this module tree keeps
//! the process lifecycle, build steps, per-workload sections and report
//! projection separate so every file stays small and single-purpose.

mod build;
mod cli;
mod pair;
mod proc;
mod report;
mod runner;
mod sys_run;
mod tpcc_run;

pub(crate) use runner::real_main;
