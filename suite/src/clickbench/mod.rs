//! Head-to-head `ClickBench` harness for `anydbd` against `tidb-server`.
//!
//! The 43 official queries are executed over the PostgreSQL wire on 5432 and
//! the MySQL wire on 14000. Both targets receive the same deterministic
//! synthetic `hits` table, so the order-independent checksum of every result
//! set is directly comparable. Each query contributes one cold sample
//! (the first execution after seeding) and a warm HDR distribution. Q24 and
//! Q29, the two heaviest scans, are marked in the report. Q18 has no
//! deterministic `ORDER BY`, Q19 groups tied bucket counts by minute, Q26
//! orders by a phrase value shared by several rows, and Q41/Q42 select sparse
//! hash matches with an `OFFSET`, so those five are compared by row count
//! instead of by strict checksum. Q9, Q11, Q12 and Q14 keep the official
//! `ORDER BY u DESC LIMIT 10` but append the selected key columns as a
//! deterministic tie-breaker, so ties at the boundary cannot reorder rows.
//! Failed queries retain the first ten raw rows and their column types for
//! per-column mismatch evidence.

pub mod baseline;
pub mod checksum;
pub mod client;
pub mod config;
pub mod diagnose;
pub mod measure;
pub mod query;
pub mod report;
pub mod run;
pub mod schema;

pub use baseline::{ClickBenchTiDbBaseline, load_tidb_baseline};
pub use checksum::Checksum;
pub use client::{Client, ClientCfg, ColumnDesc, QueryOut};
pub use config::ClickBenchConfig;
pub use diagnose::{CellDiag, ColumnDiag, DIAG_ROW_CNT, QueryDiag, ResultDiag, TargetDiag};
pub use measure::ClickBenchSample;
pub use query::{ClickBenchQuery, HIGHLIGHT_LI, QUERY_CNT, catalog, parse_query_li, query};
pub use report::{ClickBenchPairRow, ClickBenchParam, ClickBenchReport};
pub use run::run;
