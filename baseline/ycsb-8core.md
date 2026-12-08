# go-ycsb v1.0.3 anydbd vs tidb-server

- record_cnt: `100000`
- op_cnt: `100000`
- warmup_s: `10`
- generated_unix_s: `1796687806`
- assertions: `14/14`

## Throughput

Ratios are `anydbd / tidb-server`; higher is better.

| workload | threads | anydbd OPS | tidb-server OPS | ratio |
|---|---:|---:|---:|---:|
| A | 8 | 5087.2 | 8965.4 | 0.5674258817230687 |
| B | 8 | 14063.8 | 29757.5 | 0.4726136268167689 |
| C | 8 | 21239.7 | 38348.2 | 0.5538643273999824 |
| F | 8 | 6245.4 | 11412.8 | 0.5472276741903828 |

## Tail latency (microseconds)

| workload | threads | anydbd p50 | anydbd p95 | anydbd p99 | tidb-server p50 | tidb-server p95 | tidb-server p99 |
|---|---:|---:|---:|---:|---:|---:|---:|
| A | 8 | 1370.0 | 4823.0 | 5843.0 | 997.0 | 1925.0 | 2657.0 |
| B | 8 | 258.0 | 3423.0 | 4291.0 | 179.0 | 1149.0 | 1819.0 |
| C | 8 | 220.0 | 692.0 | 3541.0 | 190.0 | 291.0 | 452.0 |
| F | 8 | 353.0 | 4091.0 | 5147.0 | 221.0 | 1891.0 | 2561.0 |

## Latency ratios

Ratios are `anydbd / tidb-server`; lower is better.

| workload | threads | p50 ratio | p95 ratio | p99 ratio |
|---|---:|---:|---:|---:|
| A | 8 | 1.3741223671013039 | 2.5054545454545454 | 2.1990967256304104 |
| B | 8 | 1.441340782122905 | 2.97911227154047 | 2.358988455195162 |
| C | 8 | 1.1578947368421053 | 2.3780068728522337 | 7.834070796460177 |
| F | 8 | 1.5972850678733033 | 2.1634056054997357 | 2.0097618117922686 |

## Assertions

| assertion | status | detail |
|---|---|---|
| plan_config_parity | PASS | record_cnt=100000, op_cnt=100000, warmup_s=10, thread_li=[8] |
| measured_operation_count | PASS | A 8T: anydbd 100000, tidb-server 100000 |
| no_operation_error | PASS | A 8T: 0 error rows, 0 failed ops |
| identical_workload_config | PASS | A 8T: record_cnt=100000, op_cnt=100000, warmup_s=10 |
| measured_operation_count | PASS | B 8T: anydbd 100000, tidb-server 100000 |
| no_operation_error | PASS | B 8T: 0 error rows, 0 failed ops |
| identical_workload_config | PASS | B 8T: record_cnt=100000, op_cnt=100000, warmup_s=10 |
| measured_operation_count | PASS | C 8T: anydbd 100000, tidb-server 100000 |
| no_operation_error | PASS | C 8T: 0 error rows, 0 failed ops |
| identical_workload_config | PASS | C 8T: record_cnt=100000, op_cnt=100000, warmup_s=10 |
| measured_operation_count | PASS | F 8T: anydbd 149848, tidb-server 150055 |
| no_operation_error | PASS | F 8T: 0 error rows, 0 failed ops |
| identical_workload_config | PASS | F 8T: record_cnt=100000, op_cnt=100000, warmup_s=10 |
| pair_coverage | PASS | 4 of 4 pairs |

## CPU profiles

Sampled with `perf record -F 99 -e cpu-clock:u --call-graph dwarf,16384 -p <server pid>` and ranked with `perf report --stdio --no-children -g folded`. Overhead is self time.

### anydbd A 8T

| rank | self overhead | symbol |
|---:|---:|---|
| 1 | 4.72% | `malloc` |
| 2 | 3.50% | `cfree` |
| 3 | 3.26% | `__vdso_clock_gettime` |
| 4 | 2.41% | `<anydb_cdc::pipeline::CdcPipeline<anydb_kv::cdc::grpc::GrpcCdcSource>>::poll::{closure#0}` |
| 5 | 1.48% | `hio_exec::task::vtable::poll_task::<<anydb_grpc::h2::conn::H2CoreConn>::from_split<hio_tcp::split::OwnedReadHalf<hio_linux::select::LinuxDriver>, hio_tcp::split::OwnedWriteHalf<hio_linux::select::LinuxDriver>>::{closure#2}, hio_exec::queue::sched::CoreSched>` |
| 6 | 1.24% | `prost::encoding::varint::encode_varint::<anydb_grpc::grpc::ProstBuf>` |
| 7 | 1.23% | `<anydb_kv::pd::tso::BatchState<alloc::rcs::rc::Rc<anydb_kv::pd::client::PdClient>>>::drain::{closure#0}` |
| 8 | 1.13% | `<anydb::sql::EmbedSqlSession as anydb_pg_proto::spi::SqlSessionSpi>::execute_portal::{closure#0}` |
| 9 | 1.10% | `<anydb_pg_server::session::ActiveSession<anydb::sql::EmbedSqlSession, anydb_pg_repl::service::PgReplService<anydb::repl::EmbedReplBackend>>>::handle_frame_bytes::{closure#0}` |
| 10 | 1.00% | `<hio_exec::queue::ctx::CoreContext>::drive_budget_entered` |
| 11 | 0.76% | `syscall` |
| 12 | 0.73% | `realloc` |
| 13 | 0.67% | `prost::encoding::message::encode::<anydb_kv_proto::kvrpcpb::Context, anydb_grpc::grpc::ProstBuf>` |
| 14 | 0.63% | `std::sys::backtrace::__rust_begin_short_backtrace::<hio::rt::orch::run_each_in<hio_linux::select::LinuxPlatform, hio::rt::runtime::Runtime, hio_exec::exec::SystemClock, hio::rt::orch::run_each_with_topo<anydb::instance::topology::run_topology_with_plugin_set_and_usage<anydb_srv::server::pg::topology::topology_until_with_plugin_set::{closure#2}, anydb_srv::server::pg::topology::topology_until_with_plugin_set::{closure#2}::{closure#0}>::{closure#1}, anydb::instance::topology::run_topology_with_plugin_set_and_usage<anydb_srv::server::pg::topology::topology_until_with_plugin_set::{closure#2}, anydb_srv::server::pg::topology::topology_until_with_plugin_set::{closure#2}::{closure#0}>::{closure#1}::{closure#0}, (anydb::instance::topology::CoreBoot, core::result::Result<(), alloc::string::String>)>::{closure#0}, anydb::instance::topology::run_topology_with_plugin_set_and_usage<anydb_srv::server::pg::topology::topology_until_with_plugin_set::{closure#2}, anydb_srv::server::pg::topology::topology_until_with_plugin_set::{closure#2}::{closure#0}>::{closure#1}, anydb::instance::topology::run_topology_with_plugin_set_and_usage<anydb_srv::server::pg::topology::topology_until_with_plugin_set::{closure#2}, anydb_srv::server::pg::topology::topology_until_with_plugin_set::{closure#2}::{closure#0}>::{closure#1}::{closure#0}, (anydb::instance::topology::CoreBoot, core::result::Result<(), alloc::string::String>)>::{closure#0}::{closure#0}, core::result::Result<(anydb::instance::topology::CoreBoot, core::result::Result<(), alloc::string::String>), core::io::error::Error>>` |
| 15 | 0.62% | `<anydb_grpc::h2::conn::H2Shared>::send_data::{closure#0}` |
| 16 | 0.61% | `<hio_exec::timer::wheel::TimerWheel>::next_expiration` |
| 17 | 0.58% | `<anydb::sql::EmbedSqlSession>::run_plan::{closure#0}::{closure#0}` |
| 18 | 0.58% | `<anydb_exec::operator::PhysExec>::next_chunk::<anydb_sql_dialect::pg::PgDialect, anydb_sysview::provider::PgSysViewProvider>::{closure#0}` |
| 19 | 0.57% | `anydb::sql::dml::update::run_update::{closure#0}` |
| 20 | 0.56% | `hio_exec::task::vtable::poll_task::<<anydb_grpc::h2::conn::H2CoreConn>::from_split<hio_tcp::split::OwnedReadHalf<hio_linux::select::LinuxDriver>, hio_tcp::split::OwnedWriteHalf<hio_linux::select::LinuxDriver>>::{closure#0}, hio_exec::queue::sched::CoreSched>` |

- `baseline/ycsb-8core.perf/anydbd-A-8t.top20.txt`

### anydbd B 8T

| rank | self overhead | symbol |
|---:|---:|---|
| 1 | 5.55% | `malloc` |
| 2 | 4.05% | `__vdso_clock_gettime` |
| 3 | 3.77% | `cfree` |
| 4 | 1.55% | `<anydb_cdc::pipeline::CdcPipeline<anydb_kv::cdc::grpc::GrpcCdcSource>>::poll::{closure#0}` |
| 5 | 1.24% | `hio_exec::task::vtable::poll_task::<<anydb_grpc::h2::conn::H2CoreConn>::from_split<hio_tcp::split::OwnedReadHalf<hio_linux::select::LinuxDriver>, hio_tcp::split::OwnedWriteHalf<hio_linux::select::LinuxDriver>>::{closure#2}, hio_exec::queue::sched::CoreSched>` |
| 6 | 1.11% | `syscall` |
| 7 | 1.07% | `anydb::sql::exec_bridge::ctx::compile_plan_rc_with_spi` |
| 8 | 0.97% | `<hio_exec::queue::ctx::CoreContext>::drive_budget_entered` |
| 9 | 0.89% | `<anydb_pg_server::session::ActiveSession<anydb::sql::EmbedSqlSession, anydb_pg_repl::service::PgReplService<anydb::repl::EmbedReplBackend>>>::handle_frame_bytes::{closure#0}` |
| 10 | 0.89% | `<anydb_kv::pd::tso::BatchState<alloc::rcs::rc::Rc<anydb_kv::pd::client::PdClient>>>::drain::{closure#0}` |
| 11 | 0.80% | `hio_exec::task::vtable::poll_task::<<anydb_grpc::h2::conn::H2CoreConn>::from_split<hio_tcp::split::OwnedReadHalf<hio_linux::select::LinuxDriver>, hio_tcp::split::OwnedWriteHalf<hio_linux::select::LinuxDriver>>::{closure#0}, hio_exec::queue::sched::CoreSched>` |
| 12 | 0.79% | `<anydb::sql::EmbedSqlSession as anydb_pg_proto::spi::SqlSessionSpi>::execute_portal::{closure#0}` |
| 13 | 0.78% | `<anydb_exec::operator::PhysExec>::next_chunk::<anydb_sql_dialect::pg::PgDialect, anydb_sysview::provider::PgSysViewProvider>::{closure#0}` |
| 14 | 0.74% | `realloc` |
| 15 | 0.71% | `prost::encoding::message::encode::<anydb_kv_proto::kvrpcpb::Context, anydb_grpc::grpc::ProstBuf>` |
| 16 | 0.66% | `<hio_uring::uring::UringDriver as hio_trait::driver::IoDriver>::submit_wait` |
| 17 | 0.66% | `prost::encoding::varint::encode_varint::<anydb_grpc::grpc::ProstBuf>` |
| 18 | 0.57% | `anydb_expr::eval::row::eval_row` |
| 19 | 0.53% | `<alloc::raw_vec::RawVecInner>::finish_grow` |
| 20 | 0.52% | `<anydb::engine::EngineCtx>::reload_catalog::{closure#0}` |

- `baseline/ycsb-8core.perf/anydbd-B-8t.top20.txt`

### anydbd C 8T

| rank | self overhead | symbol |
|---:|---:|---|
| 1 | 5.85% | `malloc` |
| 2 | 3.99% | `__vdso_clock_gettime` |
| 3 | 3.54% | `cfree` |
| 4 | 1.53% | `hio_exec::task::vtable::poll_task::<<anydb_grpc::h2::conn::H2CoreConn>::from_split<hio_tcp::split::OwnedReadHalf<hio_linux::select::LinuxDriver>, hio_tcp::split::OwnedWriteHalf<hio_linux::select::LinuxDriver>>::{closure#2}, hio_exec::queue::sched::CoreSched>` |
| 5 | 1.39% | `<anydb_exec::operator::PhysExec>::next_chunk::<anydb_sql_dialect::pg::PgDialect, anydb_sysview::provider::PgSysViewProvider>::{closure#0}` |
| 6 | 1.19% | `<hio_exec::queue::ctx::CoreContext>::drive_budget_entered` |
| 7 | 1.13% | `<anydb_kv::pd::tso::BatchState<alloc::rcs::rc::Rc<anydb_kv::pd::client::PdClient>>>::drain::{closure#0}` |
| 8 | 1.12% | `<anydb_cdc::pipeline::CdcPipeline<anydb_kv::cdc::grpc::GrpcCdcSource>>::poll::{closure#0}` |
| 9 | 1.05% | `<anydb::sql::EmbedSqlSession as anydb_pg_proto::spi::SqlSessionSpi>::execute_portal::{closure#0}` |
| 10 | 1.05% | `<anydb::sql::EmbedSqlSession>::run_plan::{closure#0}::{closure#0}` |
| 11 | 1.01% | `hio_exec::task::vtable::poll_task::<<anydb_grpc::h2::conn::H2CoreConn>::from_split<hio_tcp::split::OwnedReadHalf<hio_linux::select::LinuxDriver>, hio_tcp::split::OwnedWriteHalf<hio_linux::select::LinuxDriver>>::{closure#0}, hio_exec::queue::sched::CoreSched>` |
| 12 | 1.00% | `syscall` |
| 13 | 0.91% | `anydb::sql::exec_bridge::ctx::compile_plan_rc_with_spi` |
| 14 | 0.87% | `<anydb_pg_server::session::ActiveSession<anydb::sql::EmbedSqlSession, anydb_pg_repl::service::PgReplService<anydb::repl::EmbedReplBackend>>>::handle_frame_bytes::{closure#0}` |
| 15 | 0.74% | `prost::encoding::varint::encode_varint::<anydb_grpc::grpc::ProstBuf>` |
| 16 | 0.65% | `hio_uring::uring::reap::reap` |
| 17 | 0.64% | `core::ptr::drop_glue::<anydb_base::datum::OwnedDatum>` |
| 18 | 0.57% | `<hio_exec::queue::ctx::CoreContext>::next_wakeup_ns` |
| 19 | 0.55% | `realloc` |
| 20 | 0.51% | `<anydb::sql::EmbedSqlSession as anydb_pg_proto::spi::SqlSessionSpi>::bind::{closure#0}` |

- `baseline/ycsb-8core.perf/anydbd-C-8t.top20.txt`

### anydbd F 8T

| rank | self overhead | symbol |
|---:|---:|---|
| 1 | 4.82% | `malloc` |
| 2 | 4.02% | `cfree` |
| 3 | 2.49% | `<anydb_cdc::pipeline::CdcPipeline<anydb_kv::cdc::grpc::GrpcCdcSource>>::poll::{closure#0}` |
| 4 | 2.14% | `__vdso_clock_gettime` |
| 5 | 1.96% | `hio_exec::task::vtable::poll_task::<<anydb_grpc::h2::conn::H2CoreConn>::from_split<hio_tcp::split::OwnedReadHalf<hio_linux::select::LinuxDriver>, hio_tcp::split::OwnedWriteHalf<hio_linux::select::LinuxDriver>>::{closure#2}, hio_exec::queue::sched::CoreSched>` |
| 6 | 1.05% | `<hio_exec::queue::ctx::CoreContext>::drive_budget_entered` |
| 7 | 1.03% | `<anydb_kv_proto::kvrpcpb::Context as prost::message::Message>::encoded_len` |
| 8 | 1.00% | `<anydb_kv::pd::tso::BatchState<alloc::rcs::rc::Rc<anydb_kv::pd::client::PdClient>>>::drain::{closure#0}` |
| 9 | 0.99% | `prost::encoding::varint::encode_varint::<anydb_grpc::grpc::ProstBuf>` |
| 10 | 0.97% | `realloc` |
| 11 | 0.91% | `<anydb::sql::EmbedSqlSession as anydb_pg_proto::spi::SqlSessionSpi>::execute_portal::{closure#0}` |
| 12 | 0.88% | `hio_exec::task::vtable::poll_task::<<anydb_grpc::h2::conn::H2CoreConn>::from_split<hio_tcp::split::OwnedReadHalf<hio_linux::select::LinuxDriver>, hio_tcp::split::OwnedWriteHalf<hio_linux::select::LinuxDriver>>::{closure#0}, hio_exec::queue::sched::CoreSched>` |
| 13 | 0.79% | `prost::encoding::message::encode::<anydb_kv_proto::kvrpcpb::Context, anydb_grpc::grpc::ProstBuf>` |
| 14 | 0.69% | `<anydb_pg_server::session::ActiveSession<anydb::sql::EmbedSqlSession, anydb_pg_repl::service::PgReplService<anydb::repl::EmbedReplBackend>>>::handle_frame_bytes::{closure#0}` |
| 15 | 0.69% | `<anydb_pg_server::session::ActiveSession<anydb::sql::EmbedSqlSession, anydb_pg_repl::service::PgReplService<anydb::repl::EmbedReplBackend>>>::run::{closure#0}` |
| 16 | 0.63% | `<hio_exec::queue::ctx::CoreContext>::next_wakeup_ns` |
| 17 | 0.62% | `<anydb_grpc::h2::conn::H2Shared>::send_data::{closure#0}` |
| 18 | 0.62% | `<anydb_kv::real::TiKvClient>::scan_mode::{closure#0}` |
| 19 | 0.56% | `<anydb_parser::lexer::Lexer>::next_token` |
| 20 | 0.50% | `anydb::sql::dml::update::run_update::{closure#0}` |

- `baseline/ycsb-8core.perf/anydbd-F-8t.top20.txt`

