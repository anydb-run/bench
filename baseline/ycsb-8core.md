# go-ycsb v1.0.3 anydbd vs tidb-server

- record_cnt: `100000`
- op_cnt: `100000`
- warmup_s: `10`
- generated_unix_s: `1796709388`
- assertions: `26/26`

## Throughput

Ratios are `anydbd / tidb-server`; higher is better.

| workload | threads | anydbd OPS | tidb-server OPS | ratio |
|---|---:|---:|---:|---:|
| A | 8 | 10505.6 | 9121.2 | 1.1517782747884049 |
| A | 32 | 26185.3 | 25506.1 | 1.026628924061303 |
| B | 8 | 34631.3 | 32703.8 | 1.0589381050520124 |
| B | 32 | 62766.7 | 68639.2 | 0.914443932912971 |
| C | 8 | 52300.3 | 41519.7 | 1.2596502383206045 |
| C | 32 | 75194.5 | 84131.8 | 0.8937702509633694 |
| F | 8 | 12854.8 | 11623.1 | 1.1059700080013077 |
| F | 32 | 26629.1 | 26689.5 | 0.9977369377470541 |

## Tail latency (microseconds)

| workload | threads | anydbd p50 | anydbd p95 | anydbd p99 | tidb-server p50 | tidb-server p95 | tidb-server p99 |
|---|---:|---:|---:|---:|---:|---:|---:|
| A | 8 | 864.0 | 1599.0 | 1939.0 | 1001.0 | 1875.0 | 2411.0 |
| A | 32 | 1107.0 | 2887.0 | 3557.0 | 1190.0 | 2907.0 | 4391.0 |
| B | 8 | 155.0 | 912.0 | 1485.0 | 163.0 | 1018.0 | 1655.0 |
| B | 32 | 361.0 | 1326.0 | 2089.0 | 294.0 | 1666.0 | 3065.0 |
| C | 8 | 133.0 | 198.0 | 306.0 | 177.0 | 265.0 | 372.0 |
| C | 32 | 343.0 | 720.0 | 1555.0 | 296.0 | 654.0 | 2081.0 |
| F | 8 | 223.0 | 1741.0 | 2233.0 | 215.0 | 1932.0 | 2613.0 |
| F | 32 | 364.0 | 2589.0 | 4391.0 | 378.0 | 3453.0 | 6975.0 |

## Latency ratios

Ratios are `anydbd / tidb-server`; lower is better.

| workload | threads | p50 ratio | p95 ratio | p99 ratio |
|---|---:|---:|---:|---:|
| A | 8 | 0.8631368631368631 | 0.8528 | 0.8042306097055164 |
| A | 32 | 0.9302521008403362 | 0.9931200550395597 | 0.8100660441812799 |
| B | 8 | 0.950920245398773 | 0.8958742632612967 | 0.8972809667673716 |
| B | 32 | 1.227891156462585 | 0.7959183673469388 | 0.6815660685154975 |
| C | 8 | 0.751412429378531 | 0.7471698113207547 | 0.8225806451612904 |
| C | 32 | 1.1587837837837838 | 1.1009174311926606 | 0.747236905333974 |
| F | 8 | 1.0372093023255815 | 0.9011387163561076 | 0.8545732874091083 |
| F | 32 | 0.9629629629629629 | 0.7497827975673328 | 0.6295340501792115 |

## Assertions

| assertion | status | detail |
|---|---|---|
| plan_config_parity | PASS | record_cnt=100000, op_cnt=100000, warmup_s=10, thread_li=[8, 32] |
| measured_operation_count | PASS | A 8T: anydbd 100000, tidb-server 100000 |
| no_operation_error | PASS | A 8T: 0 error rows, 0 failed ops |
| identical_workload_config | PASS | A 8T: record_cnt=100000, op_cnt=100000, warmup_s=10 |
| measured_operation_count | PASS | A 32T: anydbd 100000, tidb-server 100000 |
| no_operation_error | PASS | A 32T: 0 error rows, 0 failed ops |
| identical_workload_config | PASS | A 32T: record_cnt=100000, op_cnt=100000, warmup_s=10 |
| measured_operation_count | PASS | B 8T: anydbd 100000, tidb-server 100000 |
| no_operation_error | PASS | B 8T: 0 error rows, 0 failed ops |
| identical_workload_config | PASS | B 8T: record_cnt=100000, op_cnt=100000, warmup_s=10 |
| measured_operation_count | PASS | B 32T: anydbd 100000, tidb-server 100000 |
| no_operation_error | PASS | B 32T: 0 error rows, 0 failed ops |
| identical_workload_config | PASS | B 32T: record_cnt=100000, op_cnt=100000, warmup_s=10 |
| measured_operation_count | PASS | C 8T: anydbd 100000, tidb-server 100000 |
| no_operation_error | PASS | C 8T: 0 error rows, 0 failed ops |
| identical_workload_config | PASS | C 8T: record_cnt=100000, op_cnt=100000, warmup_s=10 |
| measured_operation_count | PASS | C 32T: anydbd 100000, tidb-server 100000 |
| no_operation_error | PASS | C 32T: 0 error rows, 0 failed ops |
| identical_workload_config | PASS | C 32T: record_cnt=100000, op_cnt=100000, warmup_s=10 |
| measured_operation_count | PASS | F 8T: anydbd 149933, tidb-server 150011 |
| no_operation_error | PASS | F 8T: 0 error rows, 0 failed ops |
| identical_workload_config | PASS | F 8T: record_cnt=100000, op_cnt=100000, warmup_s=10 |
| measured_operation_count | PASS | F 32T: anydbd 149689, tidb-server 149732 |
| no_operation_error | PASS | F 32T: 0 error rows, 0 failed ops |
| identical_workload_config | PASS | F 32T: record_cnt=100000, op_cnt=100000, warmup_s=10 |
| pair_coverage | PASS | 8 of 8 pairs |

## CPU profiles

Sampled with `perf record -F 99 -e cpu-clock:u --call-graph dwarf,16384 -p <server pid>` and ranked with `perf report --stdio --no-children -g folded`. Overhead is self time.

### anydbd A 8T

| rank | self overhead | symbol |
|---:|---:|---|
| 1 | 4.82% | `malloc` |
| 2 | 3.98% | `__vdso_clock_gettime` |
| 3 | 3.52% | `cfree` |
| 4 | 2.81% | `<anydb::sql::EmbedSqlSession as anydb_pg_proto::spi::SqlSessionSpi>::execute_portal::{closure#0}::{closure#0}` |
| 5 | 2.70% | `<anydb_pg_server::session::ActiveSession<anydb::sql::EmbedSqlSession, anydb_pg_repl::service::PgReplService<anydb::repl::EmbedReplBackend>>>::handle_frame_bytes::{closure#0}` |
| 6 | 2.23% | `<anydb_kv::pd::tso::BatchState<alloc::rcs::rc::Rc<anydb_kv::pd::client::PdClient>>>::drain::{closure#0}` |
| 7 | 2.11% | `<anydb::sql::EmbedSqlSession>::run_plan::{closure#0}::{closure#0}` |
| 8 | 1.29% | `<anydb_pg_server::session::ActiveSession<anydb::sql::EmbedSqlSession, anydb_pg_repl::service::PgReplService<anydb::repl::EmbedReplBackend>>>::run::{closure#0}` |
| 9 | 1.29% | `hio_exec::task::vtable::poll_task::<<anydb_grpc::h2::conn::H2CoreConn>::from_split<hio_tcp::split::OwnedReadHalf<hio_linux::select::LinuxDriver>, hio_tcp::split::OwnedWriteHalf<hio_linux::select::LinuxDriver>>::{closure#2}, hio_exec::queue::sched::CoreSched>` |
| 10 | 1.18% | `anydb_store::datum::encode_row_meta` |
| 11 | 1.05% | `<anydb_kv::txn::TiKvTxn<anydb_kv::backend::KvBackend>>::commit_phase::{closure#0}` |
| 12 | 0.82% | `hio_exec::waker::local_clone` |
| 13 | 0.82% | `syscall` |
| 14 | 0.81% | `<anydb::sql::EmbedSqlSession>::run_plan::{closure#0}::{closure#0}::{closure#4}` |
| 15 | 0.71% | `<hio_exec::queue::ctx::CoreContext>::drive_budget_entered` |
| 16 | 0.70% | `<anydb_kv_proto::kvrpcpb::Context as prost::message::Message>::encoded_len` |
| 17 | 0.70% | `<anydb_net::buf::RecvBuf>::push` |
| 18 | 0.70% | `anydb_grpc::grpc::encode_prefixed::<anydb_kv_proto::tikvpb::BatchCommandsRequest>` |
| 19 | 0.70% | `prost::encoding::message::encode::<anydb_kv_proto::kvrpcpb::Context, anydb_grpc::grpc::ProstBuf>` |
| 20 | 0.69% | `<anydb_grpc::h2::stream::GrpcSender>::send_body::{closure#0}` |

- `baseline/ycsb-8core.perf/anydbd-A-8t.top20.txt`

### anydbd A 32T

| rank | self overhead | symbol |
|---:|---:|---|
| 1 | 4.67% | `cfree` |
| 2 | 3.83% | `malloc` |
| 3 | 2.52% | `__vdso_clock_gettime` |
| 4 | 2.34% | `<anydb::sql::EmbedSqlSession>::run_plan::{closure#0}::{closure#0}` |
| 5 | 2.10% | `<anydb_pg_server::session::ActiveSession<anydb::sql::EmbedSqlSession, anydb_pg_repl::service::PgReplService<anydb::repl::EmbedReplBackend>>>::handle_frame_bytes::{closure#0}` |
| 6 | 2.04% | `<anydb::sql::EmbedSqlSession as anydb_pg_proto::spi::SqlSessionSpi>::execute_portal::{closure#0}::{closure#0}` |
| 7 | 1.68% | `hio_exec::task::vtable::poll_task::<<anydb_grpc::h2::conn::H2CoreConn>::from_split<hio_tcp::split::OwnedReadHalf<hio_linux::select::LinuxDriver>, hio_tcp::split::OwnedWriteHalf<hio_linux::select::LinuxDriver>>::{closure#2}, hio_exec::queue::sched::CoreSched>` |
| 8 | 1.20% | `<anydb::sql::EmbedSqlSession as anydb_pg_proto::spi::SqlSessionSpi>::bind::{closure#0}` |
| 9 | 1.08% | `<anydb_kv::pd::tso::BatchState<alloc::rcs::rc::Rc<anydb_kv::pd::client::PdClient>>>::drain::{closure#0}` |
| 10 | 1.02% | `prost::encoding::varint::encode_varint::<anydb_grpc::grpc::ProstBuf>` |
| 11 | 0.96% | `<anydb::sql::EmbedSqlSession>::run_plan::{closure#0}::{closure#0}::{closure#4}` |
| 12 | 0.84% | `<anydb_kv::real::TiKvClient>::prewrite_region::{closure#0}` |
| 13 | 0.84% | `<hio_exec::queue::ctx::CoreContext>::drive_budget_entered` |
| 14 | 0.78% | `<anydb_kv_proto::kvrpcpb::Context as prost::message::Message>::encoded_len` |
| 15 | 0.78% | `<anydb_pg_server::session::ActiveSession<anydb::sql::EmbedSqlSession, anydb_pg_repl::service::PgReplService<anydb::repl::EmbedReplBackend>>>::run::{closure#0}` |
| 16 | 0.78% | `<hio_uring::uring::UringDriver as hio_trait::driver::IoDriver>::submit_wait` |
| 17 | 0.78% | `anydb_store::datum::encode_row_meta` |
| 18 | 0.72% | `<anydb_kv::txn::TiKvTxn<anydb_kv::backend::KvBackend>>::commit_phase::{closure#0}` |
| 19 | 0.72% | `<ihash::hasher::IHasher as core::hash::Hasher>::write_str` |
| 20 | 0.66% | `<anydb::sql::EmbedSqlSession>::run_plan::{closure#0}` |

- `baseline/ycsb-8core.perf/anydbd-A-32t.top20.txt`

### anydbd B 8T

| rank | self overhead | symbol |
|---:|---:|---|
| 1 | 5.06% | `__vdso_clock_gettime` |
| 2 | 3.47% | `<anydb_pg_server::session::ActiveSession<anydb::sql::EmbedSqlSession, anydb_pg_repl::service::PgReplService<anydb::repl::EmbedReplBackend>>>::handle_frame_bytes::{closure#0}` |
| 3 | 3.47% | `malloc` |
| 4 | 2.69% | `<anydb::sql::EmbedSqlSession as anydb_pg_proto::spi::SqlSessionSpi>::execute_portal::{closure#0}::{closure#0}` |
| 5 | 2.69% | `cfree` |
| 6 | 2.29% | `hio_exec::task::vtable::poll_task::<<anydb_grpc::h2::conn::H2CoreConn>::from_split<hio_tcp::split::OwnedReadHalf<hio_linux::select::LinuxDriver>, hio_tcp::split::OwnedWriteHalf<hio_linux::select::LinuxDriver>>::{closure#2}, hio_exec::queue::sched::CoreSched>` |
| 7 | 1.90% | `<anydb_kv::pd::tso::BatchState<alloc::rcs::rc::Rc<anydb_kv::pd::client::PdClient>>>::drain::{closure#0}` |
| 8 | 1.80% | `<anydb::sql::EmbedSqlSession>::run_plan::{closure#0}::{closure#0}` |
| 9 | 1.60% | `<anydb_pg_server::session::ActiveSession<anydb::sql::EmbedSqlSession, anydb_pg_repl::service::PgReplService<anydb::repl::EmbedReplBackend>>>::run::{closure#0}` |
| 10 | 1.60% | `prost::encoding::varint::encode_varint::<anydb_grpc::grpc::ProstBuf>` |
| 11 | 1.30% | `syscall` |
| 12 | 1.20% | `<hio_exec::queue::ctx::CoreContext>::drive_budget_entered` |
| 13 | 1.20% | `anydb_pg_server::encode::send_be` |
| 14 | 1.10% | `<hio_exec::queue::ctx::CoreContext>::next_wakeup_ns` |
| 15 | 0.90% | `<hio_uring::uring::UringDriver as hio_trait::driver::IoDriver>::submit_wait` |
| 16 | 0.90% | `anydb_index::key::encode_key_col_into` |
| 17 | 0.90% | `<ihash::hasher::IHasher as core::hash::Hasher>::write_str` |
| 18 | 0.80% | `<anydb_pg_net::pg_stream::PgStream<anydb_net::stream::IoStream>>::flush::{closure#0}` |
| 19 | 0.80% | `<anydb::sql::EmbedSqlSession as anydb_pg_proto::spi::SqlSessionSpi>::bind::{closure#0}` |
| 20 | 0.80% | `<anydb_kv::real::TiKvClient>::get_mode::{closure#0}` |

- `baseline/ycsb-8core.perf/anydbd-B-8t.top20.txt`

### anydbd B 32T

| rank | self overhead | symbol |
|---:|---:|---|
| 1 | 3.42% | `malloc` |
| 2 | 2.67% | `<anydb_pg_server::session::ActiveSession<anydb::sql::EmbedSqlSession, anydb_pg_repl::service::PgReplService<anydb::repl::EmbedReplBackend>>>::handle_frame_bytes::{closure#0}` |
| 3 | 2.58% | `__vdso_clock_gettime` |
| 4 | 2.53% | `cfree` |
| 5 | 2.21% | `<anydb::sql::EmbedSqlSession as anydb_pg_proto::spi::SqlSessionSpi>::execute_portal::{closure#0}::{closure#0}` |
| 6 | 1.83% | `hio_exec::task::vtable::poll_task::<<anydb_grpc::h2::conn::H2CoreConn>::from_split<hio_tcp::split::OwnedReadHalf<hio_linux::select::LinuxDriver>, hio_tcp::split::OwnedWriteHalf<hio_linux::select::LinuxDriver>>::{closure#2}, hio_exec::queue::sched::CoreSched>` |
| 7 | 1.50% | `prost::encoding::varint::encode_varint::<anydb_grpc::grpc::ProstBuf>` |
| 8 | 1.33% | `<anydb_kv::pd::tso::BatchState<alloc::rcs::rc::Rc<anydb_kv::pd::client::PdClient>>>::drain::{closure#0}` |
| 9 | 1.29% | `<anydb_pg_server::session::ActiveSession<anydb::sql::EmbedSqlSession, anydb_pg_repl::service::PgReplService<anydb::repl::EmbedReplBackend>>>::run::{closure#0}` |
| 10 | 1.28% | `<hio_exec::queue::ctx::CoreContext>::drive_budget_entered` |
| 11 | 1.15% | `anydb_expr::eval::row::eval_row` |
| 12 | 1.10% | `<anydb::sql::EmbedSqlSession>::run_plan::{closure#0}::{closure#0}` |
| 13 | 0.98% | `hio_exec::task::vtable::poll_task::<<anydb_grpc::h2::conn::H2CoreConn>::from_split<hio_tcp::split::OwnedReadHalf<hio_linux::select::LinuxDriver>, hio_tcp::split::OwnedWriteHalf<hio_linux::select::LinuxDriver>>::{closure#0}, hio_exec::queue::sched::CoreSched>` |
| 14 | 0.95% | `<anydb_kv::real::TiKvClient>::get_mode::{closure#0}` |
| 15 | 0.75% | `hio_uring::uring::reap::reap` |
| 16 | 0.72% | `prost::encoding::message::merge::<alloc::boxed::Box<anydb_kv_proto::kvrpcpb::stat::ExecDetailsV2>, &mut &[u8]>` |
| 17 | 0.66% | `realloc` |
| 18 | 0.64% | `<anydb::sql::EmbedSqlSession as anydb_pg_proto::spi::SqlSessionSpi>::bind::{closure#0}` |
| 19 | 0.61% | `<hio_sync::notify::Notify>::notify_waiter_li` |
| 20 | 0.61% | `<hio_uring::uring::UringDriver>::sock_recv::<hio_buf::slice::Slice<hio_buf::pool::buf::PooledBuf>>::{closure#0}` |

- `baseline/ycsb-8core.perf/anydbd-B-32t.top20.txt`

### anydbd C 8T

| rank | self overhead | symbol |
|---:|---:|---|
| 1 | 5.25% | `__vdso_clock_gettime` |
| 2 | 3.22% | `malloc` |
| 3 | 2.66% | `cfree` |
| 4 | 2.57% | `hio_exec::task::vtable::poll_task::<<anydb_grpc::h2::conn::H2CoreConn>::from_split<hio_tcp::split::OwnedReadHalf<hio_linux::select::LinuxDriver>, hio_tcp::split::OwnedWriteHalf<hio_linux::select::LinuxDriver>>::{closure#2}, hio_exec::queue::sched::CoreSched>` |
| 5 | 2.48% | `<anydb::sql::EmbedSqlSession as anydb_pg_proto::spi::SqlSessionSpi>::execute_portal::{closure#0}::{closure#0}` |
| 6 | 2.39% | `hio_exec::task::vtable::poll_task::<<anydb_grpc::h2::conn::H2CoreConn>::from_split<hio_tcp::split::OwnedReadHalf<hio_linux::select::LinuxDriver>, hio_tcp::split::OwnedWriteHalf<hio_linux::select::LinuxDriver>>::{closure#0}, hio_exec::queue::sched::CoreSched>` |
| 7 | 2.30% | `<anydb_pg_server::session::ActiveSession<anydb::sql::EmbedSqlSession, anydb_pg_repl::service::PgReplService<anydb::repl::EmbedReplBackend>>>::handle_frame_bytes::{closure#0}` |
| 8 | 2.20% | `<anydb_kv::pd::tso::BatchState<alloc::rcs::rc::Rc<anydb_kv::pd::client::PdClient>>>::drain::{closure#0}` |
| 9 | 1.48% | `prost::encoding::varint::encode_varint::<anydb_grpc::grpc::ProstBuf>` |
| 10 | 1.38% | `<anydb_kv::real::TiKvClient>::get_mode::{closure#0}` |
| 11 | 1.28% | `<anydb_pg_server::session::ActiveSession<anydb::sql::EmbedSqlSession, anydb_pg_repl::service::PgReplService<anydb::repl::EmbedReplBackend>>>::run::{closure#0}` |
| 12 | 1.19% | `syscall` |
| 13 | 1.11% | `<anydb_kv_proto::kvrpcpb::Context as prost::message::Message>::encoded_len` |
| 14 | 1.01% | `<anydb::sql::EmbedSqlSession>::run_plan::{closure#0}::{closure#0}` |
| 15 | 1.01% | `hio_exec::task::vtable::poll_task::<<anydb_kv::pd::tso::TsoBatcher<alloc::rcs::rc::Rc<anydb_kv::pd::client::PdClient>>>::tso::{closure#0}::{closure#0}, hio_exec::queue::sched::CoreSched>` |
| 16 | 1.01% | `hio_uring::uring::reap::reap` |
| 17 | 0.92% | `<hio_uring::uring::UringDriver as hio_trait::driver::IoDriver>::submit_wait` |
| 18 | 0.83% | `anydb_kv::real::retry::run_region_retry_mode::<anydb_kv_proto::kvrpcpb::txn::GetResponse, <anydb_kv::real::TiKvClient>::kv_retry<anydb_kv_proto::kvrpcpb::txn::GetResponse, <anydb_kv::real::TiKvClient>::get_one::{closure#0}::{closure#0}, anydb_kv::real::route::pick_get>::{closure#0}::{closure#0}, <anydb_kv::real::TiKvClient>::kv_retry<anydb_kv_proto::kvrpcpb::txn::GetResponse, <anydb_kv::real::TiKvClient>::get_one::{closure#0}::{closure#0}, anydb_kv::real::route::pick_get>::{closure#0}::{closure#0}::{closure#1}, <anydb_kv::real::TiKvClient>::kv_retry<anydb_kv_proto::kvrpcpb::txn::GetResponse, <anydb_kv::real::TiKvClient>::get_one::{closure#0}::{closure#0}, anydb_kv::real::route::pick_get>::{closure#0}::{closure#1}, <anydb_kv::real::TiKvClient>::kv_retry<anydb_kv_proto::kvrpcpb::txn::GetResponse, <anydb_kv::real::TiKvClient>::get_one::{closure#0}::{closure#0}, anydb_kv::real::route::pick_get>::{closure#0}::{closure#1}::{closure#0}>::{closure#0}::{closure#0}::{closure#0}` |
| 19 | 0.83% | `std::sys::backtrace::__rust_begin_short_backtrace::<hio::rt::orch::run_each_in<hio_linux::select::LinuxPlatform, hio::rt::runtime::Runtime, hio_exec::exec::SystemClock, hio::rt::orch::run_each_with_topo<anydb::instance::topology::run_topology_with_plugin_set_and_usage<anydb_srv::server::pg::topology::topology_until_with_plugin_set::{closure#2}, anydb_srv::server::pg::topology::topology_until_with_plugin_set::{closure#2}::{closure#0}>::{closure#1}, anydb::instance::topology::run_topology_with_plugin_set_and_usage<anydb_srv::server::pg::topology::topology_until_with_plugin_set::{closure#2}, anydb_srv::server::pg::topology::topology_until_with_plugin_set::{closure#2}::{closure#0}>::{closure#1}::{closure#0}, (anydb::instance::topology::CoreBoot, core::result::Result<(), alloc::string::String>)>::{closure#0}, anydb::instance::topology::run_topology_with_plugin_set_and_usage<anydb_srv::server::pg::topology::topology_until_with_plugin_set::{closure#2}, anydb_srv::server::pg::topology::topology_until_with_plugin_set::{closure#2}::{closure#0}>::{closure#1}, anydb::instance::topology::run_topology_with_plugin_set_and_usage<anydb_srv::server::pg::topology::topology_until_with_plugin_set::{closure#2}, anydb_srv::server::pg::topology::topology_until_with_plugin_set::{closure#2}::{closure#0}>::{closure#1}::{closure#0}, (anydb::instance::topology::CoreBoot, core::result::Result<(), alloc::string::String>)>::{closure#0}::{closure#0}, core::result::Result<(anydb::instance::topology::CoreBoot, core::result::Result<(), alloc::string::String>), core::io::error::Error>>` |
| 20 | 0.82% | `<hio_exec::queue::ctx::CoreContext>::next_wakeup_ns` |

- `baseline/ycsb-8core.perf/anydbd-C-8t.top20.txt`

### anydbd C 32T

| rank | self overhead | symbol |
|---:|---:|---|
| 1 | 3.84% | `__vdso_clock_gettime` |
| 2 | 3.67% | `malloc` |
| 3 | 3.12% | `<anydb::sql::EmbedSqlSession as anydb_pg_proto::spi::SqlSessionSpi>::execute_portal::{closure#0}::{closure#0}` |
| 4 | 2.55% | `cfree` |
| 5 | 2.52% | `<anydb_pg_server::session::ActiveSession<anydb::sql::EmbedSqlSession, anydb_pg_repl::service::PgReplService<anydb::repl::EmbedReplBackend>>>::handle_frame_bytes::{closure#0}` |
| 6 | 1.91% | `prost::encoding::varint::encode_varint::<anydb_grpc::grpc::ProstBuf>` |
| 7 | 1.56% | `hio_exec::task::vtable::poll_task::<<anydb_grpc::h2::conn::H2CoreConn>::from_split<hio_tcp::split::OwnedReadHalf<hio_linux::select::LinuxDriver>, hio_tcp::split::OwnedWriteHalf<hio_linux::select::LinuxDriver>>::{closure#2}, hio_exec::queue::sched::CoreSched>` |
| 8 | 1.54% | `<hio_exec::queue::ctx::CoreContext>::drive_budget_entered` |
| 9 | 1.37% | `<anydb_pg_server::session::ActiveSession<anydb::sql::EmbedSqlSession, anydb_pg_repl::service::PgReplService<anydb::repl::EmbedReplBackend>>>::run::{closure#0}` |
| 10 | 1.14% | `hio_exec::task::vtable::poll_task::<<anydb_grpc::h2::conn::H2CoreConn>::from_split<hio_tcp::split::OwnedReadHalf<hio_linux::select::LinuxDriver>, hio_tcp::split::OwnedWriteHalf<hio_linux::select::LinuxDriver>>::{closure#0}, hio_exec::queue::sched::CoreSched>` |
| 11 | 1.09% | `<anydb_kv::real::TiKvClient>::get_mode::{closure#0}` |
| 12 | 1.06% | `std::sys::backtrace::__rust_begin_short_backtrace::<hio::rt::orch::run_each_in<hio_linux::select::LinuxPlatform, hio::rt::runtime::Runtime, hio_exec::exec::SystemClock, hio::rt::orch::run_each_with_topo<anydb::instance::topology::run_topology_with_plugin_set_and_usage<anydb_srv::server::pg::topology::topology_until_with_plugin_set::{closure#2}, anydb_srv::server::pg::topology::topology_until_with_plugin_set::{closure#2}::{closure#0}>::{closure#1}, anydb::instance::topology::run_topology_with_plugin_set_and_usage<anydb_srv::server::pg::topology::topology_until_with_plugin_set::{closure#2}, anydb_srv::server::pg::topology::topology_until_with_plugin_set::{closure#2}::{closure#0}>::{closure#1}::{closure#0}, (anydb::instance::topology::CoreBoot, core::result::Result<(), alloc::string::String>)>::{closure#0}, anydb::instance::topology::run_topology_with_plugin_set_and_usage<anydb_srv::server::pg::topology::topology_until_with_plugin_set::{closure#2}, anydb_srv::server::pg::topology::topology_until_with_plugin_set::{closure#2}::{closure#0}>::{closure#1}, anydb::instance::topology::run_topology_with_plugin_set_and_usage<anydb_srv::server::pg::topology::topology_until_with_plugin_set::{closure#2}, anydb_srv::server::pg::topology::topology_until_with_plugin_set::{closure#2}::{closure#0}>::{closure#1}::{closure#0}, (anydb::instance::topology::CoreBoot, core::result::Result<(), alloc::string::String>)>::{closure#0}::{closure#0}, core::result::Result<(anydb::instance::topology::CoreBoot, core::result::Result<(), alloc::string::String>), core::io::error::Error>>` |
| 13 | 1.00% | `syscall` |
| 14 | 0.96% | `<anydb::sql::EmbedSqlSession as anydb_pg_proto::spi::SqlSessionSpi>::bind::{closure#0}` |
| 15 | 0.87% | `<anydb_kv::pd::tso::BatchState<alloc::rcs::rc::Rc<anydb_kv::pd::client::PdClient>>>::drain::{closure#0}` |
| 16 | 0.83% | `anydb_kv::real::retry::run_region_retry_mode::<anydb_kv_proto::kvrpcpb::txn::GetResponse, <anydb_kv::real::TiKvClient>::kv_retry<anydb_kv_proto::kvrpcpb::txn::GetResponse, <anydb_kv::real::TiKvClient>::get_one::{closure#0}::{closure#0}, anydb_kv::real::route::pick_get>::{closure#0}::{closure#0}, <anydb_kv::real::TiKvClient>::kv_retry<anydb_kv_proto::kvrpcpb::txn::GetResponse, <anydb_kv::real::TiKvClient>::get_one::{closure#0}::{closure#0}, anydb_kv::real::route::pick_get>::{closure#0}::{closure#0}::{closure#1}, <anydb_kv::real::TiKvClient>::kv_retry<anydb_kv_proto::kvrpcpb::txn::GetResponse, <anydb_kv::real::TiKvClient>::get_one::{closure#0}::{closure#0}, anydb_kv::real::route::pick_get>::{closure#0}::{closure#1}, <anydb_kv::real::TiKvClient>::kv_retry<anydb_kv_proto::kvrpcpb::txn::GetResponse, <anydb_kv::real::TiKvClient>::get_one::{closure#0}::{closure#0}, anydb_kv::real::route::pick_get>::{closure#0}::{closure#1}::{closure#0}>::{closure#0}::{closure#0}::{closure#0}` |
| 17 | 0.83% | `anydb_expr::eval::row::eval_row` |
| 18 | 0.82% | `hio_exec::task::vtable::poll_task::<anydb_grpc::batch_mux::flush_queue::{closure#0}, hio_exec::queue::sched::CoreSched>` |
| 19 | 0.79% | `hio_uring::uring::reap::reap` |
| 20 | 0.78% | `anydb::sql::exec_bridge::fast_select::execute_point_select_autocommit::{closure#0}` |

- `baseline/ycsb-8core.perf/anydbd-C-32t.top20.txt`

### anydbd F 8T

| rank | self overhead | symbol |
|---:|---:|---|
| 1 | 4.66% | `__vdso_clock_gettime` |
| 2 | 3.31% | `malloc` |
| 3 | 3.23% | `cfree` |
| 4 | 2.93% | `<anydb_pg_server::session::ActiveSession<anydb::sql::EmbedSqlSession, anydb_pg_repl::service::PgReplService<anydb::repl::EmbedReplBackend>>>::handle_frame_bytes::{closure#0}` |
| 5 | 2.26% | `<anydb::sql::EmbedSqlSession as anydb_pg_proto::spi::SqlSessionSpi>::execute_portal::{closure#0}::{closure#0}` |
| 6 | 1.81% | `<anydb::sql::EmbedSqlSession>::run_plan::{closure#0}::{closure#0}` |
| 7 | 1.13% | `prost::encoding::varint::encode_varint::<anydb_grpc::grpc::ProstBuf>` |
| 8 | 1.06% | `<anydb::sql::EmbedSqlSession as anydb_pg_proto::spi::SqlSessionSpi>::bind::{closure#0}` |
| 9 | 1.06% | `<anydb_kv::pd::tso::BatchState<alloc::rcs::rc::Rc<anydb_kv::pd::client::PdClient>>>::drain::{closure#0}` |
| 10 | 1.06% | `<anydb_pg_server::session::ActiveSession<anydb::sql::EmbedSqlSession, anydb_pg_repl::service::PgReplService<anydb::repl::EmbedReplBackend>>>::run::{closure#0}` |
| 11 | 1.06% | `hio_exec::task::vtable::poll_task::<<anydb_grpc::h2::conn::H2CoreConn>::from_split<hio_tcp::split::OwnedReadHalf<hio_linux::select::LinuxDriver>, hio_tcp::split::OwnedWriteHalf<hio_linux::select::LinuxDriver>>::{closure#2}, hio_exec::queue::sched::CoreSched>` |
| 12 | 0.99% | `<anydb_kv::txn::TiKvTxn<anydb_kv::backend::KvBackend>>::commit_phase::{closure#0}` |
| 13 | 0.92% | `core::ptr::drop_glue::<anydb_base::datum::OwnedDatum>` |
| 14 | 0.91% | `<hio_exec::queue::ctx::CoreContext>::drive_budget_entered` |
| 15 | 0.84% | `<anydb::sql::EmbedSqlSession>::decode_param_li` |
| 16 | 0.84% | `anydb_pg_server::encode::send_be` |
| 17 | 0.76% | `syscall` |
| 18 | 0.76% | `<anydb_pg_net::pg_stream::PgStream<anydb_net::stream::IoStream>>::flush::{closure#0}` |
| 19 | 0.69% | `<anydb_kv_proto::kvrpcpb::Context as prost::message::Message>::encoded_len` |
| 20 | 0.69% | `<ihash::hasher::IHasher as core::hash::Hasher>::write_str` |

- `baseline/ycsb-8core.perf/anydbd-F-8t.top20.txt`

### anydbd F 32T

| rank | self overhead | symbol |
|---:|---:|---|
| 1 | 3.98% | `malloc` |
| 2 | 3.17% | `cfree` |
| 3 | 2.99% | `__vdso_clock_gettime` |
| 4 | 2.77% | `<anydb::sql::EmbedSqlSession>::run_plan::{closure#0}::{closure#0}` |
| 5 | 2.46% | `<anydb_pg_server::session::ActiveSession<anydb::sql::EmbedSqlSession, anydb_pg_repl::service::PgReplService<anydb::repl::EmbedReplBackend>>>::handle_frame_bytes::{closure#0}` |
| 6 | 2.09% | `<anydb::sql::EmbedSqlSession as anydb_pg_proto::spi::SqlSessionSpi>::execute_portal::{closure#0}::{closure#0}` |
| 7 | 1.46% | `prost::encoding::varint::encode_varint::<anydb_grpc::grpc::ProstBuf>` |
| 8 | 1.19% | `<anydb_kv::real::TiKvClient>::get_mode::{closure#0}` |
| 9 | 1.18% | `<anydb_pg_server::session::ActiveSession<anydb::sql::EmbedSqlSession, anydb_pg_repl::service::PgReplService<anydb::repl::EmbedReplBackend>>>::run::{closure#0}` |
| 10 | 1.10% | `hio_exec::task::vtable::poll_task::<<anydb_grpc::h2::conn::H2CoreConn>::from_split<hio_tcp::split::OwnedReadHalf<hio_linux::select::LinuxDriver>, hio_tcp::split::OwnedWriteHalf<hio_linux::select::LinuxDriver>>::{closure#2}, hio_exec::queue::sched::CoreSched>` |
| 11 | 1.05% | `<anydb_kv::pd::tso::BatchState<alloc::rcs::rc::Rc<anydb_kv::pd::client::PdClient>>>::drain::{closure#0}` |
| 12 | 1.01% | `anydb_expr::eval::row::eval_row` |
| 13 | 1.00% | `prost::encoding::message::encode::<anydb_kv_proto::kvrpcpb::Context, anydb_grpc::grpc::ProstBuf>` |
| 14 | 0.97% | `<hio_exec::queue::ctx::CoreContext>::drive_budget_entered` |
| 15 | 0.79% | `hio_exec::task::vtable::poll_task::<anydb_grpc::batch_mux::flush_queue::{closure#0}, hio_exec::queue::sched::CoreSched>` |
| 16 | 0.73% | `<anydb_kv_proto::kvrpcpb::Context as prost::message::Message>::encoded_len` |
| 17 | 0.72% | `<alloc::raw_vec::RawVecInner>::finish_grow` |
| 18 | 0.69% | `hio_exec::task::vtable::poll_task::<<anydb_grpc::h2::conn::H2CoreConn>::from_split<hio_tcp::split::OwnedReadHalf<hio_linux::select::LinuxDriver>, hio_tcp::split::OwnedWriteHalf<hio_linux::select::LinuxDriver>>::{closure#0}, hio_exec::queue::sched::CoreSched>` |
| 19 | 0.66% | `<anydb_kv::txn::TiKvTxn<anydb_kv::backend::KvBackend>>::commit_phase::{closure#0}` |
| 20 | 0.65% | `<anydb::sql::EmbedSqlSession as anydb_pg_proto::spi::SqlSessionSpi>::bind::{closure#0}` |

- `baseline/ycsb-8core.perf/anydbd-F-32t.top20.txt`

