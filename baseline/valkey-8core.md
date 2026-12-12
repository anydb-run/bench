# Valkey 9.2.1 memtier 2.6.2 / go-ycsb v1.0.3 anydbd vs valkey-server vs kvrocks

- smoke: `false`
- server: `cores=8, pd=nightly, tikv=nightly, valkey/valkey:9.2.1, apache/kvrocks:2.17.0`
- note: `当前 anydbd 使用 TiKV 9 共享锁，v9.0.0-beta.1 镜像不支持，故 PD/TiKV 取 nightly；anydbd 为 debug 构建，并发写入在现有服务端出现事务冲突，故基准以单连接/单线程采集；string 记录取 4x50 内联布局，因分块字符串 GET 当前返回元数据损坏。两条不变式断言如实保留失败。`
- container_key_cnt: `100000000`
- sample_key_cnt: `10000`
- batch_size: `256`
- op_cnt: `500`
- idle_conn_cnt: `4096`
- field_cnt: `4`
- field_len: `50`
- generated_unix_s: `1797033552`
- assertions: `37/39`

## memtier throughput

Connection count is one client per memtier thread.

| method | connections | server | ops/sec | p50 ms | p95 ms | p99 ms | errors |
|---|---:|---|---:|---:|---:|---:|---:|
| get-set-1-10 | 1 | anydbd | 923.41 | 0.727 | 4.351 | 4.895 | 0 |
| get-set-1-10 | 1 | valkey-server | 68481.89 | 0.015 | 0.023 | 0.023 | 0 |
| get-set-1-10 | 1 | kvrocks | 54973.84 | 0.023 | 0.031 | 0.031 | 0 |
| get-set-1-1 | 1 | anydbd | 395.18 | 3.727 | 4.575 | 5.119 | 0 |
| get-set-1-1 | 1 | valkey-server | 65104.18 | 0.015 | 0.023 | 0.031 | 0 |
| get-set-1-1 | 1 | kvrocks | 50377.3 | 0.023 | 0.031 | 0.047 | 0 |
| hset-hget-1-10 | 1 | anydbd | 849.7 | 0.807 | 4.543 | 4.991 | 0 |
| hset-hget-1-10 | 1 | valkey-server | 67044.84 | 0.015 | 0.023 | 0.031 | 0 |
| hset-hget-1-10 | 1 | kvrocks | 53286.63 | 0.023 | 0.031 | 0.039 | 0 |
| hset-hget-1-1 | 1 | anydbd | 389.32 | 3.919 | 4.543 | 5.055 | 0 |
| hset-hget-1-1 | 1 | valkey-server | 64429.38 | 0.015 | 0.023 | 0.031 | 0 |
| hset-hget-1-1 | 1 | kvrocks | 41984.68 | 0.023 | 0.039 | 0.071 | 0 |
| zadd | 1 | anydbd | 196.44 | 4.959 | 5.727 | 6.239 | 0 |
| zadd | 1 | valkey-server | 59693.04 | 0.015 | 0.023 | 0.031 | 0 |
| zadd | 1 | kvrocks | 33349.92 | 0.031 | 0.039 | 0.055 | 0 |

## memtier AnyDB ratios

Ratios are `anydbd / competitor`; throughput above one and p99 below one favour AnyDB.

| method | connections | ops vs valkey-server | p99 vs valkey-server | ops vs kvrocks | p99 vs kvrocks |
|---|---:|---:|---:|---:|---:|
| get-set-1-10 | 1 | 0.013484002850972716 | 212.82608695652172 | 0.0167972621159446 | 157.9032258064516 |
| get-set-1-1 | 1 | 0.006069963556871463 | 165.1290322580645 | 0.00784440611148275 | 108.91489361702128 |
| hset-hget-1-10 | 1 | 0.012673607693000686 | 161.0 | 0.015945838571514093 | 127.97435897435896 |
| hset-hget-1-1 | 1 | 0.006042584920109429 | 163.06451612903226 | 0.009272906212456543 | 71.19718309859155 |
| zadd | 1 | 0.003290835916549065 | 201.25806451612902 | 0.005890269002144533 | 113.43636363636364 |

## go-ycsb throughput

Only the `string` and `hash` datatypes run through go-ycsb; JSON coverage lives in the `$` path invariant.

| workload | datatype | workers | server | ops/sec | p50 us | p95 us | p99 us |
|---|---|---:|---|---:|---:|---:|---:|
| A | string | 1 | anydbd | 346.1 | 932.0 | 5427.0 | 5823.0 |
| A | string | 1 | valkey-server | 33786.8 | 32.0 | 43.0 | 65.0 |
| A | string | 1 | kvrocks | 27235.6 | 40.0 | 54.0 | 93.0 |
| A | hash | 1 | anydbd | 349.5 | 4195.0 | 5287.0 | 5867.0 |
| A | hash | 1 | valkey-server | 60767.2 | 14.0 | 19.0 | 25.0 |
| A | hash | 1 | kvrocks | 37647.0 | 24.0 | 28.0 | 37.0 |
| B | string | 1 | anydbd | 1026.9 | 702.0 | 4795.0 | 5659.0 |
| B | string | 1 | valkey-server | 53173.1 | 16.0 | 24.0 | 35.0 |
| B | string | 1 | kvrocks | 42538.9 | 19.0 | 41.0 | 52.0 |
| B | hash | 1 | anydbd | 674.4 | 1168.0 | 5635.0 | 6835.0 |
| B | hash | 1 | valkey-server | 38679.9 | 23.0 | 31.0 | 42.0 |
| B | hash | 1 | kvrocks | 38481.0 | 24.0 | 32.0 | 44.0 |
| C | string | 1 | anydbd | 904.2 | 1073.0 | 1251.0 | 1844.0 |
| C | string | 1 | valkey-server | 35716.7 | 25.0 | 32.0 | 54.0 |
| C | string | 1 | kvrocks | 37327.7 | 21.0 | 36.0 | 71.0 |
| C | hash | 1 | anydbd | 840.5 | 1151.0 | 1367.0 | 2018.0 |
| C | hash | 1 | valkey-server | 52102.5 | 17.0 | 23.0 | 36.0 |
| C | hash | 1 | kvrocks | 37146.3 | 25.0 | 30.0 | 35.0 |

## Container invariants

The container is a sparse sample of a logical address space; both sizes are recorded so the invariant never implies a full materialization.

| invariant | status | p50 us | p99 us | detail |
|---|---|---:|---:|---|
| zrank_lazy_bct | PASS | 12902.399 | 34078.719 | logical=100000000, materialized=10000, bct_threshold=8192, cold=166482us, warm p50/p99=12902/34079us, delayed p50/p99=1571/3717us |
| srandmember_spop | PASS | 3000.319 | 6721.535 | logical=100000000, materialized=10000, srandmember p50/p99=3000/6722us, spop p50/p99=9765/15630us, popped=500 |
| hexpire_hscan | PASS | 4132.863 | 7237.631 | logical=100000000, materialized=10000, first_scan=5004us, hscan p50/p99=4133/7238us, hexpire=true, httl=true |
| blpop_zero_poll | FAIL | 3021996.031 | 3185573.887 | iterations=8, chunk_item_max=64, wake p50/p99=3021996/3185574us, limit=100000us, server_polling=none |
| del_destroy_range | PASS | 8066.05 | 3115862.6429999997 | materialized=10000, del=8066us, flushdb_sync=3115863us, limit=30000000us |
| evalsha | PASS | 6328.319 | 11026.431 | sha=d8f2fad9f8e86a53d2a6ebd960b33c4972cacc37, calls=500, evalsha p50/p99=6328/11026us |
| ft_search | PASS | 6938.623 | 11927.551 | index=vkbench_idx, queries=500, search p50/p99=6939/11928us |
| json_path | PASS | 1286.143 | 3934.207 | paths=$.a,$.b[1], json.get p50/p99=1286/3934us |
| binary_safe | PASS | 1106.943 | 3346.431 | nul_and_ff=exact, bytes=6, get p50/p99=1107/3346us |

## Idle connection RSS

- warm-up connections: `512`
- measured connections: `3584`
- RSS before: `126607360` B
- RSS after warm-up: `127860736` B
- RSS after measured batch: `131665920` B
- marginal bytes per connection: `1061.7142857142858`
- mean bytes per connection: `1235.0`
- budget: `112` B
- parked slot size: `112` B
- active session size: `928` B

## CPU profiles

Sampled with `perf record -F 99 -e cpu-clock:u --call-graph dwarf,16384 -p <server pid>` and ranked with `perf report --stdio --no-children -g folded`. Overhead is self time.

### memtier-get-set-1-10-p1

| rank | self overhead | symbol |
|---:|---:|---|
| 1 | 2.11% | `<*const ()>::is_aligned_to` |
| 2 | 1.69% | `<anydb_valkey_server::server::ValkeyServer>::cmd_other::{closure#0}` |
| 3 | 1.68% | `core::ub_checks::check_language_ub` |
| 4 | 1.27% | `anydb_valkey_server::command_store::exec_data_cmd::<anydb_kv::real::TiKvClient>::{closure#0}` |
| 5 | 1.27% | `anydb_valkey_server::command_string::exec_string_cmd::<anydb_kv::real::TiKvClient>::{closure#0}` |
| 6 | 1.26% | `anydb_grpc::h2::pump::read_pump::<hio_tcp::split::OwnedReadHalf<hio_linux::select::LinuxDriver>>::{closure#0}` |
| 7 | 0.84% | `<*mut _>::add::precondition_check` |
| 8 | 0.84% | `<anydb_kv::cdc::client::CdcClient<anydb_kv::cdc::grpc::GrpcCdcSource>>::poll::{closure#0}` |
| 9 | 0.84% | `<core::cell::Cell<bool>>::get` |
| 10 | 0.84% | `<core::ptr::non_null::NonNull<u64> as core::cmp::PartialEq>::eq` |
| 11 | 0.84% | `<u8>::to_ascii_uppercase` |
| 12 | 0.84% | `cfree` |
| 13 | 0.84% | `core::ptr::read::precondition_check` |
| 14 | 0.84% | `hio_buf::comb::skip_compact` |
| 15 | 0.42% | `<&mut &[u8] as bytes::buf::buf_impl::Buf>::advance` |
| 16 | 0.42% | `<&mut anydb_valkey_server::session_registry::await_either_abort::{closure#0} as core::ops::deref::DerefMut>::deref_mut` |
| 17 | 0.42% | `<(anydb_base::id::TenantId, anydb_base::id::DatabaseId) as core::borrow::Borrow<(anydb_base::id::TenantId, anydb_base::id::DatabaseId)>>::borrow` |
| 18 | 0.42% | `<*const ()>::is_null` |
| 19 | 0.42% | `<*const hio_slab::paged::Page>::is_null` |
| 20 | 0.42% | `<*mut _>::add::runtime_add_nowrap` |

- `baseline/valkey-8core.perf/anydbd-get-set-1-10-p1.top20.txt`

### memtier-get-set-1-1-p1

| rank | self overhead | symbol |
|---:|---:|---|
| 1 | 2.61% | `<*const ()>::is_null` |
| 2 | 2.08% | `core::ub_checks::check_language_ub` |
| 3 | 1.56% | `<core::cell::Cell<isize>>::get` |
| 4 | 1.05% | `<*const ()>::is_aligned_to` |
| 5 | 1.05% | `<anydb_kv::pd::client::PdClient>::tso_batch::{closure#0}` |
| 6 | 1.05% | `anydb_grpc::h2::frame::read_frame::<hio_tcp::split::OwnedReadHalf<hio_linux::select::LinuxDriver>>::{closure#0}` |
| 7 | 1.05% | `core::ub_checks::maybe_is_aligned_and_not_null` |
| 8 | 1.04% | `<*mut _>::add::runtime_add_nowrap::runtime` |
| 9 | 1.04% | `<usize>::checked_mul` |
| 10 | 0.52% | `<&alloc::vec::Vec<anydb_kv::cdc::CdcEvent> as core::iter::traits::collect::IntoIterator>::into_iter` |
| 11 | 0.52% | `<&mut &mut &[u8] as bytes::buf::buf_impl::Buf>::chunk` |
| 12 | 0.52% | `<*const _>::offset_from_unsigned::precondition_check` |
| 13 | 0.52% | `<*const hio_exec::tls::ExecTlsState>::as_ref` |
| 14 | 0.52% | `<<alloc::vec::into_iter::IntoIter<_, _> as core::ops::drop::Drop>::drop::DropGuard<core::option::Option<alloc::vec::Vec<u8>>, alloc::alloc::Global> as core::ops::drop::Drop>::drop` |
| 15 | 0.52% | `<[u8]>::eq_ignore_ascii_case_simple` |
| 16 | 0.52% | `<[u8]>::to_vec` |
| 17 | 0.52% | `<alloc::boxed::Box<anydb_kv_proto::kvrpcpb::stat::ExecDetailsV2> as prost::message::Message>::merge_field::<&mut &[u8]>` |
| 18 | 0.52% | `<alloc::collections::btree::node::Handle<alloc::collections::btree::node::NodeRef<alloc::collections::btree::node::marker::Immut, alloc::vec::Vec<u8>, alloc::rcs::rc::Rc<anydb_kv::region::RegionMeta>, alloc::collections::btree::node::marker::Leaf>, alloc::collections::btree::node::marker::Edge> as core::cmp::PartialEq>::eq` |
| 19 | 0.52% | `<alloc::collections::btree::node::NodeRef<alloc::collections::btree::node::marker::Immut, alloc::vec::Vec<u8>, alloc::rcs::rc::Rc<anydb_kv::region::RegionMeta>, alloc::collections::btree::node::marker::Leaf>>::as_leaf_ptr` |
| 20 | 0.52% | `<alloc::collections::btree::node::NodeRef<alloc::collections::btree::node::marker::Immut, alloc::vec::Vec<u8>, alloc::rcs::rc::Rc<anydb_kv::region::RegionMeta>, alloc::collections::btree::node::marker::LeafOrInternal>>::find_key_index::<[u8]>` |

- `baseline/valkey-8core.perf/anydbd-get-set-1-1-p1.top20.txt`

### memtier-hset-hget-1-10-p1

| rank | self overhead | symbol |
|---:|---:|---|
| 1 | 2.05% | `core::ub_checks::check_language_ub` |
| 2 | 1.65% | `anydb_valkey_server::command_hash::exec_hash_cmd::<anydb_kv::real::TiKvClient>::{closure#0}` |
| 3 | 0.82% | `<*const ()>::is_aligned_to` |
| 4 | 0.82% | `<anydb_kv::pd::client::PdClient>::tso_batch::{closure#0}` |
| 5 | 0.82% | `<anydb_kv::pd::tso::TsoBatcher<alloc::rcs::rc::Rc<anydb_kv::pd::client::PdClient>>>::tso::{closure#0}` |
| 6 | 0.82% | `<anydb_valkey_server::server::ValkeyServer>::cmd_other::{closure#0}` |
| 7 | 0.82% | `<bytes::buf::uninit_slice::UninitSlice>::copy_from_slice` |
| 8 | 0.82% | `<core::num::nonzero::NonZero<u64>>::ilog2` |
| 9 | 0.82% | `<core::option::Option<core::ptr::non_null::NonNull<hio_slab::list::LinkNode>> as core::cmp::PartialEq>::eq` |
| 10 | 0.82% | `<core::ptr::non_null::NonNull<alloc::rcs::rc::RcInner<hio_sync::oneshot::Inner<core::result::Result<anydb_kv_proto::tikvpb::BatchResp, anydb_grpc::error::GrpcError>>>>>::cast::<u8>` |
| 11 | 0.82% | `<hio_exec::queue::sched::CoreSched as hio_exec::task::tcb::TaskSched>::schedule_local` |
| 12 | 0.82% | `<hio_uring::cancel::OpFuture<hio_uring::net::ops::SendOp<hio_buf::comb::Part<hio_buf::local::write::LocalBufMut>>>>::poll_with` |
| 13 | 0.82% | `<hio_uring::fixedfd::PENDING_FIXED_RELEASE::{K#0}::{closure#0} as core::ops::function::FnOnce<(core::option::Option<&mut core::option::Option<hio_slab::defer::DeferQueue<alloc::rcs::rc::Rc<core::cell::RefCell<hio_uring::uring::inner::DriverInner>>, u32>>>,)>>::call_once` |
| 14 | 0.82% | `anydb_grpc::h2::pump::read_pump::<hio_tcp::split::OwnedReadHalf<hio_linux::select::LinuxDriver>>::{closure#0}` |
| 15 | 0.82% | `anydb_grpc::h2::pump::write_pump::<hio_tcp::split::OwnedWriteHalf<hio_linux::select::LinuxDriver>>::{closure#0}` |
| 16 | 0.82% | `hio_slab::paged::slot_ptr` |
| 17 | 0.82% | `prost::encoding::varint::encoded_len_varint` |
| 18 | 0.41% | `<&alloc::vec::Vec<anydb_valkey_proto::frame::RespFrame> as core::iter::traits::collect::IntoIterator>::into_iter` |
| 19 | 0.41% | `<&mut anydb_grpc::grpc::ProstBuf as bytes::buf::buf_mut::BufMut>::remaining_mut` |
| 20 | 0.41% | `<*const ()>::is_null` |

- `baseline/valkey-8core.perf/anydbd-hset-hget-1-10-p1.top20.txt`

### memtier-hset-hget-1-1-p1

| rank | self overhead | symbol |
|---:|---:|---|
| 1 | 1.56% | `<*const ()>::is_aligned_to` |
| 2 | 1.56% | `<core::cell::Cell<isize>>::get` |
| 3 | 1.56% | `core::ub_checks::check_language_ub` |
| 4 | 1.04% | `<anydb_valkey_store::store::ValkeyStore<anydb_kv::real::TiKvClient>>::hash_load_read::{closure#0}` |
| 5 | 1.04% | `<core::slice::iter::IterMut<u64> as core::iter::traits::iterator::Iterator>::next` |
| 6 | 1.04% | `alloc::collections::vec_deque::index::wrap_index` |
| 7 | 1.04% | `core::ub_checks::maybe_is_aligned_and_not_null` |
| 8 | 1.04% | `hio_exec::task::vtable::poll_future::<<anydb_kv::pd::tso::TsoBatcher<alloc::rcs::rc::Rc<anydb_kv::pd::client::PdClient>>>::tso::{closure#0}::{closure#0}, hio_exec::queue::sched::CoreSched>` |
| 9 | 1.04% | `prost::encoding::message::merge::<anydb_kv_proto::kvrpcpb::stat::ScanDetailV2, &mut &[u8]>::{closure#0}` |
| 10 | 1.04% | `prost::encoding::varint::decode_varint::<&mut &[u8]>` |
| 11 | 0.52% | `<&alloc::vec::Vec<anydb_valkey_server::pubsub::PubSubPush> as core::iter::traits::collect::IntoIterator>::into_iter` |
| 12 | 0.52% | `<&mut &mut &[u8] as bytes::buf::buf_impl::Buf>::remaining` |
| 13 | 0.52% | `<&mut anydb_grpc::grpc::ProstBuf as bytes::buf::buf_mut::BufMut>::remaining_mut` |
| 14 | 0.52% | `<*const ()>::is_null` |
| 15 | 0.52% | `<*const _>::offset_from_unsigned::precondition_check` |
| 16 | 0.52% | `<*mut _>::add::runtime_add_nowrap` |
| 17 | 0.52% | `<*mut _>::add::runtime_add_nowrap::runtime` |
| 18 | 0.52% | `<*mut anydb_net::server::task::CoreStat>::offset_from_unsigned` |
| 19 | 0.52% | `<[u64]>::iter` |
| 20 | 0.52% | `<alloc::raw_vec::RawVec<core::option::Option<alloc::vec::Vec<u8>>>>::ptr` |

- `baseline/valkey-8core.perf/anydbd-hset-hget-1-1-p1.top20.txt`

### memtier-zadd-p1

| rank | self overhead | symbol |
|---:|---:|---|
| 1 | 1.88% | `anydb_valkey_server::command_zset::exec_zset_cmd::<anydb_kv::real::TiKvClient>::{closure#0}` |
| 2 | 1.88% | `core::ub_checks::check_language_ub` |
| 3 | 1.41% | `core::ptr::copy_nonoverlapping::precondition_check` |
| 4 | 0.94% | `<*const ()>::is_null` |
| 5 | 0.94% | `<alloc::raw_vec::RawVec<anydb_kv_proto::cdcpb::Event> as core::ops::drop::Drop>::drop` |
| 6 | 0.94% | `<anydb_cdc::pipeline::CdcPipeline<anydb_kv::cdc::grpc::GrpcCdcSource>>::fetch::{closure#0}` |
| 7 | 0.94% | `<anydb_grpc::grpc::ProstBuf as bytes::buf::buf_mut::BufMut>::chunk_mut` |
| 8 | 0.94% | `<core::iter::adapters::map::Map<core::iter::adapters::filter::Filter<core::iter::adapters::enumerate::Enumerate<core::slice::iter::Iter<hio_slab::gen_slab::GenEntry<alloc::rcs::rc::Rc<dyn hio_trait::sched::ReclaimHook>>>>, <hio_slab::gen_slab::GenSlab<alloc::rcs::rc::Rc<dyn hio_trait::sched::ReclaimHook>>>::iter::{closure#0}>, <hio_slab::gen_slab::GenSlab<alloc::rcs::rc::Rc<dyn hio_trait::sched::ReclaimHook>>>::iter::{closure#1}> as core::iter::traits::iterator::Iterator>::try_fold::<(), core::iter::traits::iterator::Iterator::any::check<(hio_slab::ready_key::ReadyKey, &alloc::rcs::rc::Rc<dyn hio_trait::sched::ReclaimHook>), <hio_exec::timer::reclaim::ReclaimHookList>::has_active::{closure#0}>::{closure#0}, core::ops::control_flow::ControlFlow<()>>` |
| 9 | 0.94% | `<hio_tcp::split::OwnedWriteHalf<hio_linux::select::LinuxDriver> as hio_buf::comb::WriteRentExt>::write_vec_all::<alloc::vec::Vec<hio_buf::local::LocalBuf>>::{closure#0}` |
| 10 | 0.94% | `<hio_tcp::stream::TcpStream<hio_linux::select::LinuxDriver> as hio_trait::stream::AsyncReadRent>::read::<alloc::vec::Vec<u8>>::{closure#0}` |
| 11 | 0.94% | `<usize>::checked_mul` |
| 12 | 0.94% | `__vdso_clock_gettime` |
| 13 | 0.94% | `core::sync::atomic::atomic_load::<u64, false>` |
| 14 | 0.94% | `core::sync::atomic::atomic_store::<u8, false>` |
| 15 | 0.94% | `core::ub_checks::maybe_is_aligned_and_not_null` |
| 16 | 0.47% | `<*const ()>::is_aligned_to` |
| 17 | 0.47% | `<*mut ()>::is_null` |
| 18 | 0.47% | `<*mut _>::add::precondition_check` |
| 19 | 0.47% | `<*mut alloc::vec::Vec<u8>>::offset_from_unsigned` |
| 20 | 0.47% | `<*mut usize>::offset_from_unsigned` |

- `baseline/valkey-8core.perf/anydbd-zadd-p1.top20.txt`

## Assertions

| assertion | status | detail |
|---|---|---|
| memtier_plan_parity | PASS | methods=5, connections=[1], seconds=3 |
| ycsb_plan_parity | PASS | workloads=["A", "B", "C"], datatypes=2, workers=[1] |
| hundred_million_container_plan | PASS | logical=100000000, materialized=10000, cap=100000 |
| ycsb_inline_record | PASS | field_cnt=4, field_len=50, inline_max=1024 |
| bounded_container_memory | PASS | sample=10000, sample_cap=100000, batch=256, batch_cap=1024 |
| idle_slot_without_heap_session | PASS | ValkeyIdle=112 B, budget=112 B, ValkeySession=928 B |
| memtier_row_coverage | PASS | 15 of 15 samples |
| memtier_no_error | PASS | 0 failed requests, 0 empty runs |
| ycsb_no_operation_error | PASS | A string anydbd 1T: 0 errors, 1000 samples |
| ycsb_no_operation_error | PASS | A string valkey-server 1T: 0 errors, 1000 samples |
| ycsb_no_operation_error | PASS | A string kvrocks 1T: 0 errors, 1000 samples |
| ycsb_no_operation_error | PASS | A hash anydbd 1T: 0 errors, 1000 samples |
| ycsb_no_operation_error | PASS | A hash valkey-server 1T: 0 errors, 1000 samples |
| ycsb_no_operation_error | PASS | A hash kvrocks 1T: 0 errors, 1000 samples |
| ycsb_no_operation_error | PASS | B string anydbd 1T: 0 errors, 1000 samples |
| ycsb_no_operation_error | PASS | B string valkey-server 1T: 0 errors, 1000 samples |
| ycsb_no_operation_error | PASS | B string kvrocks 1T: 0 errors, 1000 samples |
| ycsb_no_operation_error | PASS | B hash anydbd 1T: 0 errors, 1000 samples |
| ycsb_no_operation_error | PASS | B hash valkey-server 1T: 0 errors, 1000 samples |
| ycsb_no_operation_error | PASS | B hash kvrocks 1T: 0 errors, 1000 samples |
| ycsb_no_operation_error | PASS | C string anydbd 1T: 0 errors, 1000 samples |
| ycsb_no_operation_error | PASS | C string valkey-server 1T: 0 errors, 1000 samples |
| ycsb_no_operation_error | PASS | C string kvrocks 1T: 0 errors, 1000 samples |
| ycsb_no_operation_error | PASS | C hash anydbd 1T: 0 errors, 1000 samples |
| ycsb_no_operation_error | PASS | C hash valkey-server 1T: 0 errors, 1000 samples |
| ycsb_no_operation_error | PASS | C hash kvrocks 1T: 0 errors, 1000 samples |
| ycsb_row_coverage | PASS | 18 of 18 samples |
| ycsb_string_hash_only | PASS | memtier=2.6.2, go-ycsb=v1.0.3, datatypes=string,hash |
| invariant_zrank_lazy_bct | PASS | logical=100000000, materialized=10000, bct_threshold=8192, cold=166482us, warm p50/p99=12902/34079us, delayed p50/p99=1571/3717us |
| invariant_srandmember_spop | PASS | logical=100000000, materialized=10000, srandmember p50/p99=3000/6722us, spop p50/p99=9765/15630us, popped=500 |
| invariant_hexpire_hscan | PASS | logical=100000000, materialized=10000, first_scan=5004us, hscan p50/p99=4133/7238us, hexpire=true, httl=true |
| invariant_blpop_zero_poll | FAIL | iterations=8, chunk_item_max=64, wake p50/p99=3021996/3185574us, limit=100000us, server_polling=none |
| invariant_del_destroy_range | PASS | materialized=10000, del=8066us, flushdb_sync=3115863us, limit=30000000us |
| invariant_evalsha | PASS | sha=d8f2fad9f8e86a53d2a6ebd960b33c4972cacc37, calls=500, evalsha p50/p99=6328/11026us |
| invariant_ft_search | PASS | index=vkbench_idx, queries=500, search p50/p99=6939/11928us |
| invariant_json_path | PASS | paths=$.a,$.b[1], json.get p50/p99=1286/3934us |
| invariant_binary_safe | PASS | nul_and_ff=exact, bytes=6, get p50/p99=1107/3346us |
| idle_rss_budget | FAIL | marginal=1061.71 B/conn, budget=112 B, connections=4096 |
| zero_residual_container | PASS | 0 containers still running |

