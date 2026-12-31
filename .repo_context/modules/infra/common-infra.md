# Common Infrastructure

## Scope

- Paths:
  - `src/datasystem/common`
  - especially:
    - `rpc`
    - `shared_memory`
    - `memory`
    - `kvstore`
    - `log`
    - `metrics`
    - `rdma`
    - `l2cache`
    - `device`
    - `os_transport_pipeline`
- Why this module exists:
  - provide the shared infrastructure layer that client, worker, and master all depend on;
  - centralize transport, storage backends, memory primitives, observability, and device-related helpers.
- Primary source files to verify against:
  - `src/datasystem/common/CMakeLists.txt`
  - `src/datasystem/common/rpc/CMakeLists.txt`
  - `src/datasystem/common/shared_memory/CMakeLists.txt`
  - `src/datasystem/common/memory/CMakeLists.txt`
  - `src/datasystem/common/kvstore/CMakeLists.txt`
  - `src/datasystem/common/kvstore/rocksdb/CMakeLists.txt`
  - `src/datasystem/common/log/CMakeLists.txt`
  - `src/datasystem/common/metrics/CMakeLists.txt`
  - `src/datasystem/common/rdma/CMakeLists.txt`
  - `src/datasystem/common/l2cache/CMakeLists.txt`
  - `src/datasystem/common/device/CMakeLists.txt`
  - `src/datasystem/common/os_transport_pipeline/CMakeLists.txt`

## Responsibilities

- Verified:
  - `src/datasystem/common` is the shared dependency root for both runtime-side and client-side code.
  - top-level common subdomains currently include:
    - auth and identity helpers: `ak_sk`, `iam`, `token`, `encrypt`
    - runtime plumbing: `rpc`, `eventloop`, `parallel`, `signal`, `flags`, `inject`, `util`
    - storage and memory: `memory`, `shared_memory`, `kvstore`, `l2cache`, `object_cache`, `stream_cache`
    - observability: `log`, `metrics`, `perf`
    - transport and device paths: `rdma`, `device`, `os_transport_pipeline`
    - parallel task dispatch contract: `task_action` (subscribers wired today, not yet dispatched from production paths)
  - this layer is wide by design and should be split further when one subdomain becomes a frequent context target.
- Pending verification:
  - exact runtime ownership for each `common/*` component between client-only, worker-only, and truly shared callers;
  - which utility subdomains are stable enough to deserve their own dedicated module docs next.

## Stable Subdomains Worth Knowing

| Subdomain               | Verified role                                                                    | Build facts                                                                          |
| ----------------------- | -------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------ |
| `rpc`                   | RPC plumbing, generation plugins and the current BRPC transport | builds `rpc_plugin` / `zmq_plugin`, `common_rpc_zmq`, `common_rpc_zmq_client`, `rpc_stub_cache_mgr`; CMake keeps historical zmq target names (`rpc/CMakeLists.txt`), while Bazel exposes BRPC-specific components (`rpc/BUILD.bazel`) |
| `flags`                 | flag registration, validators, dynamic update                     | `common_flag_define.cpp` + `common_flags_validate.cpp` own definitions/validators (incl. strict `ValidateNodeTimeoutFlags`: `node_timeout_s >= 3`, `node_dead_timeout_s >= 3` and `> node_timeout_s`, enforced at worker/coordinator startup; these strict helpers live in `common_flags_strict.cpp`, a TU free of `DS_DEFINE_validator` registrations — never reference non-registration symbols of `common_flags_validate.cpp` from code linked into another shared library: static archives are pulled per object file and would drag all flag-validator static initializers (e.g. `encrypt_kit`) into that .so, crashing during early static init before logging is ready; `common_flags_strict.cpp` also hosts validator implementations shared by registrations and explicit checks (`ValidateSampleRateRange`, `ValidateOptionalLogName`) plus `ValidateCommonStartupFlags()`, which entries that cannot rely on registrar linkage (embedded `libdatasystem_coordinator.so` hosts) call at startup instead — such entries also re-register these validators before parsing config so rejection is atomic (same-function re-registration is a silent no-op where the registrar ran); extend it whenever a shared-runtime-consumed flag gains a validation rule); `DynamicFlagConfig::UpdateFlagParameter` is all-or-nothing (dry-run pre-validation of the whole batch, then commit; per-batch updated/skipped/failed summary log; batch rejection rolls nothing forward); the dynamically-modifiable inventory comes from `DS_DEFINE_*_dynamic` registrations, queryable via `FlagManager::GetModifiableFlagNames()` (guarded by a UT snapshot), mirrored in the k8s `datasystem.config` template (`configmap.yaml`) and the dscli dynamic-parameter doc table |
| `shared_memory`         | shared-memory allocator, arena, mmap abstractions         | builds `common_shared_memory` and `common_shm_unit_info`                             |
| `memory`                | reusable process-memory diagnostics                                               | builds `jemalloc_stats_bvar`; roles link and own it explicitly                       |
| `kvstore`               | metadata/backend storage families                                                | local RocksDB storage                                                  |
| `log`                   | logging, access recording, tracing, failure handling                             | builds `common_log`                                                                  |
| `metrics`               | resource metrics and exporters                                                   | builds `common_metrics` and exporter base                                            |
| `rdma`                  | fast transport wrappers and optional URMA/RDMA support                           | conditional build based on feature flags                                             |
| `l2cache`               | persistence and secondary-storage support                                        | includes OBS/SFS clients and persistence API dispatch |
| `device`                | Ascend and optional Nvidia device support wrappers                               | builds `common_device`; CUDA host registration is an always-buildable Nvidia helper  |
| `os_transport_pipeline` | optional pipeline H2D transport path                                             | only built when `BUILD_PIPLN_H2D` is enabled                                         |
| `task_action`           | subscriber registry mirroring `HashRingEvent` migration/recovery/cleanup actions | builds `common_task_action`; callers use `datasystem::TaskActionRegistry`; subscribers are registered today by OC/SC metadata managers, `WorkerOcServiceClearDataFlow`, and `WorkerOCServer`, but `Dispatch` is not yet called by any production path (hash ring still drives execution via `HashRingEvent::NotifyAll`) |

`util/cgroup_memory.cpp` reads the process's memory limit during metadata-capacity initialization. Mount selection
prefers a root that covers the process membership path, with directory-boundary matching; namespace-relative paths
are a fallback only when no direct mapping is found. An unrelated earlier mount cannot hide a later direct mapping.
Regression coverage is in `tests/ut/common/util/cgroup_memory_test.cpp` (`CgroupMemoryTest`).
`ReadCgroupMemoryInfo` returns the limit and HugeTLB accounting mode from the same selected mount. HugeTLB is
independent for v1; v2 charges it to memory only with the exact `memory_hugetlb_accounting` superblock option.
Failed reads reset both outputs. Metadata startup subtracts shared memory unless `enable_huge_tlb` is enabled
and independent accounting was confirmed; ordinary pages and THP still reserve the full configured amount.

Detailed follow-up docs now exist for:

- `modules/infra/l2cache/README.md`
- `modules/infra/l2cache/design.md`
- `modules/infra/l2cache/l2-cache-type.md`
- `modules/infra/logging/README.md`
- `modules/infra/logging/design.md`
- `modules/infra/logging/trace-and-context.md`
- `modules/infra/logging/access-recorder.md`
- `modules/infra/logging/log-lifecycle-and-rotation.md`
- `modules/infra/metrics/README.md`
- `modules/infra/metrics/design.md`
- `modules/infra/metrics/resource-collector.md`
- `modules/infra/metrics/exporters-and-buffering.md`
- `modules/infra/metrics/metric-families-and-registration.md`

## Device Allocation And UCP Instance Changes

- `MemMgrBase::Allocate` keeps `memPoolLock_` during allocation, but releases it during OOM retry waits so another task can call `Free`. Callers retain exclusive ownership of their task's pool across the synchronous call. Retry counts, wait duration, and skip-retry behavior are unchanged.
- `UcpManager::CheckUcpConnectionStable` claims a changed nonempty instance ID under `instanceTableMutex_` before cleaning endpoints outside the lock. Concurrent checks for the same new ID skip duplicate cleanup. This path must not call `RemoveEndpoint`, which also erases the instance record. The claim is not a cleanup-completion barrier and does not order different instance generations or explicit disconnects.
- `AsyncRpcRequestManager` uses `BlockingQueue::Pop` for idle waiting and `Abort` for shutdown. Pending requests still requeue for polling; no extra polling delay is introduced. See `worker/object_cache/async_rpc_request_manager.h` and `common/util/queue/blocking_queue.h` under `src/datasystem`.

## URMA Orphan Client Cleanup

- Workers scan the connection map every 60 seconds on a dedicated thread. Each sweep removes at most
  2048 unmapped client connections that have been idle for more than 600 seconds and have no in-flight requests.
- Sweep holds `remoteMapMutex_` exclusively. Handshake registration and formal removal use map-then-client lock order;
  empty entity IDs have no owner, and the last formal owner removes the connection.
- Removed connections remain referenced until map locks are released, so provider cleanup is outside those locks.
  Send paths copy a connection reference and then release the map lock.
- Shutdown wakes and joins the sweep thread. Batch limits removals, not scan time; a full scan can delay map users.
- Source: `src/datasystem/common/rdma/urma_manager.{h,cpp}`; regression source:
  `tests/ut/common/rdma/urma_orphan_sweep_test.cpp`.

## Storage And Metadata Backends

- Verified:
  - `cluster/coordination_backend` handles membership leases and watches through Coordinator.
  - RocksDB layer provides local persistent store and replica-related components.

## Transport And Memory Notes

- Worker memfd arenas and the Client's pre-registered URMA pool can independently request HugeTLB
  (2/32/512/1024 MiB via `DS_URMA_WORKER_HUGEPAGE_MB` or `DS_URMA_CLIENT_HUGEPAGE_MB`). The Worker also requires
  `enable_huge_tlb=true`. Pools must be page-aligned in length. Only use sizes supported by the host kernel.
- For ordinary mappings use `DS_URMA_WORKER_THP` or `DS_URMA_CLIENT_THP` (`on` or `off`) to apply explicit advice
  before first touch. Leave both unset to preserve previous behavior. Worker comparisons should keep
  `enable_thp=true` on both arms because `worker/data_worker.cpp::DisableTHP` can disable THP process-wide.
  Explicit advice rejects HugeTLB and syscall failures. A successful hint does not guarantee promotion.
  Opt-in `DS_URMA_PAGE_AUDIT=1` summarizes the exact host VMA at registration without addresses. It does not
  determine device translation granularity. See `common/shared_memory/mmap/explicit_huge_page.h`,
  `transport_page_audit.h`, `mem_mmap.cpp`, `common/rdma/urma_manager.cpp`, and
  `tests/ut/common/shared_memory/mmap/transport_page_test.cpp`.

- Verified:
  - `memory/jemalloc_stats_bvar` reads process-level jemalloc stats through `mallctl` and exposes cached bvars. It does
    not use the prefixed allocator owned by `shared_memory`, does not create a collection thread or write files, and
    remains inactive unless an owning process explicitly constructs it.
  - `rpc` contains generation tooling and BRPC transport. `brpc_factory.cpp`, `rpc_server.cpp` and the BRPC client/server adapters are the current transport entrypoints; historical zmq library/plugin names in CMake are not evidence of an active ZMQ request path. Verify against `rpc/CMakeLists.txt` and `rpc/BUILD.bazel` before selecting build targets.
  - `RpcStubCacheMgr` checks the cached Worker-to-Master object stub's own brpc channel. If a new
    default channel still points at a failed shared socket, the cache creates one isolated connection group
    for the replacement. Only misses, stale entries and removals participate in per-address serialization
    for this service. A new channel is published fully initialized after rechecking the cache. Late health
    checks cannot evict another instance. No registry or LRU lock is held during channel creation.
    For background metadata push and reconciliation, `RetryOnError` returns `K_RPC_PEER_DEAD` immediately.
    Both callers retry `K_RPC_UNAVAILABLE`, so the inner loop also retries `K_RPC_NETWORK_BLIP`
    (including `ECONNRESET`) on the same stub with backoff. Only if the loop returns `K_RPC_PEER_DEAD`
    or `K_RPC_NETWORK_BLIP` and time remains does `RetryWithStubRebuild` attempt a rebuild. The first
    attempt is immediate. Later rebuilds require a 100 ms backoff and sufficient remaining budget.
    `RebuildStub` can reuse a healthy cached stub. Shutdown checks before dispatch and after retryable
    failures stop retries and report cancellation without overriding a successful reply.
    Foreground Publish keeps its short retry policy.
  - `rpc/brpc_auth.*` signs the original serializer output once and wraps existing native BRPC adapters in a
    generic `BrpcAuthService` only when authentication is enabled. `brpc_auth_capture.*` owns Controller-bound
    capture and checksum 1004. The receiving entry verifies MAC before dispatch; no auth identity uses TLS or
    RequestContext. Native OFF adapters remain direct. PB re-encoding signing/verification and auth context fields
    are removed; IAM string signing remains. All requests, including SC migration notifications, authenticate the
    complete encoded body through the same digest helper; no field projection or method-specific compression rule is used.
  - Raw-byte RPC authentication uses only `GetSignatureFromDigest` / `VerifySignatureFromDigest`; the obsolete
    `GetSignature` / `VerifySignatureAndTimestamp` chain is removed, including its test-only subclass. Business RPC
    APIs, peer services, migration/metadata managers and liveness checks no longer retain or forward unused credentials.
    Cached mesh channels own the provider through `RpcStubCacheMgr::Init`; IAM string signing and tenant permission
    managers retain their active credentials. Existing algorithm tests use fixed vectors rather than a deprecated API.
  - The RPC plugin emits companion `.auth.proto` files compiled by standard protoc. Both original and Auth names
    register the same generic authentication wrapper over one native adapter when ON. OFF registers only the native
    adapter. There are no per-service AuthAdapter/Dispatcher variants or separate business body include files.
  - `ScopedBthreadLocal<T>` exposes materializing access only through `Get()`, `operator->`, `operator*`, assignment, and conversion. Its non-materializing existing-value lookup is a private implementation helper used only by `Get()`; no production or test caller consumes a public `Peek()` API. This API contraction does not change key creation, per-execution-context allocation, locking, or value lifetime behavior.
  - `PreExpandFdPool` is a shared process-once startup helper used by the Object SDK and Worker. It briefly opens and
    closes `/dev/null` descriptors without changing process limits. `DATASYSTEM_FD_POOL_PREWARM_SIZE` supplies the
    requested count (default `5000`; invalid or unset uses the default; non-positive disables it), and the current
    `RLIMIT_NOFILE` soft limit clamps the actual target. Limit-query, allocation, and open failures are best-effort and
    logged; already-opened descriptors are always closed.
  - there is no process-level IO-thread nice setting. `Thread::SetCurrentThreadNice` skips `setpriority(2)` for `0`
    and applies only explicit non-zero values supplied by individual callers; the URMA poll thread no longer applies a
    configurable nice adjustment.
  - `shared_memory` contains allocator, jemalloc integration, arenas, shm units, and several mmap backends; when UB
    numa affinity is enabled it also records per-allocation NUMA ownership. Shared-memory pre-touch distribution is
    controlled by `shared_memory_distribution_policy` with values `none`, `interleave_all_numa`,
    `interleave_affinity_numa`, defaulting to `interleave_all_numa`; for interleave policies the implementation
    performs 1GB chunk round-robin across selected NUMA nodes, applies `SYS_mbind` with `MPOL_PREFERRED` as a soft
    preference per chunk, and then page-touches each chunk. If `mbind` fails, the implementation retries the chunk on
    the next selected NUMA node. The distribution policy takes effect when `enable_urma=true` and
    `urma_register_whole_arena=true`. For `MemMmap`, `enable_huge_tlb=true` still selects explicit hugetlb mappings,
    while `enable_thp=true` leaves the process THP setting enabled and additionally applies `madvise(...,
MADV_HUGEPAGE)` to the shared-memory memfd mapping after `mmap` succeeds when the mapping is not using
    `MAP_HUGETLB`.
    Client UB transport pools split the single registered mapping into four equal arenas. The requested pool size is
    rounded up so that each arena covers whole system pages, and the aligned size must remain within the 2GB client
    limit. New Workers publish UB NUMA affinity as enabled when URMA and whole-arena registration are active. The
    binding plan interleaves NUMA nodes from different chips before reusing another node on the same chip, while
    `ArenaGroup` round-robin allocation spreads buffers across those ranges. A Client freezes the first Worker's wire
    value, so an old Worker that reports affinity disabled preserves the old no-binding behavior during upgrade. NUMA
    topology discovery or `mbind` failure logs a warning and skips the remaining bindings instead of failing Client
    initialization.
  - Start the issuing process with `DS_NATIVE_READ_TRACE=1` for native READ timing. Disabled by default.
    `common/rdma/native_read_trace.h` pairs a successful post return with the poll that observed the final CQE.
    Each successful transport compares up to 16 valid chain windows with eight recent transports from the same
    session. A strict intersection proves overlapping post-to-poll intervals, not concurrent DMA on the wire.
    Partial errors are drained and excluded. `native_read_session_test.cpp` exercises counter aggregation.
    Grouped events share the completion group's owned copy of the peer address and instance until final release.
  - Compare native READ event registration at process startup with `DS_NATIVE_READ_EVENTS=0` (default),
    `1` (grouped READs allocate an event block and retain individual TBB entries), and `2` (also try a 4096-slot
    per-rail index with full request ID checks). A busy slot routes the whole chain to TBB. Unposted suffixes
    and failed or late CQEs retain per-WR handling. Only successful, fully drained groups use bulk removal.
    `DS_NATIVE_READ_WR_METRICS=0` skips the READ inflight histogram. Default 1 keeps a sample per WR.
    Trace fields split preparation, event construction, group wait and event removal. Allocation/index time
    is a subset of event construction for block modes. Thread CPU time covers the issuing thread only.
    Compare `trace_event_entries` (TBB), `trace_event_blocks` and `trace_wr_metric_samples` with WR count
    only after checking that every successful post has a valid trace. Disable tracing for final throughput.
  - Set `DS_NATIVE_READ_EVENTS=3` on the issuer to test compact grouped READ completions. The shared
    request counter reserves aligned ranges. 512 slots per rail compare the full base and a 32-bit live mask.
    A different active base uses the existing mode 1 TBB path. The same active base is rejected. Ordinary
    WRs use the same ID sequence. Every WR still requests a CQE. A successful poll publishes one mask per consecutive
    run of matching IDs. Any failure in the poll restores the normal error-first classification. A slot mutex
    serializes mask publication, lazy promotion to individual events and erasure. A promoted item replays any
    earlier success, while later completions follow the original waiter, timeout and retention logic.
    Preserve per-WR lane/credit accounting. Compare `trace_event_routes` against `trace_event_blocks` for
    actual route usage. The wire `event_mode_mask` and session `event_mode_3_batches` identify the configured
    issuer. A single WR or disabled grouped waits use normal events even with mode 3 configured.
  - Native READ defaults to one CQ poller per rail. In event mode the poller rearms before draining and dispatches each
    batch immediately. `common/rdma/native_read_plan.h` limits each rail to `DS_NATIVE_READ_PIPELINE` chains (1 through 64).
    With depth above one, `DS_NATIVE_READ_REFILL=1` (default) replenishes a free slot without a whole-wave
    barrier. Set it to `0` before process start for comparison. Errors stop new posts and drain accepted prefixes.
    Multi-rail starts rotate across threads. A single rail bypasses the rotation counter.
  - `DS_NATIVE_READ_READY_FIRST=1` with grouped waits and refill can reclaim ready chains out of order.
    Every WR still requires its own completion. `peak_outstanding_wrs` includes completed but unreaped WRs.
    Explicit rails use `DS_HISPARSE_UDMA_RAILS` for Workers and `DS_HISPARSE_CLIENT_UDMA_RAILS` for Clients.
    Leave both unset for the native bonding device. Logical rail bytes do not prove physical port distribution.
  - `DS_NATIVE_READ_SQ_WR_LIMIT` and `DS_NATIVE_READ_SERIAL_MAX_PIECES` accept 0 (disabled)
    through 65536 on the issuing client or proxy. Set before first use. A positive WR limit shrinks
    the chain before scheduling. The configured chain ceiling in the response stays unchanged.
    Each pooled Jetty is borrowed exclusively for one chain, so limits above the existing chain
    ceiling have no extra effect. Pool size and provider capacity still apply.
    A positive serial threshold keeps plans at or below that many pieces on the caller thread,
    preserving SQ selection and refill. With either option, `[URMA_NATIVE_READ_SQ_LIMIT]` reports
    the first and every 128th subsequent successful batch per thread. `peak` is the largest software
    WR count in any accepted chain on an exclusive SQ. This is not device occupancy.
    `DS_NATIVE_READ_TRACE=1` reports every successful batch and counts 584-byte plan pieces,
    absolute source alignment (64 and 1024 bytes) and 64 KiB boundary crossings. Compacted or
    longer runs are excluded. Scatter packing may reduce hardware WR count further.
  - DS_NATIVE_READ_JFC_SHARDS=K selects 1 (default) to 8 send completion queues per context.
    K > 1 requires polling, non-bonded devices, at least K send lanes and DS_URMA_POLL_SPIN=0 or 2.
    The send pool assigns new Jetties round-robin across K queues.
    Receives stay on shard zero. One poller per JFC owns its completion buffers and statistics.
    List distinct DS_URMA_POLL_CPUS in shard * rails + rail order, separate from issuers.
    Spin mode 2 kicks only the target READ poller. Inspect URMA_POLL_CONFIG and URMA_POLL_TOTAL
    per rail/shard with DS_URMA_POLL_STATS=1. Disable stats for paired timing.
    DS_NATIVE_READ_CQE_RUNS=1 batches verified contiguous successes in software. It defaults
    to 0 and never infers success from an ordered tail. Keep one hardware status per WR.
  - DS_NATIVE_READ_BATCH_PIN=1 pins the issuer's peer, local registration and the first
    eight imported segments per active rail in UrmaReadRanges. The threshold is
    DS_NATIVE_READ_BATCH_PIN_MIN=256 plan pieces by default. Excess imports take the
    ordinary checked path. Per-key accessors are released after all posters return,
    including on error. A concurrent reconnect can wait for this batch's deadline.
    Mainline still acquires a fresh send lane lease and post permit per chain.
    Inspect URMA_NATIVE_READ_BATCH_PIN for active rails, pinned source counts and posts.
  - DS_NATIVE_READ_GROUP_BLOCK=1 allocates eight independent group slots per issuer-thread
    block. GROUP_WAIT=1 is required. A late completion retains its own block and peer identity.
    DS_NATIVE_READ_CQ_FOLD=1 requires DS_NATIVE_READ_EVENTS=3, DS_NATIVE_READ_CHAIN_ROUTES=1
    and GROUP_WAIT=1. It folds successful polls with at least eight CQEs over up to eight
    chains, preserving each distinct ID. A poll with a failure uses the original error path.
    With DS_URMA_POLL_STATS=1 compare fold_cqes, fold_locks and fold_publishes per poller.
    Disable BATCH_PIN, GROUP_BLOCK and CQ_FOLD and restart for the original baseline.
  - DS_NATIVE_READ_SQ_PIPELINE=1 supports independent send, drain and ready-first refill
    on a single rail or with DS_NATIVE_READ_RAIL_PARALLEL=1 across all active contexts.
    Use fixed JETTIES per rail, at least one SUBMITTER per participating rail (two in total),
    at most min(8, rails * jetties), GROUP_WAIT=READY_FIRST=REFILL=1 and POST_BURST=1.
    DS_NATIVE_READ_REAP_BURST=1..64 bounds the number of chains reclaimed by each poster
    under pressure. Additional reaps require observed readiness. The default is one.
    Disable AUTO, JETTY_AUTO and FAIR_SHARE. Rank order takes one queue group per rail,
    then visits rails again. Small or inactive plans can keep the original scheduler.
    Per-rail lane/depth peaks differ from batch-wide concurrent WR and poster peaks.
    DS_NATIVE_READ_PIPELINE_CPUS optionally supplies one distinct allowed CPU per rank,
    separate from poll CPUs. A pinned team is used only for a full, stable mapping.
    Busy teams use TBB. DS_NATIVE_READ_PIPELINE_SPIN_US=0..1000 bounds spin before sleep.
    No thread pool is created by default. Every WR retains its own completion. Stop and
    drain accepted work on error. Use TRACE and QUEUE_STATS together to inspect
    URMA_NATIVE_READ_ROUTES and URMA_NATIVE_READ_QUEUE. Disable both for scoring.
  - NewIndexedReaders prepares configured issuer teams on the control thread before pinning readers.
    Reader CPUs must be inside the caller's allowed mask. A failed initial validation does not publish
    a pool. After fork the parent pool remains unusable. issuer_team_batches counts calls with pinned
    issuers configured. Subtract issuer_team_dedicated and issuer_team_busy for ineligible calls.
    DS_NATIVE_READ_LANE_BALANCE=1 selects the least loaded reader, with round-robin ties. Only the
    submitter chooses a lane. Deferred retirement stays on the original owner. DS_NATIVE_READ_LANE_STATS=1
    measures queue occupancy, wake requests, full queues and enqueue-to-dequeue delays separately for
    READ and retirement. ready() and retire_ready() are advisory nonblocking probes. wait() and drain()
    alone consume the outcomes. A probe never authorizes window reuse.
  - DS_NATIVE_READ_RING_PULL=1..64 needs SQ_RING=1. Each active rail reserves the first window for
    each issuer, then grants contiguous blocks of that many chains from a private per-rail cursor.
    One-poster or small rails remain static. A credit stall retries the same descriptors. Failed
    submissions cancel unissued work and drain posted prefixes as in the static ring. sq_ring_pulls
    and sq_ring_pull_pieces count extra claims and their input pieces, excluding private windows.
    Neither counter measures completed WRs or wire bytes. TRACE includes rank_min_wr and rank_max_wr.
    The default 0 keeps static slices. Compact page tables can return from dense storage to two runs
    after a private tail is overwritten or removed.
  - DS_NATIVE_READ_SQ_RING=1 requires SQ_PIPELINE=1. Each independent poster refills one
    reclaimed slot immediately, even when REAP_BURST is larger. Ineligible small batches retain
    the regular scheduler. Compare sq_ring_batches and sq_ring_posts with the measured batches
    and posts. sq_ring_refills counts replacements after a full window or a credit stall.
    URMA_NATIVE_READ_FLIGHT uses the same batch, rail, jetty and window as QUEUE. Each unique
    completion contributes once. The interval begins at post entry (upper bound) or post return
    (lower bound) and ends at the observing poll return. Empty time includes both ends of the
    batch window. Bounds describe each SQ within this batch, without traffic from other calls.
    Keep TRACE and QUEUE_STATS off for performance runs.
    Mainline keeps its exclusive send-lane leases and one chain per borrowed SQ. It does
    not use B089 credit shards.
  - Ordinary Set/Get WRITE only: DS_URMA_WRITE_CHUNK_KIB=0 leaves native sizing intact.
    A limit between 256 and 2097152 KiB can reduce the native cap. Explicit reductions allow
    up to 128 fragments per call. They enable the same whole-range preflight as
    DS_URMA_WRITE_CHECK_BOUNDS=1. A rejected source or destination is reported before posting.
    DS_URMA_WRITE_AUDIT=1 records each planned WR's request ID, sizes and registration checks
    without virtual addresses. Match with provider errors by ID. A size check cannot prove that
    the remote token is still valid. Disable these process-start options after diagnosis.
  - DS_NATIVE_READ_JFS_AUDIT=1 logs URMA_NATIVE_READ_JFS once per created real send Jetty,
    using the provider's returned JFS and JFC config. ordered is JFS order_type, not the WR fence.
    bound=1 confirms the requested send completion queue. These flags cannot identify a physical route.
  - Optional DS_NATIVE_READ_SCOPE=1 requires both DS_NATIVE_READ_TRACE=1 and DS_NATIVE_READ_QUEUE_STATS=1
    on the issuer before startup. Match URMA_NATIVE_READ_SCOPE and QUEUE on batch in an isolated process.
    One line per fully captured batch reports monotonic wall intervals. The run covers execution including
    worker launch and drain. Its queue interval runs from the first post to the last wait return. Each phase
    union counts simultaneous issuers once. Provider time is nested in post time. Exclude provider when
    interpreting busy and overlapping time. These intervals are neither additive CPU costs nor NIC timings.
    report_ns includes queue diagnostics and interval aggregation, excluding formatting this final line.
    Scope timing reads no keys, addresses or payloads. Disable all three flags and restart before scoring.
  - Optional packed RPC WRITE supports `--hisparse_packed_pipeline=1..8` outstanding chains per rail
    for native compact windows. The default is 1. The limits for `--hisparse_packed_chain` and
    `--hisparse_packed_post_sge` are 64 and 832. The default limits remain 20 and 256. Each WR
    uses at most 13 source SGEs, subject to provider capabilities. Track every completion before publishing.
  - `DS_NATIVE_READ_RPC_WRITE_MIN_RUNS` on the proxy defaults to 0. A positive threshold routes compact
    destinations with enough separate source runs to the versioned packed WRITE protocol before posting.
    Validate B generation and completion, then publish A's original shared window. Never retry a partial DMA.
  - `DS_NATIVE_READ_AUTO=1` uses the payload and stripe threshold to size rail fanout and preserves short
    range boundaries when possible. After the first posts it caps per-rail depth by the remaining chain demand,
    packed WR counts and simultaneously active AUTO calls in this process. The relaxed caller counter does not
    grant WR credits. The pipeline setting is then a ceiling (default 4). Fixed mode remains the default
    with depth 1. Configure the issuing client or proxy worker before its first READ. Peak chains count
    posted chains awaiting reclamation across rails, including completions not yet observed by the caller.
  - Native READ acquires the normal per-peer send lane and its post permit. Completion and failure still
    settle the lane by generation. See `tests/ut/common/rdma/native_read_plan_test.cpp` for refill and drain tests.
  - `rdma` always builds fast-transport wrapper pieces and conditionally adds URMA and RDMA implementations.
  - Fast-transport `Event` completion waits use `bthread::Mutex` and `bthread::ConditionVariable`. A BRPC handler waiting for
    URMA or UCP completion therefore suspends its bthread instead of blocking the scheduler's worker pthread; completion
    notifications from ordinary polling pthreads remain supported.
  - URMA device selection (`UrmaManager::Init` in `src/datasystem/common/rdma/urma_manager.cpp`) collects an ordered
    candidate list via `UrmaGetEffectiveDevices`: the configured name (`DS_UB_DEV_NAME`, default `bonding_dev_0`) is
    tried first, then every remaining device whose name starts with `bonding`. `Init` tries each candidate through
    `UrmaGetDeviceByName` + `UrmaResource::Init`; because `UrmaResource::Init` starts with `Clear()`, a failed attempt
    is torn down before the next candidate. This lets a bare-metal worker start when its default bonding device
    (EID 0, from `DS_UB_DEV_EID` default `0`) is occupied by a container; previous behavior selected only the first
    `bonding*` device and failed startup when it was unavailable.
  - Bonding URMA contexts enable UMDK's one-way `BONDP_USER_CTL_AUTO_SKIP_FAULTY` control after switching to balance
    mode and before creating completion queues or send Jettys. The provider owns context-level faulty-port marking,
    scheduling avoidance, and health-probe recovery. Enablement errors follow the existing URMA resource-init failure
    path. Non-bonding devices do not issue this control.
  - URMA writes up to and including 4 MiB use one chunk; larger writes target two balanced chunks. If the device's
    maximum write size requires more chunks, the device-derived count wins. The split remains exact, differs by at
    most one byte, and never exceeds the device limit. Normal completion handling polls up to 16 records per call.
    `urma_perf_interval_ms` remains configurable with a 600000 ms default; its loop still checks shutdown every 10 ms.
  - With UB NUMA affinity enabled, `ub_numa_src_chip_policy` selects the source-chip policy: `0` keeps round-robin
    behavior for ablation/rollback, while the default `1` keeps round-robin as the baseline and overrides a remote
    candidate only when the memory-affinity chip can absorb the estimated WR count for the logical write without
    becoming busier than that candidate. `ub_numa_rr_type` controls whether the decision is made per logical write or
    per post. A per-logical-write Gather advances the round-robin candidate once, then re-evaluates each WR's affinity
    from the byte-dominant source Chip across that WR's SGEs. Both policies use the existing per-chip `UrmaEvent`
    inflight-WR counters as relaxed feedback. New Workers use a fixed difference threshold of `15`; above it the
    lower-depth chip overrides all other decisions. No lock or reservation is added, so short concurrent overshoot is
    accepted. Workers publish the policy and threshold in `RegisterClientRspPb`; a Client freezes affinity, selection
    granularity, policy, and threshold from the first successful Worker registration and warns on later mismatches.
    This preserves threshold `0` and disabled affinity when an old Worker reports them during rolling upgrade. A
    missing policy field from an old Worker has proto value `0`, preserving its round-robin behavior.
  - URMA Jetty modify/flush/delete work runs on the lazy `RetireJfs` thread pool with an internal concurrency of `4`.
    Resource shutdown drains and joins this non-droppable pool before releasing the Jetty registry and provider
    dependencies.
  - URMA send-side Jetty reuse is managed by a process-level send Jetty pool under `src/datasystem/common/rdma`.
    `urma_send_jetty_lane_pool_size` is the target active pool size and must be positive; explicit provider/error
    retirement has fixed headroom of 200 lanes, so the default live-plus-retiring cap is `200 + 200`. Each
    `UrmaConnection` snapshots `urma_send_lane_count_per_peer` at construction; its effective
    normal-phase cap is the smaller of that positive value and the process pool size (default `min(8, 200)`). This
    bounds one peer without adding a flag read to lane acquisition; HALF_OPEN probes remain limited to one lane.
    An upper-layer timeout deletes its business Event immediately and records the first timeout context
    on the RPC lane. Timeout and producer `Seal` form a two-sided handshake: whichever path observes both states calls
    force release synchronously, so an already-sealed lane does not wait for a timer and a still-producing lane cannot
    be reused early. Normal completion still releases the lane immediately. Force release is rejected for an unsealed
    lane or a lane that already requested retirement.
    Ordinary READ/WRITE reserves all chunks through `UrmaResource::ReserveWrTokens` before the first post; gather
    reserves its entire chain. `PostReservedWr` transfers those credits to the per-WR ledger before provider submission.
    A transfer larger than capacity is rejected without submitting a prefix. This is one logical URMA transfer,
    not atomic admission across all objects or nodes in a distributed API call. The per-Jetty `WrTokenLedger` owns accepted credits and local
    buffer owners independently of business Events. Known post-rejected suffixes are rolled back; unknown acceptance
    preserves all possibly accepted WRs. A stack-only registration guard rolls back the unsubmitted prefix on
    allocation failure and returns an error for Event/lane cleanup. Two WRs keep separate credits even when they share
    one request buffer; out-of-order/duplicate completions cannot release the other WR or its owner.
    Matching ordinary CQEs or successful provider deletion after flush release
    credits before destroying buffer owners, outside the ledger lock. Event deletion and lane force release do not authorize this release.
    FIFO admission uses bthread synchronization and the earlier of the configured wait budget and API deadline.
    `urma_wr_token_capacity=0` bypasses token admission, metrics, ledger completion lookups, and recovery scans.
    `ReserveWrTokens` shares one configured wait budget across at most three admission attempts and 100/200us
    bthread backoff; zero budget makes one immediate attempt. Provider errors never trigger these retries.
    `PostReservedWr` rechecks the API deadline before provider submission and rolls back an expired unsubmitted chain.
    Parallel BatchGet enqueues TBB work onto TBB pthreads and joins via a bthread countdown event; yielding token
    waits must not migrate an active TBB scheduler across pthreads. Task exceptions propagate after the join.
    TBB ranges use independent request contexts with a fixed API deadline and copied request timeout.
    Child downstream phases are merged only after join; their sum is cumulative work, not request critical-path time.
    Defaults are capacity 100, per-transfer admission budget 5000us (range 0..60000us), and recovery age 5000ms. All three WR flags are startup
    configuration. Pipeline H2D is rejected while admission is enabled because its internal provider submissions
    cannot be accounted per WR. Buffer ownership prevents local allocation reuse, not concurrent caller writes or
    remote-side buffer reuse. Client-side WR token config priority is explicit `KVClientConfig` Builder field >
    `DATASYSTEM_URMA_WR_TOKEN_CAPACITY`, `DATASYSTEM_URMA_WR_TOKEN_WAIT_US`, or
    `DATASYSTEM_URMA_WR_TOKEN_RECOVERY_TIMEOUT_MS` environment variable > flag default, resolved once by the first
    `KVClient::Init` via `ApplyUrmaWrTokenEnvFallback` (same range checks as the flag validators; explicit Builder
    values win with one INFO log).
    The refill control thread checks stalled WR age every 50ms and retires the captured Jetty object, avoiding ID-reuse
    races. No ordinary CQE or new request is needed to initiate retirement, but missing flush or failed provider deletion
    keeps credits reserved. After confirmed flush, failed deletion is retried at the recovery interval through the existing
    deletion executor; successful deletion removes quarantine and releases credits. A failed modify is separately retried
    through the same executor with post admission still closed. Flush observed while quarantined is latched across retry;
    successful modify and provider deletion remain required. Shutdown keeps poll and background recovery alive for a
    bounded `urma_wr_token_recovery_timeout_ms` lifecycle drain after post permits exit; it checks live registry identities
    as well as all pending/quarantined SEND and RECV resources. Timeout retains owners/credits and provider dependencies.
    Clear detaches the deletion executor under its scheduling mutex, then joins outside that mutex so a finishing modify
    cannot deadlock while scheduling delete. This is not a hard bound on provider calls or the entire shutdown.
    No-flush state does not authorize deletion or token release. `wr_token_wait_us` measures each admission attempt,
    including immediate zero-wait attempts.
    `wr_token_wait_failed_total` counts failed admission attempts, with time-limited status diagnostics. READ/WRITE return
    pre-provider errors after normal cleanup without incorrectly reporting a provider failure. Active latency traces
    aggregate `urma.wr_token_wait` (phase ID 31, us) in one downstream slot across WRs/retries and carry it through the
    existing phase protocol into worker/client summaries. It overlaps transport totals and is not subtracted again from
    derived phases; tracing-disabled requests and capacity-zero submissions skip this collection.
    QueryAndGet starts the same sampled Trace collection after AccessRecorder selects the request. It adds downstream
    wait phases to the existing sampled access record on success and failure, without expanding the response protocol.
    Its existing slow/VLOG completion record shows `wrTokenWaitUs` (or `NA` when absent), trace state, and phase drops;
    no additional INFO is emitted for fast sampled requests. Wait is nested inside local read/URMA/total time, not additive.
    The Jetty uses one atomic gate word for
    `closing`, retire-finalizer arming/scheduling, and the active provider-call count: concurrent posts remain allowed,
    while retire closes admission and waits for already-admitted provider calls before `modify(ERROR)`.
    Pool detach and the pending-retire record are established before the finalizer is armed. The record preserves an
    early `FLUSH_ERR_DONE`. Because that notification has no valid WR `user_ctx`, it is handled only by `local_id` and
    advances the pending-delete record directly; it never re-enters request Event handling or calls `urma_flush_jetty`.
    Jetty-level flush notifications are dispatched before request-level pipeline hooks so the sole notification cannot
    be consumed as an ordinary request completion. Modify/flush/delete failure is quarantined and
    remains inside the configured live-resource bound. A quarantined Jetty keeps its registry identity reserved:
    flush carries only `local_id`, so registration rejects a different live wrapper with the same ID to prevent ABA.
    A send lane is leased once per logical transfer and shared by that transfer's chunk WRs. Its request-generation
    floor snapshots the process-global monotonic 64-bit request ID before the lane creates WRs. After timeout force
    release and Jetty reuse, CQEs below the replacement lane's floor are classified as stale and cannot decrement that
    lane; remaining old WRs are tracked as per-Jetty orphan WRs for diagnostics. This fence relies on request IDs not
    wrapping. The compile-time Pipeline H2D path truncates request IDs and therefore disables timeout force release for
    the complete `BUILD_PIPLN_H2D` build, and disables generation checking on pipeline lanes, until it has a
    non-wrapping completion token. A stale fatal CQE still retires the physical Jetty because its provider status invalidates the
    reused transport object. Force release recovers logical pool availability but does not free provider SQ/JFS
    credits. `URMA_SEND_JETTY_ORPHAN_PRESSURE` reports when the per-Jetty orphan count exceeds the internal warning
    threshold of 16. The internal retire threshold is fixed at 32 against a JFS depth of 256; reaching it keeps the
    Jetty out of the reusable pool, installs normal pending-retire ownership, and queues provider
    modify/flush/delete work on the existing asynchronous finalizer. These thresholds are intentionally not exposed as
    runtime flags. A peer that retires eight send Jetties is circuit-broken to bound its pool damage. Connection
    stability checks retain the broken entry and request the existing single-flight handshake after cooldown.
    Same-incarnation replacements share the retire budget, in-flight cap and exponentially backed-off probe state
    (1 second initially, capped at 30 seconds). Only one lane is admitted while half-open; a completely successful
    lane resets the budget, while failed, cancelled or timed-out probes reopen it. A changed nonempty instance ID
    starts independent state. Old generations cannot admit new work or reset the new probe with late completions.
    Read/write/gather paths release connection-map accessors after copying shared ownership; replacement and removal
    do not clear live holders in place. RPC-shared lanes keep using their original connection generation.
    Last-holder destruction remains synchronous, outside the connection-map lock; `URMA_CONNECTION_CLEANUP`
    measures target/segment unimport cost in the existing perf framework. It is not claimed to be latency-free.
    Worker-to-worker Batch Get is always used for remote multi-object reads. The provider enters its fixed 16-way
    parallel path only above 100 objects when fast transport is active; pipeline H2D stays serial. Aggregate gather
    accepts objects up to and including 64 KiB and caps each subgroup at 2 MiB including metadata and alignment.
    `BatchGetObjectRemoteImpl` attempts one shared-lane acquire before object processing. On success it passes the lane
    to ordinary and gather writes and seals it once
    after all sub-request WRs are created. When the acquire fails and transport fallback is enabled, the whole RPC is
    pinned to TCP before object processing; aggregate/GatherWrite and per-object URMA acquire/post are disabled, while
    the existing `TrackUrmaFallbackTcp` admission/accounting path remains in force. With fallback disabled, the original
    acquire error is returned (`K_URMA_TRY_AGAIN` for pool exhaustion), distinct from application-level
    `K_TRY_AGAIN` so an SDK must not replay an already-saturated same-target request. Object WR
    creation/provider-post failures use release cleanup in the shared-lease path. Same-Jetty concurrent post safety remains a provider contract; datasystem's gate
    specifically excludes post/modify and post/delete overlap.
  - URMA receive-side Jetty reuse is process-level: `UrmaResource::GetOrCreateSharedRecvJetty()` lazily creates the
    single RECV Jetty/JFR published by TCP handshake responses. Jetty role is immutable, so RECV async-event retirement
    does not enter the send pool or trigger send-pool refill. Shutdown closes Jetty admission before stopping the poll
    thread; non-converged provider resources are retained fail-closed rather than implicitly deleted. If shutdown still
    has pending or quarantined Jetty resources, `UrmaResource` also retains their shared JFC/JFCE/context dependency
    closure until process exit, and `UrmaManager` skips `urma_uninit` plus dynamic-library unloading. This avoids an
    invalid partial teardown and the resulting expected provider error logs; fully converged shutdown keeps the normal
    explicit cleanup path.
  - URMA write failures preserve raw provider-post and completion status in `UrmaWriteFailure`. For client-side UB
    writes, the object-cache classifier treats raw status `4` as local-port-health query evidence rather than direct
    node-isolation evidence. CQE status `9` remains remote-peer ACK-timeout evidence; wait/RPC timeout evidence without
    a CQE remains `SUSPECT`, and resource-pressure failures remain non-isolating. Health-summary wire encoding maps
    the new CQE-9 reason to the existing hard-unavailable reason so
    rolling upgrades preserve the established enum range. A generic `K_URMA_ERROR` without raw provider/CQE evidence
    is not sufficient for hard isolation.
  - A timed-out URMA WRITE carrying a late-completion observer retains its complete `UrmaEvent` in the existing request
    map instead of copying request identity into a second tombstone object. The timeout transition is serialized with
    completion by the Event mutex and clears the strong `EventWaiter` reference before the foreground request returns;
    the Event already holds only a weak send-lane reference and never owns the payload. A late status-4 CQE consumes the
    original Event and notifies the still-live owner outside Event/retention locks. Retention is bounded to 1,024 Events
    and 3 seconds, with oldest-first capacity eviction, incremental poll-loop expiry, and explicit shutdown cleanup.
    Late status-4 query triggers are accepted only while the originating local sender remains live and open.
    Worker-to-worker late status-9 completions are attributed to the Event's remote endpoint and fenced by a per-peer
    recovery generation; that
    generation advances on successful peer recovery and trusted Worker-incarnation replacement. Reads, writes without
    a live observer, and WRs rejected before provider submission retain the original immediate deletion behavior.
  - Recovery probes preserve the raw `UrmaWriteFailure` through posting and CQE wait. With a local port monitor
    or remote verifier attached, E4/E9 and diagnostic probe completion trigger verification rather than deciding node
    admission. Only confirmed local facts or independent remote Query responses may isolate/recover that node.
    Unconverted peer paths retain their existing path-probe policy; one peer's failure must not be attributed to another.
  - The vendor-neutral contract is `common/object_cache/ub_port_health.h`; Provider returns `vector<UbPortStatus>`
    and Monitor validates/aggregates it into immutable snapshots and summaries. `UrmaManager` owns one shared
    `UbPortHealthMonitor` bound to its URMA context; Client/Worker consumers register weak observers. Client-side
    CQE status `4` only wakes an asynchronous `urma_user_ctl(BONDP_USER_CTL_QUERY_PORT_STATUS)` query. A failed or
    invalid query leaves admission unchanged; a valid all-BAD result rejects all Host object data APIs with
    `K_URMA_WORKER_UNAVAILABLE`. Once isolated, any GOOD port immediately reopens admission, but one-second polling
    continues until all ports are GOOD so a partial recovery can be observed and can regress to all-BAD safely.
    The Client request hot path reads one scalar atomic admission state updated by an existing weak Monitor observer,
    without copying the monitor `shared_ptr`, calling the provider, or taking the monitor lock. Repeated CQE triggers
    are coalesced before acquiring the monitor mutex. Monitor initialization failure follows the existing UB-runtime
    policy: required UB initialization returns the error, while an optional SHM endpoint logs the failure and continues
    with SHM/TCP. An unexpected missing monitor is rate-limited in logs while preserving the defined fail-open behavior.
    Shutdown prevents monitor recreation, joins outstanding queries/callbacks, clears published snapshot/admission
    state, and then tears down the URMA context. Restart collects fresh facts while preserving the previous health epoch
    fence. Shared Monitor startup still schedules the initial query needed by the routing health view.
    UB health synchronization reachable from brpc/bthread callbacks uses bthread-compatible primitives: Monitor and
    callback-drain mutex/CV pairs migrate together, registry/verifier/filter state retains one bthread write mutex,
    and `PeerUbAdmission` plus `UbHealthSummaryCache` retain read/write semantics with `bthread::RWLock`. Client sender
    admission linearizes its closing bit and active count through one CAS state word; only the bthread mutex/CV drain
    pair remains. Data-plane health callbacks acquire a counted lease under their lifecycle mutex, execute summary
    merge, verifier updates, hooks, and wakeups outside that mutex. Detach waits until every acquired lease exits.
    Other Provider/RPC and admission critical-section optimizations remain separate from this synchronization change.
    `UbHealthLeaseSync` keeps its `std::mutex`/`std::condition_variable` pair because only its dedicated native `Thread`
    owns that wait loop; changing its state machine is outside this synchronization commit.
    Pending refresh retains last-confirmed local admission. Query failures never invent all-down facts and pending
    refresh retries remain rate-limited. `ReadSummaryForQuery` reads cached facts and requests coalesced refresh
    without waiting for Provider; stale/in-flight replies are pending. `WorkerRouter`'s frozen DTO is declared in
    `client/object_cache/routing/ub_routing_health.h`; aggregate healthy count is derived, not stored separately.
    `WorkerSelfPortHealth` binds the context monitor without owning its lifetime. Query services read its cache
    and preserve pending state in the encoded response. Cache validity spans one provider interval plus one remote
    verification interval (two seconds), so a completed asynchronous refresh is observable at a one-second RPC cadence.
    The provider and isolated-peer query intervals remain one second; invalid/pending facts cannot change admission.
    Client read/write fault callbacks feed the shared `RemoteUbPortHealthVerifier`; passive all-BAD sidecars update
    `WorkerUbHealthRegistry` and request verification. While a Worker is already isolated, a same-incarnation,
    non-pending, non-all-BAD sidecar newer than the isolation fact also releases the Client write admission and cancels
    the scheduled verifier retry. A confirmed sidecar may share the cached pending fact's health epoch only when its
    port counts are identical. Direct recovery requires a business-response carrier from that Worker; otherwise the
    existing scheduled query remains the fallback, and no extra query is created for the passive summary. Passive write
    recovery preserves requester-local read-source evidence. Sidecar callbacks may overlap; registry incarnation and
    health-epoch fences reject
    stale observations before one complete state is published. The router Getter atomically
    aliases the frozen DTO from that immutable state for observed routable (`ACTIVE` or `LEAVING`) workers;
    topology reconciliation prunes departed workers and stale incarnations without creating UNKNOWN entries for
    workers the Client has never contacted. A verified write-target recovery advances its late-CQE generation fence.
    Due verification is ordered by deadline, with address only breaking ties. Client dispatch never waits for a batch;
    each completion frees one of four outstanding query slots and wakes reconcile. A CQE arriving during an in-flight
    query retains one rate-limited follow-up. Workers without the Query capability retry after 30 seconds rather than
    consuming a slot every second, and the first successful response after a retry compresses other isolated-peer
    deadlines to bound recovery spread. Other passive summary hints only accelerate peers already tracked by the
    verifier; they are not a discovery path. Shutdown drains at most the current four-query wave, whose RPC deadline is
    one second, before destroying endpoint dependencies. Registry publication COW-updates topology, health, verified
    admission, and the routing DTO together; an unchanged topology returns before those copies. Retired snapshots
    release after unlock.
    The private client admission observer is declared in `common/rdma/client_port_health_admission_observer.h`;
    moving this header does not change the atomic gate layout or observer lifetime.
    Native URMA port identity is the chip/die/port tuple. The provider sorts and validates these tuples before
    assigning process-local ordinal indexes; chip-local repeated port indexes are not duplicate physical ports.
    Routing transitions log only published before/after snapshots outside the writer lock, with hex-encoded identity
    prefixes. Batched observations log each worker's final published change, not unpublished intermediate values.
    Worker RemoteGet (single and batch) checks requester self admission before creating the remote RPC/receive path.
    Worker peer and migration paths reuse the same verifier type and a bounded shared query pool. Lease summaries
    carry only aggregate worker health, not a peer matrix; query results retain endpoint/incarnation/epoch fencing.
    Worker dispatch also refills on each completion without a batch future barrier. Callback leases pin the service
    across business work and active queries without holding the lifecycle mutex. Detach rejects new leases and drains
    existing users before service destruction; queued queries then return shutting-down without accessing the service.
    `tests/ut/common/rdma/ub_port_health_test.cpp` covers monitor state and lifecycle branches;
    `tests/ut/common/rdma/urma_port_status_provider_test.cpp` covers the mock ABI-to-provider path; and the mock-only
    Client CQE-4 case in `tests/st/client/object_cache/urma_object_client_test.cpp` covers asynchronous query, Host Get
    and Set rejection at 4/4 BAD, and reopening at 3/4 BAD.
  - when hetero is enabled, RDMA dependencies also pull in device and shared-memory related components.
  - CUDA host-memory registration lives under `common/device/nvidia` but remains independent of hetero GPU and Pipeline
    H2D build switches. It uses CUDA Runtime API declarations when toolkit headers are available and builds as a no-op
    registration helper when they are absent; runtime calls remain dynamically loaded rather than linked to libcudart.
  - The device I/O HiXL plugin is compiled only when `cann_hixl` is found and its version is `8.5.2` or newer. Older
    environments can still build hetero, but the HiXL modes (including RoCE) are not available
    because the production HIXL plugin loader is unavailable. In supported builds,
    `libdatasystem.so` and `libdatasystem_worker.so` contain only the versioned C ABI loader and opaque HIXL handles;
    `libds_hixl_plugin.so` is the leaf that links `libascendcl.so`, `libcann_hixl.so`, and `libmetadef.so`. The loader
    resolves that fixed-name plugin beside the calling core library, verifies its build-time SHA256, uses
    `RTLD_NOW | RTLD_LOCAL`, validates the v1 function table, and intentionally retains the mapping until process exit.
    Selecting HCCS without a usable plugin fails RemoteH2D initialization; it does not fall back to ROCE. Worker startup
    propagates this failure before allocator initialization, and client configuration preserves it for the first HCCS
    operation. The plugin boundary does not apply to `transfer_engine`.
  - Worker startup and SDK registration use the same case-sensitive parser for `ascend_transfer_type` (`ROCE`,
    `HccsFabricMem`, `HccsBufferPool`). Direct ROCE uses `roce:device` in CS mode, or requires
    `HCCL_INTRA_ROCE_ENABLE=1` without CS. The two HCCS modes delegate network protocol selection to HIXL: without
    `HCCL_INTRA_ROCE_ENABLE`, Atlas A2 defaults to RoCE and Atlas A3 defaults to HCCS; setting the variable to `1`
    forces RoCE. Only BufferPool consumes the Worker-provided `ascend_hccs_buffer_pool`
    (positive `<count>:<size>` required; empty and `0:0` both mean unconfigured). Before starting any FabricMem
    engine, validate the original `shared_memory_size_mb` against the distinct `ascend_device_ids` count times 1024 MiB.
  - `common/transfer/hixl/` owns RoceDirect, FabricMem and BufferPool. RoceDirect registers the Worker memfd
    arena once at startup: the Worker queries the default tenant's mapped range from the allocator,
    registers it on every serving engine, and closes the listeners before releasing the mapping at shutdown.
    Both HiXL reads and writes require the caller to pre-register local HBM for RoCE and BufferPool.
    BufferPool uses local copies without creating a client engine only for objects accessible via the bound SHM channel.
    Only HIXL transfers use the engine's configured internal relay pool. Each Worker FabricMem
    arena registers only on its allocating device by default; standalone and aggregated `ShmUnit`s carry that logical
    device ID. Set `ascend_fabric_mem_register_owner_only=false` to register on all configured engines instead.
    FabricMem engines on both sides use the Worker's `hixl_fabric_mem_enable_aicpu_unfold` startup flag (default true).
    All three modes take `hixl_cs_enable` from Worker registration, including explicit false. The shared SDK session
    requires matching device, local IP, memory mode, pool, AICPU and CS settings.
    The client groups HIXL object descriptors by the endpoint returned by the data Worker, not the Worker address.
    A client pool runs one synchronous plugin call per
    target engine group. Owner-only FabricMem uses the arena owner, while shared registration and BufferPool
    select by the client's physical device ID. MultiCreate, Worker batch Get and bound SDK Get index ranges into
    per-response engine tables; MultiPublish follows confirmation from all write groups.
    Worker injects the host arena backing and its alignment into the generic allocator; POSIX mappings have no
    dependency on a transfer session. With whole-arena URMA registration, the Worker creates the default tenant
    `MEMORY` group after transport initialization and before the first handshake, including when SHM IPC is disabled.
    Both URMA whole-arena and FabricMem default pools skip idle reclamation and are destroyed at allocator shutdown.
    FabricMem preallocated bytes are reported separately from the six shared-memory fields.
    For RoCE the Worker holds one allocation until shutdown to keep the registered mapping alive.
    Only the default tenant uses HiXL. Tenant eligibility is enforced at the SDK and Worker RPC boundaries;
    the shared-memory allocator does not read the HiXL configuration.
    A transfer rejected with `NOT_CONNECTED` invalidates the cached peer link only. The failed call is not replayed;
    the next call refreshes that link.
    After a vendor parameter rejection in RoCE/BufferPool, the SDK drains users of the client engine, finalizes
    it, and restores live registrations on a new engine. The rejected transfer is never replayed. Failed
    recovery and other ambiguous DMA failures still quarantine the engine. For both RoCE and BufferPool,
    an ambiguous transfer waits for active vendor calls to exit and attempts to finalize the quarantined client
    engine before returning; finalization does not lift quarantine or authorize releasing Worker references.
    Client shutdown pauses new transfer admissions, drains admitted tasks, and unregisters its batch of HBM ranges.
    RoCE and BufferPool clients disconnect active peers once per batch before the first final deregistration.
    Pre-registration rolls back only the current batch, even if allocating registration metadata fails.
    A failed disconnect, device bind or deregistration during cleanup quarantines the shared session.
    The client retains outstanding addresses and reports both errors on rollback.
    Allocations and reads use the ordinary shared-memory reference table and DecreaseReference on the owning worker.
    Unknown device completion quarantines the transport and its memory. The tail of the plugin
    ABI exposes optional ADXL host allocation/free; BufferPool does not require those functions. The engine grouping
    and registration rollback tests run with a fake plugin: `//tests/ut/common/rdma:hixl_endpoint_batch_test`.
  - Ascend local Direct H2D supports opt-in descriptor parallelism through `DS_H2D_PARALLEL_WORKER_NUM`; the default
    value `1` keeps Direct serial. It preserves the synchronous `MGetH2D` contract and uses byte-balanced bounded ACL
    batches only when the configured worker count is greater than one and the estimated task count can cover all
    workers. The default aggregate size is 512 descriptors and requests below 24 MiB use serial Direct. A per-device
    bounded worker pool binds the device once per worker; caller-runs binds before its inline task. Both paths share one
    inflight limit, and a request drains all submitted tasks before returning the lowest-index failure. The default
    policy remains unchanged; focused mock-backed coverage lives in
    `tests/st/device/acl_resource_manager_fallback_test.cpp`.
  - FFTS and Huge FFTS H2D additionally support object-level parallelism through
    `DS_H2D_FFTS_PARALLEL_WORKER_NUM` (default `4`) and `DS_H2D_FFTS_PARALLEL_MIN_BYTES` (default 128 MiB). Complete
    objects are byte-balanced by `AclParallelFftsExecutor` across independent copier instances; every active instance
    exclusively owns a control-resource bundle (dispatcher/context, two streams, and four notifies) plus two device
    staging buffers. Synchronized control bundles return atomically to a per-device cache, while staging buffers use a
    separate capacity-aware cache. The executor validates the aggregate per-shard
    staging requirement against `DS_DEVICE_ACL_SIZE` before submitting work, drains all submitted shards before
    returning the first shard failure, and serializes calls so only one call can hold staging resources; insufficient
    work/resources uses serial FFTS. For object sizes `S[j]` and shard maxima `M[i]`, serial FFTS needs
    `2 * max(S[j])` device staging bytes while parallel FFTS needs `2 * sum(M[i])`; ordinary FFTS host staging remains
    `sum(S[j])` and is not multiplied by the worker count. Only when both directions use Huge FFTS is the caller's
    HugeTLB host buffer reused and the internal host pool skipped.
    Execution is observable through
    `TOTAL_H2D_PARALLEL_FFTS_MEMCPY`; configuration logging alone is not execution proof.
  - `os_transport_pipeline` is optional and only exists when pipeline H2D support is enabled.

## Observability Notes

- Verified:
  - `log` includes logging, access recording, tracing, and failure handling.
  - `metrics` includes exporter base, resource metric collection, and hard-disk exporter support.
  - `perf` is a separate common subdomain listed at top level and frequently appears in runtime loops and request paths.

## Review And Bugfix Notes

- Common change risks:
  - infra changes often have broad blast radius because both client and worker layers link here;
  - transport and shared-memory edits can affect correctness, performance, and deployment assumptions at the same time;
  - backend changes in `kvstore` can influence cluster coordination, metadata, and recovery behavior.
- Useful debugging orientation:
  - if a problem spans modules, check whether the common layer is the real coupling point before blaming business logic;
  - if a bug touches Coordinator or RocksDB persistence, keep `common-infra` and `cluster-management` docs open together.

## Recommended Next Split

When this document gets too large, split it in this order:

1. `rpc-and-transport.md`
2. `shared-memory.md`
3. `kvstore-backends.md`
4. `device-and-rdma.md`

## Cooperative object-table locking

- `common/object_cache/safe_table.h` uses `BthreadRwLock` for the table iteration fence. Insert/erase readers can
  yield inside patched TBB operations; a waiting iterator writer must not spin a bthread worker pthread.
- `SafeObjectTest.TableIterationContentionPreservesBthreadProgress` checks that contended inserts leave the
  bthread scheduler able to execute independent work before the iterator releases the table fence.

- RPC 原字节认证捕获在 `common/rpc/brpc_auth_capture.*`，所有请求均计算完整正文摘要。
  认证入口没有 proof、密钥表为空或 AK 未知时拒绝；OFF 由冷初始化选择原生服务，不能用空密钥表放行。
  capture 在复制字段和计算正文摘要前限制 AK 为 1–1024 字节、签名为 65 字节、时间戳为 1–20 字节。
  checksum 1004 在 `BrpcChannelFactory::EnsureGlobalInitialized` 中冷注册；`RpcServer::StartBrpcServer`
  在开始接收前进入同一入口。普通请求没有新增注册调用或认证捕获；普通冷启动新增一次注册。
  `brpc_auth.*` 保留方法映射、签名 Channel 和摘要验签。性能及旧二进制混部未实测。

### HiSparse indexed READ worker scheduling

- `native_read_executor.h` supports opt-in `DS_NATIVE_READ_TEAM_HANDSHAKE=1`. A single caller owns
  the ranks until every rank joins. The shared futex word holds the running and parked bits.
  Multi-team dispatch tries the last successful team first, then scans the remaining teams without waiting.
- `native_row_pipeline.h` accepts `DS_NATIVE_READ_LANE_SPIN_US=0..100` (default 0). Readers may spin
  between jobs only. A mutex-protected predicate governs sleep and shutdown. Queue stats require
  `DS_NATIVE_READ_LANE_STATS=1`. Reader wait and issuer wait are independent of hardware CQ polling.
- Exercise `tests/ut/common/rdma/native_read_executor_test.cpp` with both handshake settings,
  four allowed CPUs for the two-team test and no device dependency. Keep team and poll masks disjoint.
