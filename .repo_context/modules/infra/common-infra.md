# Common Infrastructure

## Scope

- Paths:
  - `src/datasystem/common`
  - especially:
    - `rpc`
    - `shared_memory`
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
  - `src/datasystem/common/kvstore/CMakeLists.txt`
  - `src/datasystem/common/kvstore/etcd/CMakeLists.txt`
  - `src/datasystem/common/kvstore/metastore/CMakeLists.txt`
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
    - storage and memory: `shared_memory`, `kvstore`, `l2cache`, `object_cache`, `stream_cache`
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
| `rpc`                   | RPC plumbing plus code generation plugins and ZMQ-based transport implementation | builds rpc plugins, `common_rpc_zmq`, `common_rpc_zmq_client`, `rpc_stub_cache_mgr`  |
| `shared_memory`         | shared-memory allocator, arena, mmap abstractions, shared-disk detection         | builds `common_shared_memory` and `common_shm_unit_info`                             |
| `kvstore`               | metadata/backend storage families                                                | split into `etcd`, `metastore`, `rocksdb`                                            |
| `log`                   | logging, access recording, tracing, failure handling                             | builds `common_log`                                                                  |
| `metrics`               | resource metrics and exporters                                                   | builds `common_metrics` and exporter base                                            |
| `rdma`                  | fast transport wrappers and optional URMA/RDMA support                           | conditional build based on feature flags                                             |
| `l2cache`               | persistence and secondary-storage support                                        | includes OBS/SFS clients, distributed-disk slot client, and persistence API dispatch |
| `device`                | Ascend and optional Nvidia device support wrappers                               | builds `common_device` over backend-specific device libs                             |
| `os_transport_pipeline` | optional pipeline H2D transport path                                             | only built when `BUILD_PIPLN_H2D` is enabled                                         |
| `task_action`           | subscriber registry mirroring `HashRingEvent` migration/recovery/cleanup actions | builds `common_task_action`; callers use `datasystem::TaskActionRegistry`; subscribers are registered today by OC/SC metadata managers, `WorkerOcServiceClearDataFlow`, and `WorkerOCServer`, but `Dispatch` is not yet called by any production path (hash ring still drives execution via `HashRingEvent::NotifyAll`) |

Detailed follow-up docs now exist for:

- `modules/infra/l2cache/README.md`
- `modules/infra/l2cache/design.md`
- `modules/infra/l2cache/l2-cache-type.md`
- `modules/infra/slot/README.md`
- `modules/infra/slot/design.md`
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

## Storage And Metadata Backends

- Verified:
  - `kvstore` has three current backend families:
    - `etcd`
    - `metastore`
    - `rocksdb`
  - ETCD layer provides store, keep-alive, watch, health, and gRPC session pieces.
  - Metastore builds a lightweight ETCD-compatible shared service with KV, lease, watch, and maintenance service implementations.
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
  - `rpc` contains both generation tooling and the main ZMQ transport implementation.
  - selected ZMQ, message-queue, and URMA IO threads can be deprioritized together via `io_thread_nice`, which
    defaults to `10` and is applied with `setpriority(2)` in `ZmqFrontend`, `ZmqServerImpl` proxy execution,
    `ZmqEpoll`, `MsgQueMgr`, and `UrmaManager` server event handling.
  - `shared_memory` contains allocator, jemalloc integration, arenas, shm units, and several mmap backends; when UB
    numa affinity is enabled it also records per-allocation NUMA ownership. Shared-memory pre-touch distribution is
    controlled by `shared_memory_distribution_policy` with values `none`, `interleave_all_numa`,
    `interleave_affinity_numa`; for interleave policies the implementation performs 1GB chunk round-robin across
    selected NUMA nodes, applies `SYS_mbind` with `MPOL_PREFERRED` per chunk, and then page-touches each chunk. The
    distribution policy takes effect when `enable_urma=true` and
    `urma_register_whole_arena=true`. For `MemMmap`, `enable_huge_tlb=true` still selects explicit hugetlb mappings,
    while `enable_thp=true` leaves the process THP setting enabled and additionally applies `madvise(...,
MADV_HUGEPAGE)` to the shared-memory memfd mapping after `mmap` succeeds when the mapping is not using
    `MAP_HUGETLB`.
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
    Each rail bounds planned chains by selected SQs times floor(limit / chain width). Independent
    submitters divide that depth by their assigned SQ count. Actual READ admission applies the limit
    to each SQ under the shared JFC credit lock, including WRs held by other issuers. Packed WRITE
    keeps its own admission policy. Provider SQ and shared CQ capacity still apply.
    A positive serial threshold keeps plans at or below that many pieces on the caller thread,
    preserving SQ selection and refill. With either option, `[URMA_NATIVE_READ_SQ_LIMIT]` reports
    the first and every 128th subsequent successful batch per thread. `peak` is the largest software
    reservation on one SQ at READ admission, including other users. This is not device occupancy.
    `DS_NATIVE_READ_TRACE=1` reports every successful batch and counts 584-byte plan pieces,
    absolute source alignment (64 and 1024 bytes) and 64 KiB boundary crossings. Compacted or
    longer runs are excluded. Scatter packing may reduce hardware WR count further.
  - DS_NATIVE_READ_JFC_SHARDS=K selects 1 (default) to 8 send completion queues per context.
    K > 1 requires polling, non-bonded devices, at least K send lanes and DS_URMA_POLL_SPIN=0 or 2.
    B089 assigns send lane i to i % K.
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
    B089 snapshots the Jetty pool once. Admission still checks SQ and shared CQ credits.
    Jetty retirement closes credits. Neither errors nor late CQEs return a replacement's credits.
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
  - DS_NATIVE_READ_CREDIT_SHARDS=1 requires JFC_SHARDS>1. Each verified send JFC grants up
    to 75% of the primary JFC depth across all peers. The preferred SQ is probed first, with
    no spill outside a strict poster window. A stalled caller rechecks other pools after at
    most a 64 microsecond timed wait plus scheduling delay. Unknown completions retain credits.
    The default uses a common lock and credit ceiling for all JFCs on the same context.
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
  - B089 has one shared send Jetty per peer. Native READ defaults to 192 credits on a 256-entry send queue.
    An explicit `DS_NATIVE_READ_JFS_DEPTH` above 256 must fit the provider and JFC. Native READ then uses
    at most 75% of each send queue and 75% of the shared JFC. This option changes every send Jetty in the process. On pressure, callers drain their own oldest chain before waiting outside map locks.
    Unconfirmed completions keep their credits until Jetty replacement. Check sampled
    `URMA_NATIVE_READ_PRESSURE` logs and `tests/ut/common/rdma/native_read_plan_test.cpp`.
  - `rdma` always builds fast-transport wrapper pieces and conditionally adds URMA and RDMA implementations.
  - URMA write chunking is capped by the smaller of device capability and `urma_max_write_size_mb`; the flag defaults
    to `4` MB and is validated in the range `[1, 2048]` MB.
  - when hetero is enabled, RDMA dependencies also pull in device and shared-memory related components.
  - HCCS RH2D is compiled only when `cann_hixl` is found and its detected HIXL version is `8.5.2` or newer. Older
    CANN/HIXL environments still build hetero and default ROCE paths, but `remote_h2d_link_type=HCCS` is not available
    because `hccs_transport.cpp` is not compiled and `ASCEND_HIXL_AVAILABLE` is not defined.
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
  - if a bug touches ETCD, Metastore, or RocksDB persistence, keep `common-infra` and `cluster-management` docs open together.

## Recommended Next Split

When this document gets too large, split it in this order:

1. `rpc-and-transport.md`
2. `shared-memory.md`
3. `kvstore-backends.md`
4. `device-and-rdma.md`

### HiSparse indexed READ worker scheduling

- `native_read_executor.h` supports opt-in `DS_NATIVE_READ_TEAM_HANDSHAKE=1`. A single caller owns
  the ranks until every rank joins. The shared futex word holds the running and parked bits.
  Multi-team dispatch tries the last successful team first, then scans the remaining teams without waiting.
- `native_row_pipeline.h` accepts `DS_NATIVE_READ_LANE_SPIN_US=0..100` (default 0). Readers may spin
  between jobs only. A mutex-protected predicate governs sleep and shutdown. Queue stats require
  `DS_NATIVE_READ_LANE_STATS=1`. Reader wait and issuer wait are independent of hardware CQ polling.
- Exercise `tests/ut/common/rdma/native_read_executor_test.cpp` with both handshake settings,
  four allowed CPUs for the two-team test and no device dependency. Keep team and poll masks disjoint.
