# Worker Runtime

## Immutable NX publication

- `PublishReqPb.want_created` opts into authoritative first-insert acknowledgement through CreateMeta.
  Local reservation or ordinary NX success cannot establish creation. Require a successful non-retry
  Publish, matching size and generation, and an exact allocation match for a hash-free commit grant.
  A data4 nonce identifies a terminal private lease and cannot attest content equality.

## Immutable object interval reads

- The worker preserves the original byte offsets through Get. A range request must use
  `skipAddLocation` for QueryMeta to avoid an inline full object and speculative replica registration.
  Only complete SHM can be advertised as a copy. An incomplete object is never a directory location.
- Partial reads bypass the URMA whole-object gather layout, including zero-offset short reads.
  The ordinary per-object transfer must honor the requested offset and size. Whole-object batches
  retain aggregation. The native client cannot negotiate this behavior with old workers.
- Check `WorkerOcServiceGetImpl::ProcessObjectsNotExistInLocal`, `CanUpdateCopyMeta`, and the
  worker-to-worker gather eligibility checks together. Exercise disjoint nonzero ranges followed
  by a whole-object read with the owner also hosting the master. Check locations after each step.

- Optional HiSparse routing hints are local to a Get service. Restrict them to immutable, indexed,
  memory-only partial reads. A hit skips directory lookup only. Keep the ordinary owner lock,
  object version check, range validation and transport completion path. Never advertise partial SHM.
  Check mixed hit/miss batches, a stale version after re-creation, fixed TTL and the no-hints baseline.
  See `tests/ut/worker/object_cache/interval_owner_hints_test.cpp` and the HiSparse host pool guide.
- The opt-in packed Get v1 path is separate from whole-object gather. Keep
  `GetPacked`, `FetchPacked`, `ReadPackedSources` and `packed_intervals.h` in sync with
  the Get and BatchGetObjectRemote protobuf fields. Validate all source groups before posting.
  Only an acknowledged terminal result permits destination reuse. Keep uncertain buffers
  quarantined and exercise `tests/ut/worker/object_cache/packed_intervals_test.cpp`.
- For cross-owner packed reads, `packed_read_parallelism` defaults to one and is capped at eight.
  Use the separate BatchRemoteGet pool with nonblocking submission and caller fallback.
  Join every accepted task before returning. Retry only explicitly rejected stale groups once.
  Do not invalidate a concurrent replacement hint or reissue an already completed sibling.

## Scope

- Paths:
  - `src/datasystem/worker`
  - closely related neighbors: `src/datasystem/master`, `src/datasystem/server`, `src/datasystem/protos`
- Why this module exists:
  - host the datasystem worker process and its in-process services;
  - expose common worker services, object-cache services, stream-cache services, and cluster participation behavior;
  - manage client registration, shared-memory/RPC data exchange, health, and lifecycle.
- Primary source files to verify against:
  - `src/datasystem/worker/CMakeLists.txt`
  - `src/datasystem/worker/worker_main.cpp`
  - `src/datasystem/worker/worker.cpp`
  - `src/datasystem/worker/worker_service_impl.cpp`
  - `src/datasystem/worker/worker_oc_server.cpp`
  - `src/datasystem/worker/worker_cli.cpp`
  - `src/datasystem/worker/cluster_manager/cluster_manager.cpp`
  - `docs/source_zh_cn/design_document/cluster_management.md`

## Responsibilities

- Verified:
  - `datasystem_worker_bin` builds the `datasystem_worker` executable from `worker_main.cpp`.
  - worker runtime also builds shared and static worker libraries used by tests and embedded flows.
  - worker module owns several subareas:
    - `client_manager`
    - `cluster_manager`
    - `hash_ring`
    - `object_cache`
    - `stream_cache`
    - `perf_service` when enabled
  - `worker_main.cpp` initializes the singleton worker, runs a signal-driven loop, performs periodic perf ticking and config monitoring, then runs `PreShutDown` and `ShutDown`.
  - `worker.cpp` owns top-level startup/shutdown orchestration, log initialization, THP handling, RocksDB pre-init, and embedded-worker entrypoints exported through C symbols.
  - `worker_service_impl.cpp` implements common worker service behavior such as client registration, client disconnect, shared-memory FD transfer, version checks, and auth-related request handling.
  - `worker_oc_server.cpp` assembles object-cache and stream-cache related worker-side services and declares many worker runtime flags.
  - worker CLI helpers can export/import hash-ring state through ETCD or Metastore-backed metadata.
- Pending verification:
  - precise split between `ds_master`, `ds_server`, and worker-owned service composition at runtime;
  - complete startup sequence inside `Worker::InitWorker()` after the early initialization path already inspected;
  - all interactions between `WorkerOCServer` and replica/data-migration components.

## Build Artifacts

- Verified from `src/datasystem/worker/CMakeLists.txt`:
  - `datasystem_worker_static`
  - `datasystem_worker_shared`
  - `datasystem_worker_bin` with output name `datasystem_worker`
- Important linked neighbors:
  - `ds_master`
  - `ds_server`
  - `worker_object_cache`
  - `worker_stream_cache`
  - `worker_hash_ring`
  - `worker_client_manager`
  - `cluster_manager`

## Runtime Entry Points

- Process entry:
  - `src/datasystem/worker/worker_main.cpp`
- Singleton orchestrator:
  - `Worker::GetInstance()`
- Embedded worker hooks exported from `worker.cpp`:
  - `CreateWorker`
  - `WorkerDestroy`
  - `InitEmbeddedWorker`
- Common service implementation:
  - `WorkerServiceImpl`
- Object/stream service assembly:
  - `WorkerOCServer`

## Key Runtime Behaviors

- Startup:
  - parse and validate worker/master/bind addresses
  - initialize logs and worker flags
  - pre-initialize RocksDB storage
  - set up runtime services and signal handling
  - `WorkerOCServer::Start()` calls `clusterManager_->SetWorkerReady()` before `CommonServer::Start()`, then starts worker
    service tasks, runs `ReadinessProbe()`, and writes the configured ready-check file only after the worker RPC
    health check succeeds
  - when `enable_urma=true`, URMA connection warmup runs after object-cache startup/restart handling and before
    `ReadinessProbe()`: it synchronously prepares the local warmup object, then starts best-effort async peer warmup
    without delaying readiness
  - URMA warmup treats `K_WORKER_PULL_OBJECT_NOT_FOUND` for internal `_urma_` URMA warmup requests as a silent
    best-effort miss because ready-state discovery can race peer warmup-object creation; ordinary RemoteGet failures
    still use normal error logs
  - object-cache worker-to-master RPC warmup also starts before `ReadinessProbe()`: a best-effort asynchronous startup
    task scans `GetAll(ETCD_CLUSTER_TABLE)` until the discovered ready worker/master set is stable or the startup
    warmup window expires, and later ETCD cluster ready PUT events trigger warmup for newly ready workers/masters
- Steady state:
  - accept/register clients
  - manage shared-memory or socket-based FD passing for client-worker IPC
  - serve object-cache and stream-cache requests
  - tick perf manager, drive lightweight metrics summary emission, and monitor config changes
- Shutdown:
  - `PreShutDown` then `ShutDown`
  - tear down runtime services and service threads
  - embedded mode uses exported destroy helpers

## Cluster And Metadata Notes

- Verified:
  - current docs and code support both ETCD and Metastore-based metadata paths.
  - `worker_oc_server.cpp` enforces that at least one of `etcd_address` or `metastore_address` is set.
  - `cluster_manager` is currently built from `cluster_manager.cpp` plus worker health-check support.
- Review caution:
  - cluster behavior is spread across flags, `WorkerOCServer`, `cluster_manager`, and hash-ring code, so config-only changes may still impact worker request routing and recovery behavior.

## Review And Bugfix Notes

- Common change risks:
  - edits in `worker_service_impl.cpp` can break both normal client registration and embedded/shared-memory flows;
  - changes in `worker_oc_server.cpp` can affect many runtime flags and service combinations at once;
  - worker startup/shutdown ordering is sensitive because the singleton exposes both process and embedded modes.
- Important invariants:
  - worker runtime expects valid worker address configuration before serving traffic;
  - `PreShutDown` is a meaningful phase distinct from `ShutDown`;
  - metadata backend must be ETCD or Metastore, not neither.
  - changes that must finish before Kubernetes readiness should run before `ReadinessProbe()` writes the ready-check
    file; background work that only optimizes later traffic should start after core services are registered and avoid
    delaying `Worker::InitWorker()` completion.
  - URMA connection warmup must not add client/KVClient dependencies; worker-side discovery uses existing `EtcdStore`
    state and worker-side remote-get helpers.
  - URMA warmup object races should stay out of normal warning/error logs so operators do not confuse internal best-effort
    warmup misses with user request failures.
  - Worker-master RPC warmup is one-way per initiating worker. Startup scans warm each worker's outbound paths, and the
    cluster ready event hook in `WorkerOCServer::UpdateClusterInfoInRocksDb` remains necessary for old-node to new-node
    paths during scale-out.
- Useful files during debugging:
  - `src/datasystem/worker/worker_main.cpp`
  - `src/datasystem/worker/worker.cpp`
  - `src/datasystem/worker/worker_service_impl.cpp`
  - `src/datasystem/worker/worker_oc_server.cpp`
  - `src/datasystem/worker/hash_ring/*`
  - `src/datasystem/worker/cluster_manager/*`

## Fast Verification

- Build worker and tests:
  - `bash build.sh -t build`
- Run common topology UT after building tests:
  - `cd build && ./bin/ds_ut --gtest_filter=TopologyRepositoryTest.*:ClusterRegistryTest.*:ClusterMembershipTest.*:WorkerDirectoryTest.*:TopologyChangeHandlerTest.*`
- Run system tests that exercise worker/runtime paths:
  - `bash build.sh -t run_cases -l st`
- Helpful binaries from test build:
  - `datasystem_worker`
  - `ds_st`
  - `ds_st_object_cache`
  - `ds_st_kv_cache`
  - `ds_st_stream_cache`
  - `ds_st_embedded_client`

## Open Questions

- Which worker flags are safe to classify as “hot config” versus startup-only in future docs?
- Should hash-ring CLI operations live in this document permanently, or move to a deployment/ops-focused module later?

## Native memory-only READ

- `WorkerOcServiceGetImpl` handles proxy windows, per-client sessions and a shared export budget for
  direct clients and peer Workers. `native_read_pool_mb=0` disables binding. Direct grants additionally
  require `native_read_trusted_client`. Signed peer RPCs delegate to `ApplyPeerReadLease`.
- `native_read_exports.h` holds the source allocation through explicit release. Uncertain DMA or missing
  client teardown can retain memory. The trusted arena is not an object-scoped hardware permission.
- Proxy results use the normal SHM metadata header and reference table. Test short reads as well as
  refresh with zero WRs, per-rail completion failure and shutdown. See `NativeReadSessionTest`.

### Same-session proxy READ

- `native_read::SessionAccess` owns the per-session mutex. Set `DS_NATIVE_READ_CONCURRENCY`
  identically on the A proxy and its clients before enabling concurrent hot READs. The default
  is one. A hot call releases the mutex during I/O, retaining its admission and its own window.
  Mutations wait for admitted reads to return. Do not bypass this guard on detach or eviction.
- `AdvanceProxy` allows reordered resident READs within the current control epoch. A cold bind,
  control operation or detach fences older reads. Unknown DMA completion quarantines every
  affected destination and prevents grant retirement. Use NativeReadSessionTest for ordering,
  pressure, failed completion and control-plane drain regression.

### Adaptive proxy READ

- For mode worker, configure DS_NATIVE_READ_AUTO and DS_NATIVE_READ_PIPELINE in the A Worker
  before its first READ. The client cannot change the worker policy at runtime. ReadNativeWindow
  preserves peer boundaries and aggregates scheduling counters in GetRspPb.native_read.
- Depth counts apply per physical peer invocation. Peaks are maxima, not additive. pipeline_cap
  and chain_limit identify the issuer's settings. Legacy replies have zero diagnostics. The same
  lease, session fencing, CQ drain and SHM ownership rules apply to all policies.

### Native proxy window

- ReadNativeWindow appends each checked interval to GrantedSpans using a pinned peer binding.
  Never retain those references beyond submission and drain. Check the per-peer byte sum and
  quarantine missing completions. A READ may request two destination SGEs for a single C4 source.
  Within each grant the destination contains all selected values followed by their scales.
- DS_NATIVE_READ_TRACE=1 exposes proxy allocation, assembly, publication and total window time.
  Compare these with READ time on the same request before attributing client RPC residuals to queues.
  Run NativeReadSessionTest and NativeRows. Default READ, release, and recovery remain compatible.
