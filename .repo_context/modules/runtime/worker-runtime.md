# Worker Runtime

## Immutable object interval reads

- `WorkerWorkerOCServiceImpl` initializes its RPC base with the matching local client service
  address. Keep the issuing worker location check for physical READ leases. Exercise
  `WorkerOcServiceImplTest.WorkerReadLeaseUsesTheServingEndpoint` before changing construction.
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

## Worker-to-worker physical read leases

- Keep `hisparse_worker_read_lease_bytes=0` unless both workers run the same extension, have
  system authentication configured and use registered URMA arenas. Each worker enforces its
  own byte and entry limits. Only trusted workers may consume raw arena descriptors.
- The Get service keeps the ordinary packed path for mode 0. Mode 3 preauthorizes eligible
  immutable, volatile data2/data3 keys. Mode 1 reads disjoint spans into worker-owned DRAM.
  Mode 2 retires pins. Neither control operation carries payloads or changes the object directory.
- A reader identifies a grant by client and tenant-qualified key, validates the peer generation
  on submission and returns bytes only after completion. The owner validates membership, version,
  physical bounds and request identity. Source storage must survive retries and all DMA.
- `RefreshMeta` schedules disconnected client cleanup. Never reuse a region on timeout alone.
  If the reader worker dies, stop traffic and prove transport quiescence before disposing of
  orphaned pins. A TTL or a directory miss does not establish that proof.
- Verify `packed_read_mode_test`, `packed_read_cleanup_test` and `packed_read_lease_test`.
  On hardware exercise two keys, preauthorization without data, wrong generations,
  response loss, repeated release and exact bytes without adding a client replica.

## Client-issued READ grants

- Enable `hisparse_direct_read_exports=true` on the exporting worker only after the preceding
  worker lease prerequisites are met. Keep this option off by default. Build with URMA.
  The initial implementation accepts 1–4 physical UDMA rails in packed-rail order and up to
  1,024 keys per request, subject to the regular Get limit and available lease budget.
- Mode 4 uses the authenticated Get and one batched lease operation per remote owner.
  With the default snapshot mode each key gets a private zero-padded copy. To export native
  host SHM, set `hisparse_direct_read_partition=true` on B **before** issuing new writes.
  Eligible indexed objects bypass aggregate allocation. `ReadPartitionLayout` isolates the
  exact payload on OS pages. The grant requires a matching tenant-qualified key, size, metadata
  and published version. Ineligible objects fail instead of falling back to a copy.
  Keep the backing ShmOwner and ShmGuard until all READ-only segments are revoked.
- Pre-registration runs on allocation only when `hisparse_direct_read_preregister_bytes` is
  nonzero. The unused reservation budget is separate from the active lease limit. Set
  `hisparse_direct_read_preregister_rails` to the exact requested width (0 uses every rail).
  A reservation is private until claimed by a single validated physical lease. Further
  independent grants register the same bytes with new credentials. Revoke unused reservations
  before freeing their backing. Never export a generic whole-arena or write capability.
- Validate `tests/ut/common/shared_memory/read_partition_test.cpp` and the lease tests on both
  the snapshot and partition configurations. Drain existing clients and re-publish in a new
  namespace when changing physical layout. No grant is restored after a process restart.
- The client uses a fresh 32-character lowercase hexadecimal session for each admission.
  A session belongs to one client, authenticated tenant and rail count. The reader Worker
  remembers up to 262,144 session identities, including retired ones until client disconnect.
  Mode 5 may release subsets and be repeated. It permanently closes admission on that session.
  Submit it only after the client has stopped new READs, confirmed all completions and
  detached the imported segments. Unconfirmed revocation retains the mapping for a retry.
- Disconnect cleanup releases drained Worker-managed reads. Client-issued transfers require
  an independent drain. Keep their live regions isolated across disconnect, timeout and
  lost acknowledgements. A fresh client identity cannot claim a previous session.
- Review `worker_oc_service_read_lease.cpp`, `worker_worker_oc_service_impl.cpp`,
  `packed_read_lease.h` and `common/rdma/packed_read_export.h` together. Verify control
  traffic, padded bytes, concurrent client identities, rollback and failed revocation
  before measuring hot READ throughput. No GPU or CPU data is returned by modes 4 and 5.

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

The optional `hisparse_owner_hint_trace` also records successful direct_export batches with the source, logical bytes, copies, pre-registration hits, new MRs, revocations and timings. The direct_preregister event tracks the cost at allocation. Do not log segment capabilities.
