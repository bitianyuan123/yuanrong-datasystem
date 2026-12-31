# Client SDK

## Scope

- Paths:
  - `include/datasystem/*`
  - `src/datasystem/client`
  - `src/datasystem/pybind_api`
  - `python/yr/datasystem`
- Why this module exists:
  - provide the user-facing client APIs for KV, Object, Stream, hetero, and context operations;
  - connect SDK calls to worker/master services through shared memory, RPC, and optional device transfer paths;
  - expose the same core capabilities across C++ and Python.
- Primary source files to verify against:
  - `include/datasystem/datasystem.h`
  - `include/datasystem/kv_client.h`
  - `include/datasystem/object_client.h`
  - `include/datasystem/stream_client.h`
  - `include/datasystem/hetero_client.h`
  - `include/datasystem/context/context.h`
  - `include/datasystem/utils/connection.h`
  - `src/datasystem/client/CMakeLists.txt`
  - `src/datasystem/client/datasystem.cpp`
  - `src/datasystem/client/kv_cache/kv_client.cpp`
  - `src/datasystem/client/object_cache/object_client.cpp`
  - `src/datasystem/client/object_cache/object_client_impl.cpp`
  - `src/datasystem/client/stream_cache/stream_client.cpp`
  - `src/datasystem/client/hetero_cache/hetero_client.cpp`
  - `src/datasystem/client/context/context.cpp`
  - `src/datasystem/client/service_discovery.cpp`
  - `src/datasystem/pybind_api/pybind_register_*.cpp`
  - `python/yr/datasystem/*.py`

## Responsibilities

- Verified:
  - `datasystem` shared library is built from `src/datasystem/client/*` and is the main user-facing client library.
  - `DsClient` is only a convenience aggregator. It constructs `KVClient`, `HeteroClient`, and `ObjectClient`, then initializes and shuts them down in order.
  - `ConnectOptions` is the common connection/auth/config carrier for C++ clients.
  - KV and Object client code share the same deep backend implementation through `object_cache::ObjectClientImpl`.
  - Stream uses its own `client::stream_cache::StreamClientImpl`.
  - Python bindings are not a separate reimplementation; they bind to C++ classes and helper types through `libds_client_py`.
  - Python package `yr.datasystem` lazily exposes public SDK symbols, `DsTensorClient`, and optional transfer-engine
    bindings so importing `TransferEngine` alone does not eagerly load `libds_client_py` or its `libbrpc` dependency.
- Pending verification:
  - exact internal ownership split between `listen_worker.cpp`, `client_worker_common_api.cpp`, and `embedded_client_worker_api.cpp` for each API family;
  - whether Java and Go clients follow the same runtime layering closely enough to share one future module document.

## Public API Surface

- C++ aggregate:
  - `datasystem::DsClient`
  - obtains `KV()`, `Object()`, and `Hetero()`
- C++ direct clients:
  - `KVClient`
  - `PerfClient`
  - `ObjectClient`
  - `StreamClient`
  - `HeteroClient`
  - `Context`
- Shared config and utility surface:
  - `ConnectOptions`
  - `ServiceDiscovery`
  - `Status`
  - `Buffer`, `ReadOnlyBuffer`, stream producer/consumer types, hetero blob/future types

## Implementation Mapping

| Public surface | Main implementation path | Notes |
| --- | --- | --- |
| `DsClient` | `src/datasystem/client/datasystem.cpp` | convenience wrapper only |
| `KVClient` | `src/datasystem/client/kv_cache/kv_client.cpp` -> `object_cache::ObjectClientImpl` | KV create/set/get path is layered over object-cache client backend |
| `PerfClient` | `src/datasystem/client/perf_client/perf_client.cpp` | perf log reset/get helper for worker/client performance diagnostics |
| `ObjectClient` | `src/datasystem/client/object_cache/object_client.cpp` -> `object_cache::ObjectClientImpl` | object semantics are thin wrappers around shared implementation |
| `HeteroClient` | `src/datasystem/client/hetero_cache/hetero_client.cpp` plus object/device helpers | integrates D2H/H2D/D2D style operations |
| `StreamClient` | `src/datasystem/client/stream_cache/stream_client.cpp` -> `client::stream_cache::StreamClientImpl` | separate stream cache implementation family |
| `Context` | `src/datasystem/client/context/context.cpp` | thread-local trace and tenant context helpers |
| `IServiceDiscovery` / `ServiceDiscovery` / `CoordinatorServiceDiscovery` | `src/datasystem/client/service_discovery.cpp` | SDK worker selection for C++ callers using `ConnectOptions.serviceDiscovery`; `ServiceDiscovery` reads ETCD cluster-table data directly, while `CoordinatorServiceDiscovery` reads the same worker records through coordinator `Range`; `hostIdEnvName` is read from the process env first and then recovered from `<log_dir>/env` |

## Connection And Auth Model

- Verified in `ConnectOptions`:
  - direct worker address via `host` + `port`
  - connection and request timeout controls
  - token auth, curve key fields, AK/SK fields, tenant id
  - cross-node and exclusive connection toggles
  - remote H2D toggle
  - optional `IServiceDiscovery`; the public implementations are ETCD-backed `ServiceDiscovery` and coordinator-backed `CoordinatorServiceDiscovery`
  - fast transport shared-memory size
- Verified in `ObjectClientImpl` constructor:
  - when relevant fields are empty, some connection and auth options are loaded from environment variables such as:
    - `DATASYSTEM_HOST`
    - `DATASYSTEM_PORT`
    - `DATASYSTEM_CLIENT_PUBLIC_KEY`
    - `DATASYSTEM_CLIENT_PRIVATE_KEY`
    - `DATASYSTEM_SERVER_PUBLIC_KEY`
    - `DATASYSTEM_ACCESS_KEY`
    - `DATASYSTEM_SECRET_KEY`
    - `DATASYSTEM_TENANT_ID`
- Pending verification:
  - whether `StreamClientImpl` applies the same environment fallback behavior as `ObjectClientImpl`.

## Python Mapping

- Package entry:
  - `python/yr/datasystem/__init__.py`
- Python facade files:
  - `ds_client.py`
  - `kv_client.py`
  - `object_client.py`
  - `stream_client.py`
  - `hetero_client.py`
  - `ds_tensor_client.py`
  - `util.py`

### Verified Python layering

- `DsClient` in Python mirrors the C++ aggregate pattern by composing Python `KVClient`, `HeteroClient`, and `ObjectClient`.
- `KVClient`, `ObjectClient`, `StreamClient`, and `HeteroClient` wrap `yr.datasystem.lib.libds_client_py` objects.
- `libds_client_py` is populated by `src/datasystem/pybind_api/pybind_register*.cpp`.
- `DsTensorClient` is a Python-side convenience layer built on top of `HeteroClient`, tensor pointer extraction, and page-attention helpers.

### Verified Python/C++ differences to remember

- Python `Context` currently exposes `set_trace_id`, but not `SetTenantId`, even though C++ `Context` has both APIs.
- Python `KVClient` is backed by a pybind class named `KVClient` whose underlying C++ object is `ObjectClientImpl`.
- Python package init only configures the bundled transfer-engine P2P DSO path when present; public SDK classes and
  transfer-engine bindings are loaded on first attribute access to keep TE-only imports isolated from `libbrpc`.
- Python wrappers raise exceptions on error instead of returning `Status` objects in the same way the C++ API does.

## Important Internal Neighbors

- Upstream callers:
  - user C++ applications
  - Python applications through `yr.datasystem`
  - tests under `tests/ut` and `tests/st`
- Downstream modules:
  - `src/datasystem/worker` services
  - `src/datasystem/master` metadata and coordination services
  - `src/datasystem/common/*` for RPC, shared memory, logging, metrics, rdma, kvstore, device helpers
  - `src/datasystem/protos`
  - optional `transfer_engine`

## Build And Packaging

- Main build definition:
  - `src/datasystem/client/CMakeLists.txt`
  - `bazel/BUILD.bazel`
- Notable facts:
  - client sources build both `datasystem_static` and `datasystem` shared library
  - `ds_router_client` is a separate client-facing library built from `router_client.cpp`
  - Python bindings are built from `src/datasystem/pybind_api` when Python API build is enabled; for Bazel wheel builds on `0.8.2`, `libds_client_py` must link from its own deps instead of `dynamic_deps = ["//:datasystem"]`, otherwise the installed wheel can fail at import time with unresolved Abseil log symbols.
  - transfer engine is only added from the root build when transfer-engine, hetero, and NPU-related conditions are satisfied
  - Bazel target `//bazel:datasystem_sdk` packages a C++ SDK directory tree at `bazel-bin/bazel/datasystem_sdk/cpp` and also outputs `bazel-bin/bazel/datasystem_sdk.tar`; headers are under `cpp/include/datasystem/`, and the shared library is `lib/libdatasystem.so`

## Review And Bugfix Notes

- Common change risks:
  - `ConnectOptions` can affect multiple language bindings and shared backend initialization at once; `serviceDiscovery` is intentionally typed as `std::shared_ptr<IServiceDiscovery>` so SDK clients do not depend on the ETCD implementation;
  - `ObjectClientImpl` is shared by both KV and Object API families, so “KV-only” changes may regress object behavior;
  - Python-facing behavior can differ from C++ because pybind wrappers convert statuses into exceptions and sometimes rename methods;
  - context propagation changes can affect tracing and multi-tenant behavior across all client operations.
- Important invariants:
  - `DsClient` init order is KV -> Hetero -> Object; shutdown order is Object -> Hetero -> KV.
  - worker connectivity and auth material may come from explicit options or environment fallback in shared client backend code.
  - standby failover candidate order is randomized per switch attempt, so when one worker fails a batch of clients can spread across the remaining ready workers instead of stampeding to the first candidate in a shared list.
  - Python `DsTensorClient` depends on `HeteroClient`; tensor features are not an independent transport stack.
- Useful debug points:
  - `src/datasystem/client/object_cache/object_client_impl.cpp`
  - `src/datasystem/client/service_discovery.cpp`
  - `src/datasystem/pybind_api/pybind_register_*.cpp`

## Fast Verification

- Rebuild repository artifacts:
  - `bash build.sh`
- Rebuild tests:
  - `bash build.sh -t build`
- Run client-related C++ tests by label:
  - `bash build.sh -t run_cases -l ut`
  - `bash build.sh -t run_cases -l st`
- Narrow by test binary when iterating:
  - inspect `tests/ut/CMakeLists.txt` and `tests/st/CMakeLists.txt` for binaries such as `ds_ut`, `ds_ut_object`, `ds_st_object_cache`, `ds_st_kv_cache`

## Open Questions

- Should service discovery be documented as a C++-only advanced entrypoint for now, since Python constructors do not currently expose it directly?
- Should `DsTensorClient` live in this module document permanently, or split into a future hetero/transfer-engine focused document once that area is deepened?

## HiSparse immutable pages

- Optional `DS_NATIVE_SEAL_WRITERS=1..16` (default 0) uses one bounded native pool per Python KVClient for
  frozen, in-memory confirmed NX batches of distinct keys. `DS_NATIVE_SEAL_MIN_KEYS` defaults to 4,
  `DS_NATIVE_SEAL_CHUNK` to 1 and `DS_NATIVE_SEAL_CPUS` can pin one distinct core per writer.
  The pool borrows read-only exports through the last completion, preserves input order in replies and
  drains partial submissions before raising. Individual keys may have committed after an error.
  `KVClient.native_seal_stats()` reports cumulative pool activity. `DS_NATIVE_SEAL_PROFILE=1` adds
  submit latency, cumulative queue time and thread CPU time. No wire format or durability change.
  The first N CPUs of an explicit, distinct CPU budget are used for N writers. KVClient prepares
  the pool on the calling thread when a standard HiSparseStore enables writers. In HiSparse,
  `DS_NATIVE_SEAL_PHASE=all|metadata|data` restricts concurrent submission to the selected phase.
  The unselected phase continues using ordered per-key creation results.

- `HISPARSE_DECODE_DATA_RECEIPT=1` lets `private_decode_request()` use the existing `dr1-`
  secret for new, confirmed, non-durable standard tails only. It leaves private_request() and
  restored secrets unchanged. Keep the intent before the data write. Only a confirmed NX reply
  or verified existing value allows installation. An uncertain result requires owner validation.
  It cannot be combined with identity-only decode. Test `tests/python/test_hisparse_decode_batch.py`.

- With Client compact chunks, `DS_NATIVE_READ_SPARSE_TAIL=1` keeps two exceptional entries beside
  each pair of history runs. Further fragmentation expands that chunk to dense storage.
  `Table::StorageStats` reports sparse_tail, tail_chunks and tail_entries.

- Private standard writes may use `KVClient.set_immutable_batch_confirmed` with frozen buffers.
  Only a positive per-key creation result or a verified grant skips the payload check. Setting
  `HISPARSE_CONFIRM_CREATED=0` restores legacy confirmation. Terminal identity-only decode pages
  require upgraded native workers and explicit `HISPARSE_DECODE_IDENTITY=1`. Never put them in
  a prefix or P/D manifest. Exercise `tests/python/test_hisparse_creation.py` before release.

- Use `resolve_snapshot(...).retain_group(keys)` for a common release boundary. Distinct immutable
  dependencies are held once and validated with all manifests in bounded groups. Independent eviction
  still requires `retain(key)`. Packed range reads interleave distinct keys only if this reduces
  calls, then restore result order and preserve per-plan checksum and coverage. Offline purge requires
  a complete inventory and drained readers. Delete manifest payloads before objects, and delete
  intents only after their batch succeeds. Keep `tests/python/test_hisparse.py` in both SDK branches.

- The opt-in `HiSparseStore(packed_intervals=True)` / `HISPARSE_PACKED_INTERVALS=1` uses
  `KVClient.read_intervals` and `ObjectClientImpl::ReadPackedIntervals` for grouped memory-only
  indexed keys. Keep the ordinary single-range path intact. Require an acknowledged v1 response,
  full group coverage and per-chunk verification before exposing the compact read lease.
  Test `test_hisparse.py`, `test_kv_cache_client.py` and a real two-worker mixed-key run.

- `HISPARSE_SPARSE_CHUNK_BYTES` defaults to zero. Any integer in [1, 2^63 - 1] enables immutable
  `data2` keys for multi-chunk payloads. The key binds the full digest, size, actual chunk size
  and ordered SHA-256 table, limited to 4096 chunks. The table travels with `ObjectRef` in
  manifests, receipts and P/D transfers. Upgrade all workers, native bindings and SDK consumers
  including cleanup before writing a new namespace. Older SDKs cannot deserialize these refs.
- `sparse_index_max_bps` overrides `HISPARSE_CHUNK_INDEX_MAX_BPS` (0 disables the budget).
  Values 1 through 10000 cap one Base64 digest table per payload in basis points. Double the
  requested stride to meet both limits, reverting to the original object format if fewer than
  two chunks fit. Reopen private writers with the same settings for replay. Reads use the
  persisted format. Successful groups count `write_indexed_objects`, `write_indexed_bytes`,
  `write_chunk_count`, `write_chunk_table_bytes`, `write_chunk_base64_bytes` once per object.
  `write_record_bytes` includes all serialized object intents and receipts, excluding manifests
  and native retries. An application replay that commits successfully counts again.
- `acquire_sparse_reads` applies the object integrity policy and returns compact `lease.view`
  with ordered `lease.ranges`. Translate source offsets before H2D or preparing source SGEs.
  Single intervals retain the native buffer. Packed groups can expose one compact view directly.
  Unpacked multi-interval reads and split plans must also budget for temporary storage.
  Only identical versions and ranges join a pending read. Private request lifetimes still apply.
  Old objects and unsupported native clients use verified full reads. A short read or integrity
  failure fails the caller batch. Local binding support cannot certify remote worker compatibility.
- `acquire_scoped_sparse_reads(items)` with `(scope, ref, ranges)` triples preserves the sparse lease and stats
  contract across the public store and its private stores in one staged read session. The SDK
  checks each scope and pins each private operation separately before reserving the shared read
  window. No private lock spans another private lock or native I/O. A failed reservation unwinds
  only this call's guards. A failed fetch releases each entry, preserving other subscribers.
  Handoff claims and direct readers cannot join. Test with `PackedIntervalTest` and `HiSparseTest`
  in `tests/python/test_hisparse.py`. The caller can revert to one sparse call per scope.
- `live_manifest_bytes` overrides `HISPARSE_LIVE_MANIFEST_BYTES`, default zero. A public store can
  share positive read-only role maps while snapshot-acquired logical holders overlap. Charge the
  serialized manifest once. Refuse over-budget admissions to the table without evicting active
  entries. A hit skips only initial directory lookup and manifest GET. Each retain increases its
  own authenticated references and rechecks the manifest and shards before installation. Plain
  resolve stays authoritative. Never cache worker routes, authorization or physical leases.
  Detach before the final decrement RPC even if release fails. Invalidate on conflicts, failed
  validation and namespace retirement. Reopen authenticated readers after fork. The table lock
  never spans RPCs. Sample `live_manifest_pages` and `live_manifest_bytes` while active and compare
  `resolve_manifest_hits`, `resolve_manifest_fetch_calls`, `resolve_manifest_get_calls` and
  `retain_validation_ns` over the same admission interval.
- `resolve_snapshot(keys)` resolves immutable role maps once per admission. Each `snapshot.retain(key)`
  independently increments logical shard references and checks the manifest and shard directory entries.
  Retire snapshots with the admission. Namespace cleanup requires quiescence and invalidates local snapshots.
- A provider can advertise `device_gather_limit` and implement `gather_verified_device_batch` for a single
  destination range plan spanning multiple objects. `gather_device_batch` verifies private or claimed access
  before submission. Unconfirmed completion retains guards and the destination and blocks further direct
  reads in the session. See `tests/python/test_hisparse.py` for the snapshot and device-batch contracts.

- `acquire_device_read` verifies the scoped ObjectRef and obtains an opaque lease from the authenticated
  reader or its device-read provider. Private requests and handoff snapshots retain their access fences.
  On the owner worker a scoped `acquire_read(ref)` pins the native Buffer and verifies its size and digest.
  Directory placement is a preflight observation. Source memory registration requires transport support.
  A provider lease may preflight `prepare_plan(destination, spans, stream=...)` without queueing DMA.
  Private and claimed leases forward the plan or use the older destination-only preflight.
  The active backend can advertise `supports_request_affinity`. Public and private stores expose its
  optional cumulative per-rail counters through `device_read_stats()`. Use the parent store for claim telemetry.
  Any destination registration shares the source lease's lifetime. Staged reads remain the default.

- `python/yr/datasystem/hisparse.py` implements ordered directory reads, operation receipts, complete
  manifests, logical references and coalesced physical read leases. `SetImmutableOnWorker` uses the
  configured endpoint and native single-object NX publication. Ordinary Set routing is independent.
- Manifest publication supplies native nested dependencies. Per-request logical references use the
  local registered reader's GIncreaseRef/GDecreaseRef. Private writers and readers share one host
  window. Operators retire inactive namespaces using their complete inventory of operation IDs.
- `prefix_candidate` isolates public shards by producer attempt and elects a complete manifest with
  native NX. Its `matches` compares all roles, sizes and digests. An optional owner-only
  `candidate_journal_dir` persists the complete role inventory before the first remote staging
  operation. After the original writer and its RPCs have drained, `reconcile_journal_offline`
  rechecks the canonical manifest and cleans only that attempt. No automatic recovery scans a live writer.
- Both HiSparse write modes check the authenticated metadata directory with strict QuerySize.
  Memory-only cleanup retains its candidate journal on unresolved routes. Durable reads can also
  recover versions available only in L2 after an in-place restart. Ordinary KV Exist keeps its
  partial-success contract.
- Private P/D transfer uses `seal_handoff` and `claim_handoff` in the same authenticated tenant. The
  explicit owner arbitrates via NX and cleanup waits for a drained-consumer acknowledgement.
- HiSparse memory-only packed v1 accepts indexed `data2` and exact `data3` keys. The
  `KVClient.supports_exact_packed_intervals()` check is local. A probe with two ranges of one
  `data3` key must reach both upgraded workers. All-singleton requests use ordinary ReadIntervals.
  Worker bounds, versions and source pins stay mandatory. Python verifies the data3 NX result
  before committing and applies the configured integrity policy when reading. See
  `src/datasystem/worker/object_cache/{interval_owner_hints,packed_intervals}.h` and
  `TestKVClientMethods.test_hisparse_exact_packed_memory`.
- `ReadLease.shm_region()` borrows a complete SDK SHM payload for a trusted local registration
  cache. Hold the lease until DMA drains and access ends, and the independent mapping guard until
  deregistration. See `TestKVClientMethods.test_hisparse_shm_region`.
- End-to-end usage, memory accounting, recovery and validation commands are in
  `docs/source_zh_cn/best_practices/hisparse_host_pool.md`. The SDK unit tests are in
  `tests/python/test_hisparse.py` and the live-worker test is part of `test_kv_cache_client.py`.

## Optional native READ sessions

- `HiSparseStore` selects `off`, local Worker proxy or trusted Client READ. The two new paths require
  explicit placements, volatile indexed objects and matching native bindings. `ReadNativeIntervals` bypasses
  the ordinary Get transport only after validating the session and capabilities. Release at the root store.
- A borrowed receive window and its mapping have distinct lifetimes. A completion failure cannot release
  an unresolved buffer. Consult `docs/source_zh_cn/best_practices/hisparse_host_pool.md` for recovery limits.
- Regression coverage includes `NativeReadSessionTest` and `tests/python/test_hisparse.py`.

### Private extent request indexes

- `python/yr/datasystem/hisparse.py` writes HSP4 in compact mode when private pages share a parent.
  HSP3 is a writer rollback option (`request_index_format="hsp3"`). Both readers reconstruct the
  immutable parent from HSP2. A missing slice digest gives no evidence of equality across objects.
- `_SlicePermissions` checks the parent, interval, alignment and stride before address translation.
  Private retirement checks the live bit. The root, parent checksum, grant fence and drain order are
  unchanged. Deploy readers before writers. Do not change the encoding when retrying a ticket.
- Run `tests/python/test_hisparse_extents.py` and `test_hisparse.py` for the codec, ownership,
  retirement, permission holes, short reads and alternate integrity modes.

### Concurrent native reads

- Independent calls on one KVClient can overlap only after every physical key in that call has a
  binding. `DS_NATIVE_READ_CONCURRENCY` is read once per process (1 through 8, default 1).
  Client and proxy Worker must both support parallel admission. Session counters distinguish
  hot_batches, peak_inflight, queue_waits and queue_wait_ns. A peak counts admissions, not CQEs.
- With a native reader, `HISPARSE_NATIVE_READ_SHARD_BYTES` defaults to zero. A positive threshold
  allows the shared Python read pool to split large packed sparse calls between physical objects
  when concurrency exceeds one. It preserves range checks and result order. Every admitted task
  finishes before request guards and window reservations are released. The root drains the pool.
- See NativeParallelTest and NativeReadSessionTest. Roll back by draining requests, removing the
  Python sharding setting and restarting the private client and proxy with concurrency one.

### Single-caller sparse READ

- A forward batch is normally issued on one host thread. Keep Python sharding at zero for this
  case. Sparse plans with canonical intervals use KVClient.native_read_groups when supported
  unless HISPARSE_NATIVE_READ_GROUPS=0. Full object reads keep native_read_intervals.
- The SDK verifies each slice before translating offsets. The binding validates ordered spans,
  releases the GIL for native work, and retains one view per physical key. A missing ABI can
  select the legacy path before submission. Never retry an issued failure through another path.
- DS_NATIVE_READ_AUTO controls native chain scheduling on the actual issuer. Examine auto_depth_1
  through auto_depth_4 and peak_chains separately from session peak_inflight. Test NativeGroupsTest,
  TestReadIntervalBatches and NativeReadSessionTest.

### Native row selection

- SelectNativeRows snapshots a contiguous signed int64 matrix of slot, logical row and destination.
  The framework resolves each selected page in its live page table. Private tails are handled locally.
- HiSparseStore.acquire_native_rows checks every scope and slice and pins each private parent once.
  PlanNativeRows binds ordered keys and builds exact spans. ReadNativeRows uses ReadNativePlan
  under a released GIL. Release the single receive lease only after all consumers have drained.
- Standard integrity with scoped native READ is required. Older wheels, strict reads, secondary
  caches and Python sharding keep the prior path. A decline can only precede submission.
- DS_NATIVE_READ_PROFILE=1 adds client phase counters for successful calls. Enable before the first
  read. Worker execution and queue counters are nested and must not be summed with these stages.
- Run NativeRows GTests, NativeRowsTest and native_read_session_test. On rollback disable
  HISPARSE_NATIVE_ROWS and drain the original session before replacing the Python package or library.

### Indexed native row reads

- native_row_index.h stores a derived per-layer page map in a shared read domain. A linear chunk
  uses one base and a bitmap. Scattered or heterogeneous chunks expand locally. Framework writes,
  aliases and teardown must update or remove the corresponding entries.
- HiSparseStore.new_row_index validates grants on installation. acquire_indexed_rows snapshots
  selected pages in C++, checks live slices and pins one permit per grant before ReadNativePlan.
  The domain mutex never spans I/O. Close and last-parent retirement reject live permits. Drain
  the existing ReadLease after DMA before closing or transferring ownership. Physical BIND and
  remote release remain in the native reader session.
- Run NativeRowIndex GTests and tests/python/test_hisparse_row_scope.py. Set HISPARSE_NATIVE_INDEX=0
  to return to the original native row planner. No wire or persistent format changes.

- DS_NATIVE_READ_FAST_ROWS=1 uses batch-local ordinal tables for parent, scope and admission
  deduplication. Immutable grants cache the key hash. Equality still compares full keys and
  distinct grants remain pinned until release. Exact packed C4 plans can merge non-overlapping
  rows after sorting. Monotone physical slices and ordered rows allow a single-layer dense
  linear target to skip the temporary piece vector unless C4 planes or gap reads are active.
  Gap reads retain the original merge. Verify the URMA_NATIVE_FAST_ROWS marker and run the
  NativeRows and NativeRowIndex tests on both settings.
  Unset the flag and restart the client to restore the original path. No wire layout changes.
- Select resolves page and sparse destination collisions by comparing the original full keys.
  Ordinals are local to one selection of at most 10,000 entries. Snapshot borrows entries only
  under the domain lock, then retains each grant independently even for a shared parent.
  Build sorts 14/36/14-bit parent, byte offset and span tuples for parents up to 64 GiB.
  Wider parents use full offsets. Adjacent destination segments use one row bounds check.
- NativeReadReplyPb.event_mode_mask ORs the actual issuer mode across parts even without tracing.
  Verify the matching event_mode_N_batches bucket and reject mixed or missing issuer evidence in
  controlled experiments. trace_event_routes counts chains using compact routing when tracing.

### Compact submission and receive windows

- ReadNativePlan validates the ordered parent keys and byte intervals. The synchronous proxy Get
  borrows the plan and serializes the original packed v1 fields. The direct client submits the same
  offsets through Execute. DS_NATIVE_READ_COMPACT_PLAN=0 restores the expanded submission in a fresh client.
- An exclusive row window is charged until lease release, including exceptions. Joined reads still
  use shared futures. Run NativeRowsTest and native_row_plan_test before enabling this on an issuer.
- Optional DS_NATIVE_READ_TRACE=1 records software post, poll and notification times on the issuing
  process. Keep it off in timing runs. No coverage of physical DMA overlap is implied.

### C4 READ windows

- Native rows recognize 64-row C4 by the full segment contract. Source value and scale use offsets
  0 and 576 with equal strides of 584, 640 or 1024 bytes and a page of 64 strides. Each selected
  row takes 584 bytes with two copy spans. Only tightly packed rows permit adjacent-row merging,
  optional gap reads or split-plane destinations. Padded sources keep exact READs and compact
  destinations. Distinguish layout identities in the producer and consumer before binding pages.
- DS_NATIVE_READ_C4_PLANES=1 in the client enables per-parent plane destinations for sparse,
  row-aligned compact requests. The issuer must allow DS_NATIVE_READ_DST_SGE=2. Check c4_planes
  acknowledgement and the actual destination count before returning the lease. Mixed versions
  without acknowledgement fail closed. Default receives contiguous rows. Run NativeRows tests.

### Client indexed READ planning

- Opt-in `DS_NATIVE_READ_PHYSICAL_INDEX=1` requires compact plans, `DS_NATIVE_READ_FAST_ROWS=1`,
  a direct Client and `DS_NATIVE_READ_CONCURRENCY=1`. `NewClientRowDomain` borrows immutable parent
  names. A 64-page chunk may have a direct lookup hint (4096 pointers by default). Sparse
  identifiers fall back to the ordinary map. A cached ordinal must still match the exact grant.
- `BindingIndex` lives in the session. Under exclusive admission the direct lookup compares the
  full key and borrows a node in `bindings`. Each of at most 32768 buckets retains two nodes.
  Misses go through the map. Invalidate both candidates before erase, clear before reset,
  and discard all borrowed pointers before a cold BIND. Hash mismatch can reject a candidate
  early in parent deduplication and plan validation. A hash match still requires equal keys.
  `physical_index_hits` counts accelerated parent lookups out of `physical_index_keys`.
  `physical_index_fallbacks` counts batches requiring the normal path. A hit does not skip
  registration, slice permissions, range bounds, DMA completion or quarantine.
- `DS_NATIVE_READ_PLAN_THREADS=1..8` (default 1) permits the DS client parallel pool to snapshot
  disjoint ranges of a single layer with at least 2048 selected pages. A shard needs at least
  1024 pages. The caller holds the table read guard through join and pins each grant once. The
  `parallel_plan_shards` counter measures submitted partitions, not active CPU cores. Compare
  `read_index_snapshot_ns`, lock wait, process CPU and wall time with one thread.
- `DS_NATIVE_READ_LINEAR_PLAN=1` with fast rows and dense plans handles tightly packed 64-row
  single-segment sources, including 656-byte rows. Destination block stride is independent.
  `linear_plan_batches` records this path. With radix and row sort enabled, unordered batches
  of 1024+ packed pieces can use stable row/parent counting passes for 584/656-byte single
  spans and 584/640/1024-byte C4 pairs. Up to 4096 rows per parent and 10000 parent ordinals
  are supported. Unaligned or larger offsets still use the full sort. Verify the actual stride
  and piece count via `URMA_NATIVE_ROW_SORT`. The C4 dual-segment contract stays unchanged.
  Run the NativeRows and NativeRowIndex tests with and without these options. Drain, unset and
  restart the client to roll back. No changes to stored metadata or RPC schemas are required.

### Optional indexed READ execution

- Client domains accept DS_NATIVE_READ_COMPACT_CHUNKS=1 to encode two offset runs and masks per
  64-page chunk. DS_NATIVE_READ_WIDE_DIRECTORY defaults to that setting and raises the maximum
  direct index to 65536 chunk pointers. Sparse identifiers still use the hash table.
  Table.storage_stats() counts allocated structure bytes, excluding payload and allocator overhead.
- DS_NATIVE_READ_SHARED_SNAPSHOT=1 separates table lookups from the pin mutex. Writers take the
  exclusive table gate before the pin mutex. DS_NATIVE_READ_BATCH_SCOPE=1 pins each distinct
  scope once per batch and keeps every grant pin through device use. Neither changes authorization.
- HiSparseStore.submit_indexed_rows takes the six positional arguments of acquire_indexed_rows.
  DS_NATIVE_READ_ASYNC_THREADS=1..8 selects session-local C++ readers. Optional
  DS_NATIVE_READ_ASYNC_CPUS lists one distinct permitted CPU per reader. An int32 pair array is
  copied before returning. Lookup rechecks revisions after pinning. A declined submission or
  a None result occurred before transport. Propagate exceptions without automatic retry.
- Consume the ticket once via result(), or close it to abandon the result. After the last DMA,
  release the returned lease. DS_NATIVE_READ_OWNER_RETIRE=1 (default) sends retirement to the
  producing thread. drain_indexed_rows() joins released leases before reusing the full quota.
  release_native_reads() rejects outstanding consumers. Disable the reader count and restart for
  synchronous operation. No extra worker process, address export or persistent state is required.
- Test NativeRowIndex, NativeReadSession and Python test_hisparse_row_scope.py. The paired
  onload_tests campaign includes bw24_shm_faults.py and bw24_shm_windows.py for binding-level tests.

### Client-only interval count

A direct physical plan can select more than 256 nonadjacent intervals from one authorized parent.
The plan keeps the total 10,000 span and 64 MiB bounds, validates ordered ranges and checks each
range against its grant. The packed RPC format, Python interval API and Worker proxy retain the
256-per-key limit. Set `DS_NATIVE_READ_CLIENT_RANGES=0` before creating the client domain to
reproduce the old planner limit. The direct path requires physical indexing, compact plans and
fast rows. Table.storage_stats() exposes `client_ranges` as the domain capability.
