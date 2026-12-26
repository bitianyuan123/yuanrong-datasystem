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

- `yr.datasystem.hisparse.PrivateAppendArena` partitions dedicated, writable provider DRAM into
  zeroed D1 request slots. The authenticated owner checks scope and restricts each hardware grant
  to the issued range, session and generation. Revoke and drain DMA before reusing a lease.
  Keep uncertain slots quarantined. Never grant write access to immutable DataSystem SHM.
  After completion an exclusive writer can freeze a contiguous prefix with `lease.seal`, or
  submit its own frozen mirror through `private.store.commit_append_batch`. Both retain bound
  operation identities for per-key reconciliation and final private request cleanup. Disabling
  the provider leaves the existing path unchanged. Run `PrivateAppendTest` in `tests/python/test_hisparse.py`.

- Private D1 `begin_bound_write` is opt-in for a fresh single writer, fixed owner and standard integrity.
  Journal the actual `lease.op_id` before sending. Its encoded identity replaces only the intent,
  never the full memory write confirmation. `bound_ref` derives an address, `query_commits` verifies
  results. Preserve real IDs across handoff and offline cleanup. `discard_batch` freezes operation IDs
  under the private lock, drops it before I/O, and retries partial deletes with the original refs.
  Run `BoundPrivateCommitTest` in `tests/python/test_hisparse.py` on both SDK lines.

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
- `KVClient.set_immutable_group` accepts independent fixed-owner, volatile NX values only.
  `DATASYSTEM_IMMUTABLE_GROUP_MODE=auto` retries as `SetImmutableBatch` solely on a complete
  vector of distributed-master NX rejections issued before publication. Use `native` for a
  negative control and `batch` for known-incompatible workers. Never infer support from a
  binding, turn NX into upsert, or replay ambiguous responses in the dispatcher.
  `DATASYSTEM_IMMUTABLE_BATCH_WORKERS=1|2|4` bounds the optional per-client parallel submitter.
  Drain all tasks before releasing frozen windows. Compare `immutable_group_stats()` with
  worker RPC counts. Test `TestReadIntervalBatches`, `test_hisparse_fixed_owner_sealed_group`
  and `test_hisparse_group_handoff_adopts_original_private_sources` after any routing change.
- Private P/D transfer uses `seal_handoff` and `claim_handoff` in the same authenticated tenant. The
  fixed writer arbitrates a single receiver via immutable NX records. Legacy ack/abort close the
  snapshot. With explicit `claim.adopt()`, the receiver retains the offered payloads and owns
  cleanup. The source's `finish_handoff` cannot delete these objects. The receiver drains all
  leases and DMA, then retries `held.release()` until the retirement is confirmed. Do not purge
  a live session or reassign a ticket on timeout. There is no general cross-request CAS.
  When `parent_ticket` is supplied, the SDK checks the immutable parent hash and live root
  claimant in the same client session before writing the child gate. Upgrade both endpoints
  together. Retrying cancellation on the original source reconciles an uncertain freeze
  using its exact in-memory fence and owner reservation. Never repair a conflicting fence.
  See `AdoptedHandoffTest` and `TestKVClientMethods.test_hisparse_adopted_handoff_keeps_original_payload`.
- Request admission batches at most 256 private scopes in `seal_handoffs`, `claim_handoffs`,
  `adopt_handoffs`, `finish_adopted_handoffs` and `release_adopted_handoffs`. Drain all
  sources before dropping any pins. Decrease once per key, then retire offers, links,
  payloads, intents and fences in order. Acquire the root lock before child claim
  locks, sort peer locks by object identity, and never hold the registry mutex across RPC.
  Grouped NX does not guarantee atomicity. Preserve every pending receiver until its
  original decision is confirmed. Single-source dependency lists beyond 10000 keys use
  immutable intermediate records, removed after the offer and before source deletion.
  `HISPARSE_PD_REUSE_COMMIT=1` skips a second P payload scan only for verified original
  D1 standard references on a fresh fixed-owner writer. Check `BatchedHandoffTest` and
  `TestKVClientMethods.test_hisparse_group_handoff_adopts_original_private_sources`.
- `purge_handoffs_offline` deduplicates tickets and checkpoints up to 256 at a time.
  Validate all fresh retirement markers before publishing any GC journal in a batch.
  Confirm the journals before deleting controls, then remove journals last. An existing
  journal remains the retry anchor if the owner or retirement marker was already deleted.
  Completed batches are independent. No live namespace cleanup or ticket reuse.
- `resolve_snapshot(...).retain_independent(keys)` batches acquisition and validation and returns
  independent logical owners per distinct manifest. Cross-page dependency aliases fall back to
  individual retains. The payload is still protected by a separate physical lease while reading.
- HiSparse memory-only packed v1 accepts indexed `data2` and exact `data3` keys. The
  `KVClient.supports_exact_packed_intervals()` check is local. A probe with two ranges of one
  `data3` key must reach both upgraded workers. By default singleton batches use ordinary ReadIntervals.
  Worker bounds, versions and source pins stay mandatory. Python verifies the data3 NX result
  before committing and applies the configured integrity policy when reading. See
  `src/datasystem/worker/object_cache/{interval_owner_hints,packed_intervals}.h` and
  `TestKVClientMethods.test_hisparse_exact_packed_memory`.
- Opt in to staged Worker READ on volatile `data2` or `data3` objects with
  `HiSparseStore(local, window_bytes, owner_client=remote, sparse_chunk_bytes=4096,
  worker_read={"max_entries": 4096, "max_bytes": 256 << 20})`. Strict validation requires
  chunk metadata. External providers and durable storage cannot share this mode. The SDK
  charges the full source object size against its limits, even for a short read. The workers
  enforce their own physical pin limits and must enable authenticated READ explicitly.
- Set `worker_read={"preauthorize": True}` to allow `HiSparseStore.prepare_worker_reads(refs)`
  at admission. It uses only remaining inventory capacity and returns the number attempted
  successfully. `KVClient.prepare_worker_intervals(keys)` sends mode 3 with zero counts and
  accepts an empty, explicitly tagged response. Budget misses can acquire grants on first read.
- `KVClient.read_worker_intervals(intervals)` uses native authenticated packed Get, including
  singleton ranges. The local worker initiates remote READ. Its payload still reaches the SDK
  by local RPC. This path does not deliver directly to a GPU. Require a v1 reply echoing mode 1
  and the exact requested byte count. An old worker or a different route must fail.
- After reads drain, call `HiSparseStore.release_worker_reads()` or, at the lower level,
  `KVClient.release_worker_intervals(keys)` on the same client, tenant and worker for all attempted
  keys, including failed reads. Mode 2 sends one zero interval count per key and requires an
  empty mode 2 acknowledgement. Retry an ambiguous retirement with the same keys before
  reusing them. Retirement does not delete the object,
  release logical references or invalidate already returned payload buffers.
- Client-issued READ uses optional modes 4 and 5. `KVClient.supports_direct_reads()` only
  probes the local binding. Pass distinct volatile `data2`/`data3` keys and a fresh
  `session = secrets.token_hex(16)` to `prepare_direct_reads(keys, rails, session)`. The SDK
  splits calls at 1024 keys per RPC. Each Worker must acknowledge the operation, session
  and rail count. A mode 1 or 3 reply cannot satisfy a direct request.
- Each ordered grant contains `key, owner, epoch, token, version, size, rails`. Each of the
  1–4 rails identifies a dedicated receiving Jetty with `index, eid, uasid, jetty_id,
  jetty_token, segment`. Keep these capabilities private and out of logs. The 48-byte
  segment uses network order `!16sIIQQII` for EID, UASID, token ID, base, registered bytes,
  attributes and segment token. The SDK checks the read-only access bits, object size,
  key/index and OS-page-rounded extent. Both hosts must agree on the page size.
- Grant fields `read_partition` and `preregistered` report borrowed native SHM and a claimed
  registration respectively. Missing fields indicate the older snapshot path. A pre-registered
  grant must use a partition. Separate publication and registration costs from steady-state READ.
  The client may read only offsets in `[0, size)`. Transport completion, GPU visibility
  and consumer lifetimes remain the responsibility of the issuer.
- Stop new posts, drain every issued transfer, then unimport the segments. Call
  `release_direct_reads(keys, session, rails=rails)` on the original client route and tenant,
  even after partial prepare. On a lost response, retry all attempted keys with the same
  session and rail count. No partial result is exposed, but successful sub-batches may
  already have remote allocations. A release closes the session to future preparation.
  A changed client ID, worker address or registration generation cannot acknowledge an
  outstanding lease through that client. Never revoke on ambiguous DMA completion.
  A vanished client leaves its direct grants isolated until a verified drain. The
  disconnected-client GC for mode 1 cannot prove that direct issuer DMA has stopped.
- Check `tests/ut/client/packed_read_mode_test.cpp` and `TestReadIntervalBatches` in
  `tests/python/test_kv_cache_client.py`. Hardware acceptance requires authenticated
  workers, the opt-in export flag and a separate client-side issuer.
- `ReadLease.shm_region()` borrows a complete SDK SHM payload for a trusted local registration
  cache. Hold the lease until DMA drains and access ends, and the independent mapping guard until
  deregistration. See `TestKVClientMethods.test_hisparse_shm_region`.
- End-to-end usage, memory accounting, recovery and validation commands are in
  `docs/source_zh_cn/best_practices/hisparse_host_pool.md`. The SDK unit tests are in
  `tests/python/test_hisparse.py` and the live-worker test is part of `test_kv_cache_client.py`.
