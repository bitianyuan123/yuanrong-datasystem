# Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
# http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""DataSystem backend for the framework adapter, implemented by the native reference library.

Fallible calls return ``(Status, value)`` so the adapter can branch on the status without catching exceptions.
"""
from __future__ import annotations

import ctypes
import itertools
from typing import Sequence, Tuple

import numpy as np

from yr.datasystem.hisparse_onload import native
from yr.datasystem.hisparse_onload.contract import (
    Access, AckLevel, Binding, CommitReceipt, CommitState, Completion, GatherPlan, LocationHint, LocalPage,
    LogicalRef, Manifest, ManifestReceipt, ObjectRef, ReadLease, RowLayout, Status, Terminal, WriteIntent, WriteLease,
    WriteRange,
)

POINTER = ctypes.POINTER
INT64P = ctypes.POINTER(ctypes.c_int64)
UINT64P = ctypes.POINTER(ctypes.c_uint64)
UINT8P = ctypes.POINTER(ctypes.c_uint8)
C_INT32 = ctypes.c_int32
FNV_OFFSET = 1469598103934665603
FNV_PRIME = 1099511628211
MASK64 = (1 << 64) - 1


def digest_bytes(data: np.ndarray) -> int:
    digest = FNV_OFFSET
    for byte in bytearray(data):
        digest = ((digest ^ byte) * FNV_PRIME) & MASK64
    return digest


class NativeBackend:
    def __init__(self, library=None, budget_bytes: int = 1 << 30, durable: bool = True, external_backing: bool = False):
        self._library = native.load_library(library)
        native.bind(self._library)
        self._store = self._library.hisparse_onload_store_create(budget_bytes, 1 if durable else 0,
                                                                 1 if external_backing else 0)
        if not self._store:
            raise MemoryError("cannot create the onload store")
        self._op_ids = itertools.count(1)

    def close(self) -> None:
        if self._store:
            self._library.hisparse_onload_store_destroy(self._store)
            self._store = None

    def resolve(self, keys: Sequence[str]) -> list:
        encoded = [key.encode() for key in keys]
        array = (ctypes.c_char_p * len(encoded))(*encoded)
        hints = (native.CHint * len(encoded))()
        code = self._library.hisparse_onload_resolve(self._store, array, len(encoded), hints)
        if code != Status.OK:
            raise RuntimeError(f"resolve failed: {Status(code).name}")
        return [LocationHint(key, hint.version, hint.locality, hint.size, hint.manifestVersion)
                for key, hint in zip(keys, hints)]

    def prefetch(self, refs: Sequence[ObjectRef], byte_budget: int) -> list:
        keys = (ctypes.c_char_p * len(refs))(*[ref.key.encode() for ref in refs])
        versions = native.int64s([ref.content_version for ref in refs])
        statuses = (C_INT32 * len(refs))()
        ticket = ctypes.c_uint64()
        code = self._library.hisparse_onload_prefetch(self._store, keys, versions.ctypes.data_as(INT64P), len(refs),
                                                      byte_budget, ctypes.byref(ticket), statuses)
        if code != Status.OK:
            raise RuntimeError(f"prefetch failed: {Status(code).name}")
        self._ticket = ticket.value
        return [(ref, Status(status)) for ref, status in zip(refs, statuses)]

    def poll_prefetch(self, count: int) -> list:
        statuses = (C_INT32 * count)()
        written = ctypes.c_int64()
        code = self._library.hisparse_onload_prefetch_poll(self._store, self._ticket, statuses, count,
                                                           ctypes.byref(written))
        if code != Status.OK:
            raise RuntimeError(f"poll failed: {Status(code).name}")
        return [Status(status) for status in statuses[: written.value]]

    def cancel_prefetch(self) -> Status:
        return Status(self._library.hisparse_onload_prefetch_cancel(self._store, self._ticket))

    def acquire_read(self, ref: ObjectRef, expected_version: int, offset: int = 0, length: int = 0) -> Tuple[Status, object]:
        lease = native.CLease()
        code = self._library.hisparse_onload_acquire_read(self._store, ref.key.encode(), expected_version, offset,
                                                          length, ctypes.byref(lease))
        status = Status(code)
        if status != Status.OK:
            return status, None
        return status, ReadLease(lease.opId, ref.key, lease.version, lease.generation, lease.offset, lease.length)

    def release(self, lease: ReadLease) -> Status:
        return Status(self._library.hisparse_onload_release(self._store, lease.lease_id))

    def retain(self, page_key: str, manifest_version: int, request_epoch: int) -> Tuple[Status, object]:
        granted = ctypes.c_int64()
        code = self._library.hisparse_onload_retain(self._store, page_key.encode(), manifest_version, request_epoch,
                                                    ctypes.byref(granted))
        status = Status(code)
        return status, LogicalRef(page_key, granted.value, request_epoch) if status == Status.OK else None

    def drop_logical_ref(self, logical_ref: LogicalRef) -> Status:
        return Status(self._library.hisparse_onload_drop_logical_ref(self._store, logical_ref.page_key.encode(),
                                                                     logical_ref.manifest_version))

    def begin_write(self, intent: WriteIntent) -> Tuple[Status, object]:
        lease = native.CLease()
        code = self._library.hisparse_onload_begin_write(
            self._store, intent.object_key.encode(), intent.page_key.encode(), int(intent.shared), intent.size,
            intent.request_epoch, intent.branch_epoch, ctypes.byref(lease))
        status = Status(code)
        return status, WriteLease(lease.opId, intent.object_key, lease.offset, lease.length, lease.generation)

    def commit(self, lease: WriteLease, valid_bytes: int, digest: int, ack: AckLevel) -> Tuple[Status, CommitReceipt]:
        receipt = native.CReceipt()
        code = self._library.hisparse_onload_commit(self._store, lease.op_id, lease.extent_generation, valid_bytes,
                                                    digest, int(ack), ctypes.byref(receipt))
        return Status(code), CommitReceipt(receipt.opId, lease.object_key, receipt.version, receipt.validBytes,
                                           AckLevel(receipt.ack), CommitState(receipt.state))

    def abort(self, lease: WriteLease) -> Status:
        return Status(self._library.hisparse_onload_abort(self._store, lease.op_id, lease.extent_generation))

    def query_commit(self, op_id: int) -> Tuple[Status, CommitReceipt]:
        receipt = native.CReceipt()
        code = self._library.hisparse_onload_query_commit(self._store, op_id, ctypes.byref(receipt))
        return Status(code), CommitReceipt(receipt.opId, "", receipt.version, receipt.validBytes,
                                           AckLevel(receipt.ack), CommitState(receipt.state))

    def publish_manifest(self, manifest: Manifest, ack: AckLevel) -> Tuple[Status, ManifestReceipt]:
        keys = (ctypes.c_char_p * len(manifest.shards))(*[shard.key.encode() for shard in manifest.shards])
        versions = native.int64s([shard.content_version for shard in manifest.shards])
        lengths = native.int64s([shard.length for shard in manifest.shards])
        digests = np.ascontiguousarray([shard.digest for shard in manifest.shards], dtype=np.uint64)
        version = ctypes.c_int64()
        granted = C_INT32()
        code = self._library.hisparse_onload_publish_manifest(
            self._store, manifest.page_key.encode(), manifest.compatibility_id.encode(), manifest.valid_tokens, keys,
            versions.ctypes.data_as(INT64P), lengths.ctypes.data_as(INT64P), digests.ctypes.data_as(UINT64P),
            len(manifest.shards), int(ack), ctypes.byref(version), ctypes.byref(granted))
        status = Status(code)
        return status, ManifestReceipt(manifest.page_key, version.value, AckLevel(granted.value),
                                       CommitState.COMMITTED if status == Status.OK else CommitState.PENDING)

    def bind(self, lease: object, access: Access) -> Tuple[Status, Binding]:
        data = UINT8P()
        length = ctypes.c_int64()
        if access == Access.WRITE:
            code = self._library.hisparse_onload_write_region(self._store, lease.op_id, ctypes.byref(data),
                                                              ctypes.byref(length))
        else:
            code = self._library.hisparse_onload_read_region(self._store, lease.lease_id, ctypes.byref(data),
                                                             ctypes.byref(length))
        status = Status(code)
        if status != Status.OK:
            return status, None
        memory = native.as_bytes(ctypes.cast(data, ctypes.c_void_p).value, length.value)
        generation = lease.extent_generation
        return status, Binding(next(self._op_ids), access, generation, (LocalPage(0, 0, length.value, 0),), memory)

    @staticmethod
    def _page_table(binding: Binding):
        bases = np.ascontiguousarray([binding.memory.ctypes.data + page.offset for page in binding.pages],
                                     dtype=np.uint64)
        lengths = native.int64s([page.length for page in binding.pages])
        valid = native.int64s([page.valid_rows for page in binding.pages])
        return bases, lengths, valid

    def gather_rows(self, binding: Binding, src_layout: RowLayout, dst_layout: RowLayout, plan: GatherPlan,
                    dst: np.ndarray, dst_rows: int = 0) -> Completion:
        bases, lengths, valid = self._page_table(binding)
        entries = native.int64s(plan.entries, 3)
        destination = np.ascontiguousarray(dst, dtype=np.uint8)
        source_layout, target_layout = native.to_c_layout(src_layout), native.to_c_layout(dst_layout)
        report = native.CReport()
        self._library.hisparse_onload_gather_rows(
            bases.ctypes.data_as(UINT64P), lengths.ctypes.data_as(INT64P), valid.ctypes.data_as(INT64P),
            len(binding.pages), binding.access, binding.extent_generation, ctypes.byref(source_layout),
            ctypes.byref(target_layout), entries.ctypes.data_as(INT64P), len(entries),
            dst_rows or destination.size // max(dst_layout.row_bytes, 1), destination.ctypes.data_as(UINT8P),
            destination.size, ctypes.byref(report))
        status = Status(report.status)
        return Completion(plan.epoch, status, Terminal.OK if status == Status.OK else Terminal.FAILED, report.rows,
                          0 if status == Status.OK else 1)

    def write_blocks(self, binding: Binding, src_layout: RowLayout, dst_layout: RowLayout,
                     ranges: Sequence[WriteRange], src: np.ndarray) -> Completion:
        bases, lengths, valid = self._page_table(binding)
        flat = native.int64s([(r.src_row, r.dst_page, r.dst_row, r.rows) for r in ranges], 4)
        source = np.ascontiguousarray(src, dtype=np.uint8)
        source_layout, target_layout = native.to_c_layout(src_layout), native.to_c_layout(dst_layout)
        report = native.CReport()
        self._library.hisparse_onload_write_blocks(
            source.ctypes.data_as(UINT8P), source.size, source.size // max(src_layout.row_bytes, 1),
            ctypes.byref(source_layout), bases.ctypes.data_as(UINT64P), lengths.ctypes.data_as(INT64P),
            valid.ctypes.data_as(INT64P), len(binding.pages), binding.access, binding.extent_generation,
            ctypes.byref(target_layout), flat.ctypes.data_as(INT64P), len(flat), ctypes.byref(report))
        status = Status(report.status)
        return Completion(next(self._op_ids), status, Terminal.OK if status == Status.OK else Terminal.FAILED,
                          report.rows, 0 if status == Status.OK else 1)

    def compact(self, src_rows: np.ndarray, dst_rows: np.ndarray, counts: np.ndarray | None, reach: np.ndarray | None,
                page_tokens: int = 0) -> Tuple[Status, dict]:
        width = src_rows.shape[1]
        requests = src_rows.shape[0]
        counts_array = native.int64s(counts if counts is not None else [width] * requests)
        compact = native.CCompact()
        src = native.int64s(src_rows)
        dst = native.int64s(dst_rows)
        if reach is None:
            raise ValueError("reach is required")
        flags = np.ascontiguousarray(reach, dtype=np.uint8)
        code = self._library.hisparse_onload_compact_by_reach(
            src.ctypes.data_as(INT64P), dst.ctypes.data_as(INT64P), counts_array.ctypes.data_as(INT64P), requests,
            width, flags.ctypes.data_as(UINT8P), len(flags), page_tokens, ctypes.byref(compact))
        status = Status(code)
        result = {}
        if status == Status.OK:
            result = self._copy_compact(compact, requests)
        self._library.hisparse_onload_compact_free(ctypes.byref(compact))
        return status, result

    @staticmethod
    def _copy_compact(compact: native.CCompact, requests: int) -> dict:
        def take(pointer, count):
            return np.ctypeslib.as_array(pointer, shape=(count,)).copy() if count else np.zeros(0, dtype=np.int64)

        return {"ready_src": take(compact.readySrc, compact.readyCount),
                "ready_dst": take(compact.readyDst, compact.readyCount),
                "ready_positions": take(compact.readyPositions, compact.readyCount),
                "ready_counts": take(compact.readyCounts, requests),
                "pending_src": take(compact.pendingSrc, compact.pendingCount),
                "pending_positions": take(compact.pendingPositions, compact.pendingCount),
                "pending_counts": take(compact.pendingCounts, requests)}

    def evict(self, key: str) -> Status:
        return Status(self._library.hisparse_onload_evict(self._store, key.encode()))

    def expire(self, key: str, ttl_ns: int) -> Status:
        return Status(self._library.hisparse_onload_expire(self._store, key.encode(), ttl_ns))

    def spill(self, key: str) -> Status:
        return Status(self._library.hisparse_onload_spill(self._store, key.encode()))

    def set_remote_copy(self, key: str, version: int, data: np.ndarray) -> Status:
        payload = np.ascontiguousarray(data, dtype=np.uint8)
        return Status(self._library.hisparse_onload_set_remote_copy(self._store, key.encode(), version,
                                                                     payload.ctypes.data_as(UINT8P), payload.size))

    def declare_remote(self, key: str, version: int, size: int) -> Status:
        return Status(self._library.hisparse_onload_declare_remote(self._store, key.encode(), version, size))

    def complete_transfer(self, key: str, version: int, data: np.ndarray) -> Status:
        payload = np.ascontiguousarray(data, dtype=np.uint8)
        return Status(self._library.hisparse_onload_complete_transfer(self._store, key.encode(), version,
                                                                      payload.ctypes.data_as(UINT8P), payload.size))

    def finish_transfer(self, key: str, version: int, ok: bool = True) -> Status:
        return Status(self._library.hisparse_onload_finish_transfer(self._store, key.encode(), version, int(ok)))

    def defer_transfers(self, enable: bool) -> None:
        self._library.hisparse_onload_defer_transfers(self._store, int(enable))

    def deferred_transfer_calls(self) -> int:
        return self._library.hisparse_onload_deferred_transfer_calls()

    def restart(self) -> None:
        self._library.hisparse_onload_restart(self._store)

    def local_bytes(self) -> int:
        return self._library.hisparse_onload_local_bytes(self._store)

    def generation(self) -> int:
        return self._library.hisparse_onload_generation(self._store)

    def locality(self, key: str):
        from yr.datasystem.hisparse_onload.contract import Locality
        return Locality(self._library.hisparse_onload_locality(self._store, key.encode()))
