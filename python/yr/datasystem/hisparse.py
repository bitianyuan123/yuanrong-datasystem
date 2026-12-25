# Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
# Licensed under the Apache License, Version 2.0.

"""Immutable HiSparse pages and bounded host access over an authenticated KVClient."""

import base64
import hashlib
import json
import logging
import os
import re
import stat
import tempfile
import threading
import uuid
import weakref
from collections import Counter, OrderedDict
from collections.abc import Mapping
from concurrent.futures import CancelledError, Future
from contextlib import ExitStack, contextmanager
from copy import copy
from dataclasses import dataclass, field
from functools import partial
from itertools import islice
from numbers import Integral
from pathlib import Path
from time import perf_counter_ns
from types import MappingProxyType


_DATA_RECEIPT_SECRET = re.compile(r"dr1-[0-9a-f]{32}")
_DIGEST = re.compile(r"[0-9a-f]{64}")
_BOUND_PREFIX = "hbd1:"
_BOUND_OP = re.compile(r"hbd1:([0-9a-f]{64}):([0-9a-f]{64}):([1-9][0-9]{0,18}):([0-9a-f]{64})")
_MAX_CHUNKS = 4096
_MAX_CHUNK_BYTES = (1 << 63) - 1
_DIGEST_BYTES = hashlib.sha256().digest_size
_STAGED_ID = re.compile(r"prefix-shard/([0-9a-f]{64}/[0-9a-f]{32})/[0-9a-f]{64}")
_logger = logging.getLogger(__name__)
_HANDOFF_MAX_SCOPES = 256
_PACKED_PER_KEY = 256
_PACKED_BYTES = 64 * 1024 * 1024
_NATIVE_GET_LIMIT = 10000  # OBJECT_KEYS_MAX_SIZE_LIMIT in common/util/validator.h


def _encode(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()


def _digest(data):
    return hashlib.sha256(data).hexdigest()


def _identifier(value):
    if not isinstance(value, str) or not value:
        raise ValueError("expected a non-empty identifier")
    return _digest(value.encode())


def _equal_content(left, right):
    return left.keys() == right.keys() and all(
        (ref.digest, ref.size) == (right[role].digest, right[role].size) for role, ref in left.items()
    )


class CommitConflict(RuntimeError):
    """The durable operation identity or page name already denotes different bytes."""


def _chunk_identity(size, digest, chunk_bytes, table):
    binding = hashlib.sha256(f"hs2:{size}:{digest}:{chunk_bytes}:".encode())
    binding.update(table)
    return binding.hexdigest()


@dataclass(frozen=True)
class ObjectRef:
    key: str
    size: int
    digest: str
    durable: bool
    op_id: str
    chunk_bytes: int = 0
    chunk_digests: bytes = field(default=b"", repr=False, hash=False)
    _binding: str = field(init=False, default="", repr=False, compare=False)

    def __post_init__(self):
        chunk = self.chunk_bytes
        if type(chunk) is not int or type(self.chunk_digests) is not bytes:
            raise ValueError("invalid chunk descriptor")
        if not chunk and not self.chunk_digests:
            return
        if (type(self.size) is not int or not 0 < chunk < self.size <= _MAX_CHUNK_BYTES
                or not isinstance(self.digest, str) or not _DIGEST.fullmatch(self.digest)):
            raise ValueError("invalid chunk shape")
        count = (self.size + chunk - 1) // chunk
        if count > _MAX_CHUNKS or len(self.chunk_digests) != count * _DIGEST_BYTES:
            raise ValueError("incorrect chunk checksum count")
        object.__setattr__(self, "_binding", _chunk_identity(self.size, self.digest, chunk, self.chunk_digests))

    def to_dict(self):
        record = dict(key=self.key, size=self.size, digest=self.digest, durable=self.durable, op_id=self.op_id)
        if self.chunk_bytes:
            record.update(chunk_bytes=self.chunk_bytes, chunk_digests=base64.b64encode(self.chunk_digests).decode())
        return record

    @classmethod
    def from_dict(cls, record):
        if "chunk_digests" in record or "chunk_bytes" in record:
            table = record.get("chunk_digests")
            if (not isinstance(table, str) or not table or not record.get("chunk_bytes")
                    or len(table) > 4 * ((_MAX_CHUNKS * _DIGEST_BYTES + 2) // 3)):
                raise ValueError("invalid chunk checksums")
            record = dict(record, chunk_digests=base64.b64decode(table, validate=True))
        return cls(**record)


@dataclass(frozen=True)
class _SparsePlan:
    ref: ObjectRef
    ranges: tuple
    size: int
    _hash: int = field(init=False, repr=False, compare=False)

    def __post_init__(self):
        object.__setattr__(self, "_hash", hash((self.ref, self.ranges, self.size)))

    def __hash__(self):
        return self._hash

    @property
    def op_id(self):
        return self.ref.op_id


def _merge_intervals(intervals):
    merged = []
    for start, end in intervals:
        if merged and start <= merged[-1][1]:
            merged[-1] = (merged[-1][0], max(merged[-1][1], end))
        else:
            merged.append((start, end))
    return merged


def _requested_intervals(ref, ranges):
    intervals = []
    for start, length in ranges:
        if any(isinstance(n, bool) or not isinstance(n, Integral) for n in (start, length)):
            raise ValueError("expected integer byte range")
        start, length = int(start), int(length)
        if start < 0 or length < 1 or start + length > ref.size:
            raise ValueError("sparse range outside object")
        intervals.append((start, start + length))
    if not intervals:
        raise ValueError("empty sparse read")
    intervals.sort()
    return _merge_intervals(intervals)


def _verify_slice(ref, view, offset, length):
    if view.nbytes != length:
        raise ValueError("short sparse read")
    chunk = ref.chunk_bytes
    if not chunk:
        if ".m.data3." not in ref.key:
            raise ValueError("unindexed range outside the memory protocol")
        return
    for pos in range(0, length, chunk):
        index = (offset + pos) // chunk * _DIGEST_BYTES
        expected = ref.chunk_digests[index:index + _DIGEST_BYTES]
        if hashlib.sha256(view[pos:pos + chunk]).digest() != expected:
            raise ValueError("sparse chunk checksum mismatch")


def _verified_part(ref, buffer, offset, length):
    if buffer is None:
        raise KeyError(ref.key)
    view = buffer.immutable_data().cast("B").toreadonly()
    try:
        _verify_slice(ref, view, offset, length)
        return view
    except BaseException:
        view.release()
        raise


def _interval_reader(client, enabled, durable):
    if enabled is not None and type(enabled) is not bool:
        raise TypeError("packed_intervals must be a bool or None")
    if not callable(getattr(type(client), "set_packed_intervals", None)):
        if enabled and getattr(client, "packed_intervals", False) is not True:
            raise RuntimeError("reader lacks packed interval support")
        return client
    if durable and enabled:
        raise ValueError("packed DataSystem intervals require in-memory objects")
    if durable:
        enabled = False
    elif enabled is None:
        setting = os.getenv("HISPARSE_PACKED_INTERVALS")
        if setting is None:
            return client
        if setting not in ("0", "1"):
            raise ValueError("HISPARSE_PACKED_INTERVALS must be 0 or 1")
        enabled = setting == "1"
    current = getattr(client, "packed_singletons", False) is True
    setting = os.getenv("HISPARSE_PACKED_SINGLETONS")
    if setting not in (None, "0", "1"):
        raise ValueError("HISPARSE_PACKED_SINGLETONS must be 0 or 1")
    singletons = enabled and (current if setting is None else setting == "1")
    if getattr(client, "packed_intervals", False) is enabled and singletons == current:
        return client
    reader = copy(client)
    if singletons:
        reader.set_packed_intervals(True, singletons=True)
        if getattr(reader, "packed_singletons", False) is not True:
            raise RuntimeError("reader lacks single-range packed support")
    else:
        reader.set_packed_intervals(enabled)
    if getattr(reader, "packed_intervals", False) is not enabled:
        raise RuntimeError("reader did not select the requested interval mode")
    return reader


def _packed_fragments(ranges):
    start = size = 0
    for pos, (_, length) in enumerate(ranges):
        if pos > start and (pos - start == _PACKED_PER_KEY or size + length > _PACKED_BYTES):
            yield start, pos, size
            start, size = pos, 0
        size += length
    yield start, len(ranges), size


def _packed_batches(plans, singletons=False):
    seen = set()
    start = count = size = 0
    for pos, plan in enumerate(plans):
        key, n = plan.ref.key, len(plan.ranges)
        if n > _PACKED_PER_KEY or n > _NATIVE_GET_LIMIT or ((singletons or n > 1) and plan.size > _PACKED_BYTES):
            raise ValueError("one sparse plan exceeds packed Get limits")
        multi = singletons or count > len(seen) or n > 1
        if key in seen or count + n > _NATIVE_GET_LIMIT or (multi and size + plan.size > _PACKED_BYTES):
            yield plans[start:pos]
            start, count, size = pos, 0, 0
            seen.clear()
        seen.add(key)
        count += n
        size += plan.size
    if start < len(plans):
        yield plans[start:] if start else plans


def _packed_rounds(plans, batches, singletons=False):
    # A native batch accepts a key only once. Interleave repeated keys without widening any lease.
    if len(batches) <= 2:
        return batches, None
    depth, rounds = {}, []
    for i, plan in enumerate(plans):
        key = plan.ref.key
        level = depth.get(key, 0)
        if level + 1 >= len(batches):
            return batches, None
        if level == len(rounds):
            rounds.append([])
        rounds[level].append(i)
        depth[key] = level + 1
    if len(rounds) == 1:
        return batches, None
    order = [i for group in rounds for i in group]
    interleaved = list(_packed_batches([plans[i] for i in order], singletons))
    if len(interleaved) >= len(batches):
        return batches, None
    return interleaved, order


def _compact_read(plan, buffers, index, stats):
    if len(plan.ranges) == 1:
        buffer = buffers[index]
        return buffer, _verified_part(plan.ref, buffer, *plan.ranges[0])
    packed = getattr(buffers, "compact_view", None)
    if callable(packed):
        owner = packed(index, len(plan.ranges))
        view = memoryview(owner).cast("B").toreadonly()
        try:
            if view.nbytes != plan.size:
                raise ValueError("wrong packed sparse size")
            if plan.ref.chunk_bytes:
                offset = 0
                for start, length in plan.ranges:
                    _verify_slice(plan.ref, view[offset:offset + length], start, length)
                    offset += length
            stats["sparse_contiguous_bytes"] += plan.size
            return owner, view
        except BaseException:
            view.release()
            raise
    payload = bytearray(plan.size)
    offset = 0
    with memoryview(payload) as target:
        for i, (start, length) in enumerate(plan.ranges, index):
            with _verified_part(plan.ref, buffers[i], start, length) as view:
                before = perf_counter_ns()
                target[offset:offset + length] = view
                stats["sparse_copy_ns"] += perf_counter_ns() - before
                offset += length
    stats["sparse_copy_bytes"] += offset
    return payload, memoryview(payload).toreadonly()


class _Profile:
    def __init__(self):
        self.counts = Counter()
        self.lock = threading.Lock()

    def add(self, **samples):
        with self.lock:
            self.counts.update(samples)

    def snapshot(self):
        with self.lock:
            return dict(self.counts)


class ReadWindowFull(BufferError):
    """The host window could not reserve new buffers; no native read has started."""

    window_reservation_failed = True


class _Window:
    def __init__(self, size):
        if type(size) is not int or size <= 0:
            raise ValueError("window_bytes must be a positive integer")
        self.limit = size
        self.used = 0
        self.peak = 0
        self.lock = threading.Lock()

    def reserve(self, size):
        if type(size) is not int or size <= 0:
            raise ValueError("empty or invalid KV object")
        with self.lock:
            if size > self.limit - self.used:
                raise ReadWindowFull("HiSparse window exhausted")
            self.used += size
            self.peak = max(self.peak, self.used)

    def release(self, size):
        with self.lock:
            self.used -= size


class ReadLease:
    """Release only after the last device access to view has drained."""

    def __init__(self, view, release):
        self.view = view
        self._release = release
        self._lock = threading.Lock()

    def shm_region(self):
        """Return (base, size, payload_offset, guard) for a trusted, isolated SHM reader.

        Keep the lease through the last object read and the guard through device deregistration.
        The guard retains the mapping only. It does not prevent object reuse or authorize other bytes.
        """
        with self._lock:
            if self._release is None:
                raise RuntimeError("read lease released")
            export = getattr(self.view.obj, "_ShmRegion", None)
            if export is None:
                raise NotImplementedError("SHM registration requires a native DataSystem read lease")
            return export(self.view)

    def release(self):
        with self._lock:
            if self._release is not None:
                self.view.release()
                self._release()
                self._release = None

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.release()


class HostCacheDrainError(RuntimeError):
    """The registered target or its access permissions must remain live until process recovery."""

    host_cache_drain_unknown = True


_host_cache_quarantine = []
_live_host_registrations = set()
_host_registration_lock = threading.Lock()


class _RegisteredHostCache:
    _counters = ("registered_rails", "registered_segments", "capacity_bytes", "registrations", "unregisters",
                 "confirmed_fills", "confirmed_bytes", "slot_exports", "owner_fill_calls", "owner_fill_rpc_ns",
                 "owner_zero_length_cqes", "owner_acquire_ns", "owner_bind_ns", "owner_queue_ns", "owner_transfer_ns",
                 "owner_release_ns")
    _rail_counters = ("posted_wrs", "posted_sges", "posted_bytes", "completed_wrs", "completed_bytes", "cq_errors",
                      "cq_batches", "finish_cq_calls", "source_acquire_ns", "export_and_bind_ns", "release_ns",
                      "post_ack_ns", "cq_wait_ns", "visibility_ns")

    def __init__(self, provider, slab, window):
        try:
            view = memoryview(slab)
        except TypeError:
            array = slab.numpy()
            if array.__array_interface__["data"][0] != slab.data_ptr():
                raise ValueError("host cache registration requires a zero-copy CPU view")
            view = memoryview(array)
        self._view = view.cast("B")
        if self._view.readonly or not self._view.nbytes:
            raise ValueError("host cache requires a nonempty writable contiguous allocation")
        self._window = window
        self._slab = slab
        self._lock = threading.Lock()
        self._active = {}
        self._poisoned = False
        self._capacity_bytes = self._view.nbytes
        self._closed_stats = {}
        try:
            self._handle = provider.register_host_cache(slab)
        except BaseException as exc:
            if getattr(exc, "host_cache_drain_unknown", False) is True or not isinstance(exc, Exception):
                _host_cache_quarantine.append((self, provider))
                raise HostCacheDrainError("host cache registration did not confirm rollback") from exc
            raise
        if not all(callable(getattr(self._handle, name, None)) for name in ("fill", "close")):
            _host_cache_quarantine.append((self, provider))
            raise HostCacheDrainError("provider returned a registration without a valid fill and close contract")
        with _host_registration_lock:
            _live_host_registrations.add(self)

    @property
    def capacity_bytes(self):
        return self._capacity_bytes

    @staticmethod
    def _counters_from(raw, fields):
        return {k: raw[k] for k in fields if type(raw.get(k)) is int and raw[k] >= 0}

    def _stats(self):
        if self._handle is None:
            raw = self._closed_stats
        else:
            get_stats = getattr(self._handle, "stats", None)
            raw = get_stats() if callable(get_stats) else {}
        if not isinstance(raw, Mapping):
            return {}
        result = self._counters_from(raw, self._counters)
        if type(raw.get("quarantined")) is bool:
            result["quarantined"] = raw["quarantined"]
        if isinstance(raw.get("rail_profile"), Mapping):
            result["rail_profile"] = {
                k: self._counters_from(v, self._rail_counters) for k, v in raw["rail_profile"].items()
                if isinstance(k, str) and re.fullmatch(r"rail_[0-9]+", k) and isinstance(v, Mapping)
            }
        return result

    def stats(self):
        with self._lock:
            return self._stats()

    def _begin(self, offset, size):
        if type(offset) is not int or not 0 <= offset <= self.capacity_bytes - size:
            raise ValueError("host cache fill outside registered allocation")
        end = offset + size
        with self._lock:
            if self._handle is None or self._poisoned:
                raise RuntimeError("host cache registration closed or quarantined")
            if any(offset < hi and lo < end for lo, hi in self._active.items()):
                raise BufferError("overlapping in-flight host cache fills")
            self._window.reserve(size)
            self._active[offset] = end

    def _fill(self, store, ref, offset):
        guard = store.acquire_cached_read_guard(ref)
        try:
            self._begin(offset, ref.size)
        except BaseException:
            guard.release()
            raise
        profile = store._profile
        started = perf_counter_ns() if profile else 0
        uncertain = False
        try:
            try:
                visible = self._handle.fill(ref.key, ref.size, ref.digest, offset)
                if type(visible) is not int or not 0 <= visible <= ref.size:
                    raise HostCacheDrainError("invalid provider completion for registered host fill")
            except BaseException as exc:
                if getattr(exc, "host_cache_drain_unknown", False) is True or not isinstance(exc, Exception):
                    uncertain = True
                    with self._lock:
                        self._poisoned = True
                        _host_cache_quarantine.append((self, guard))
                    if profile:
                        profile.add(host_cache_registered_uncertain=1)
                    raise HostCacheDrainError("registered host fill has unknown completion") from exc
                raise
            filled = perf_counter_ns() if profile else 0
            if visible != ref.size or _digest(self._view[offset:offset + ref.size]) != ref.digest:
                raise ValueError("registered host cache fill length or checksum mismatch")
            if profile:
                profile.add(host_cache_registered_fills=1, host_cache_registered_bytes=visible,
                            host_cache_registered_fill_ns=filled - started,
                            host_cache_registered_checksum_ns=perf_counter_ns() - filled)
            return visible
        except BaseException:
            if profile:
                profile.add(host_cache_registered_failures=1)
            raise
        finally:
            if not uncertain:
                with self._lock:
                    del self._active[offset]
                    self._window.release(ref.size)
                guard.release()

    def close(self):
        with self._lock:
            if self._handle is None:
                return
            if self._poisoned:
                raise HostCacheDrainError("registered host cache requires process recovery")
            if self._active:
                raise BufferError("registered host cache has in-flight fills")
            try:
                if self._handle.close() is not None:
                    raise HostCacheDrainError("provider did not confirm deregistration")
            except BaseException as exc:
                self._poisoned = True
                _host_cache_quarantine.append(self)
                raise HostCacheDrainError("host cache deregistration did not complete") from exc
            try:
                self._closed_stats = self._stats()
            finally:
                self._handle = self._slab = None
                self._view.release()
                with _host_registration_lock:
                    _live_host_registrations.discard(self)


class _CachedReadVersion:
    __slots__ = ("__weakref__",)


class _CachedReadGuard:
    def __init__(self, on_release=None):
        self._release = on_release
        self._lock = threading.Lock() if on_release is not None else None

    def release(self):
        if self._lock is not None:
            with self._lock:
                if self._release is not None:
                    self._release()
                    self._release = None

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.release()


_PUBLIC_READ_GUARD = _CachedReadGuard()


class DeviceGatherDrainError(RuntimeError):
    """Device batch completion is unknown. Keep all source and target resources isolated."""

    device_gather_drain_unknown = True


_device_gather_quarantine = []


def _checked_device_spans(spans, source_size, destination_size, intervals):
    checked = []
    for src, dst, size in spans:
        if any(not isinstance(n, Integral) or isinstance(n, bool) for n in (src, dst, size)):
            raise ValueError("expected integer device offsets and length")
        src, dst, size = int(src), int(dst), int(size)
        if src < 0 or dst < 0 or size <= 0 or src + size > source_size or dst + size > destination_size:
            raise ValueError("device gather span outside source or destination")
        intervals.append((dst, dst + size))
        checked.append((src, dst, size))
    if not checked:
        raise ValueError("empty device gather plan")
    return tuple(checked)


class _PrivateDeviceReadLease:
    def __init__(self, lease, store, op_id):
        self._lease = lease
        self._store = store
        self._op_id = op_id
        self._lock = threading.Lock()

    def prepare_destination(self, destination, *, stream=None):
        with self._lock:
            if self._lease is None:
                raise ValueError("device read lease already released")
            prepare = getattr(self._lease, "prepare_destination", None)
            if prepare is not None:
                prepare(destination, stream=stream)

    def prepare_plan(self, destination, spans, *, stream=None):
        with self._lock:
            if self._lease is None:
                raise ValueError("device read lease already released")
            if callable(getattr(type(self._lease), "prepare_plan", None)):
                self._lease.prepare_plan(destination, spans, stream=stream)
            else:
                prepare = getattr(self._lease, "prepare_destination", None)
                if prepare is not None:
                    prepare(destination, stream=stream)

    def submit_gather(self, destination, spans, *, stream=None):
        with self._lock:
            if self._lease is None:
                raise ValueError("device read lease already released")
            return self._lease.submit_gather(destination, spans, stream=stream)

    def release(self):
        with self._lock:
            if self._lease is not None:
                self._lease.release()
                self._store._leave_op(self._op_id)
                self._lease = None


@dataclass
class _Fetch:
    ready: Future = field(default_factory=Future)
    users: int = 0
    buffer: object = None
    view: memoryview = None


class _ReadPool:
    def __init__(self, window, profile):
        self._window = window
        self._profile = profile
        self._pending = {}
        self._lock = threading.Lock()

    def reserve(self, refs):
        with self._lock:
            fresh = {ref: _Fetch() for ref in dict.fromkeys(refs) if ref not in self._pending}
            entries = [(ref, self._pending.get(ref) or fresh[ref]) for ref in refs]
            if fresh:
                self._window.reserve(sum(ref.size for ref in fresh))
                self._pending.update(fresh)
            for _, group in entries:
                group.users += 1
        if self._profile and entries:
            self._profile.add(read_reservations=1, read_requested_refs=len(entries),
                              read_joined_refs=len(entries) - len(fresh))
        return entries, fresh

    def _drop(self, ref, group, on_release):
        with self._lock:
            group.users -= 1
            if not group.users:
                del self._pending[ref]
                group.ready = None
                if group.view is not None:
                    group.view.release()
                    group.view = group.buffer = None
                self._window.release(ref.size)
        if on_release is not None:
            on_release(ref)

    @staticmethod
    def _fetch_batch(fresh, load):
        needed = list(fresh)
        for start in range(0, len(needed), _NATIVE_GET_LIMIT):
            chunk = needed[start:start + _NATIVE_GET_LIMIT]
            try:
                results = load(chunk)
            except BaseException as exc:
                exc = exc.with_traceback(None)
                for ref in chunk:
                    fresh[ref].ready.set_exception(exc)
            else:
                for ref, result in zip(chunk, results):
                    group = fresh[ref]
                    if isinstance(result, BaseException):
                        group.ready.set_exception(result)
                    else:
                        group.buffer, group.view = result
                        group.ready.set_result(None)

    def acquire_one(self, ref, group, first, load, on_release):
        try:
            if first:
                try:
                    group.buffer, group.view = load(ref)
                except BaseException as exc:
                    group.ready.set_exception(exc)
                    raise
                group.ready.set_result(None)
            else:
                group.ready.result()
            return ReadLease(group.view[:], partial(self._drop, ref, group, on_release))
        except BaseException:
            self._drop(ref, group, on_release)
            raise

    def acquire_batch(self, entries, fresh, load, on_release, scoped=None):
        self._fetch_batch(fresh, load)
        leases = []
        try:
            for idx, (ref, group) in enumerate(entries):
                group.ready.result()
                release = on_release if scoped is None else scoped[idx]._end_read
                leases.append(ReadLease(group.view[:], partial(self._drop, ref, group, release)))
        except BaseException:
            for lease in leases:
                lease.release()
            for idx in range(len(leases), len(entries)):
                ref, group = entries[idx]
                self._drop(ref, group, on_release if scoped is None else scoped[idx]._end_read)
            raise
        return leases

    def subscribe(self, ref, load, executor, on_release):
        with self._lock:
            group = self._pending.get(ref)
            first = group is None
            if first:
                self._window.reserve(ref.size)
                group = self._pending[ref] = _Fetch()
            group.users += 1

        if self._profile:
            self._profile.add(read_reservations=1, read_requested_refs=1, read_joined_refs=int(not first))
        drop = partial(self._drop, ref, group, on_release)
        ticket = Future()

        def deliver(ready):
            if not ticket.set_running_or_notify_cancel():
                drop()
                return
            try:
                ready.result()
                lease = ReadLease(group.view[:], drop)
            except BaseException as exc:
                drop()
                ticket.set_exception(exc)
            else:
                ticket.set_result(lease)

        def fetch():
            try:
                group.buffer, group.view = load(ref)
            except BaseException as exc:
                group.ready.set_exception(exc)
            else:
                group.ready.set_result(None)

        group.ready.add_done_callback(deliver)
        if first:
            if executor is None:
                fetch()
            else:
                try:
                    job = executor.submit(fetch)
                except BaseException as exc:
                    group.ready.set_exception(exc)
                else:
                    def cancelled(future):
                        if future.cancelled():
                            group.ready.set_exception(CancelledError())
                    job.add_done_callback(cancelled)
        return ticket


class WriteLease:
    def __init__(self, store, op_id, size, *, sealed=None):
        self.store = store
        self.op_id = op_id
        self.size = size
        self.view = memoryview(bytearray(size)) if sealed is None else sealed.cast("B")
        self._lock = threading.Lock()
        self._state = "open"
        self._receipt = None
        self._on_release = None

    def _finish(self, state):
        self.view.release()
        self.store._window.release(self.size)
        self._state = state
        if self._on_release:
            self._on_release()


class PrefixUnavailableError(KeyError):
    """This request can recompute the prefix. No shard references remain held by this attempt."""


class IncompleteRelease(RuntimeError):
    def __init__(self, logical_ref):
        super().__init__("retry release on logical_ref")
        self.logical_ref = logical_ref


class IncompletePublication(RuntimeError):
    """The candidate still owns staging objects. Retry candidate.close()."""

    def __init__(self, candidate):
        super().__init__(f"retry prefix candidate cleanup: {candidate.page_key} {candidate.attempt_id}")
        self.candidate = candidate


@dataclass
class _LiveManifest:
    shards: Mapping
    size: int
    users: int = 1


class _LiveManifests:
    """One authenticated reader, one namespace. Never hold the lock across a client call."""

    def __init__(self, limit, profile):
        self._limit = limit
        self._profile = profile
        self._pid = os.getpid()
        self._lock = threading.Lock()
        self._entries = {}
        self._used = self._revision = 0
        if profile:
            profile.add(live_manifest_bytes=0, live_manifest_pages=0)

    def _check_process(self):
        if self._pid != os.getpid():
            raise RuntimeError("create a new authenticated HiSparseStore after fork")

    def lookup(self, keys):
        self._check_process()
        if any(not isinstance(key, str) or not key for key in keys):
            raise ValueError("expected a non-empty identifier")
        with self._lock:
            return self._revision, {key: self._entries[key] for key in keys if key in self._entries}

    def revision(self):
        self._check_process()
        with self._lock:
            return self._revision

    def _remove(self, key):
        entry = self._entries.pop(key, None)
        if entry is not None:
            self._used -= entry.size
            if self._profile:
                self._profile.add(live_manifest_bytes=-entry.size, live_manifest_pages=-1)

    def invalidate(self, keys=None):
        self._check_process()
        with self._lock:
            self._revision += 1
            if keys is None:
                keys = list(self._entries)
            for key in keys:
                self._remove(key)

    def observe(self, keys, resolved):
        self._check_process()
        with self._lock:
            for key in keys:
                entry = self._entries.get(key)
                if entry is not None and entry.shards != resolved[key]:
                    self._remove(key)
                    self._revision += 1

    def attach(self, key, shards, size, revision):
        self._check_process()
        with self._lock:
            if revision != self._revision:
                raise PrefixUnavailableError(key)
            entry = self._entries.get(key)
            if entry is not None:
                if entry.shards is not shards and entry.shards != shards:
                    self._remove(key)
                    self._revision += 1
                    raise CommitConflict("conflicting active page manifests")
                entry.users += 1
            elif size > self._limit - self._used:
                if self._profile:
                    self._profile.add(live_manifest_rejections=1)
                return None
            else:
                entry = self._entries[key] = _LiveManifest(shards, size)
                self._used += size
                if self._profile:
                    self._profile.add(live_manifest_bytes=size, live_manifest_pages=1)
            return partial(self._drop, key, entry)

    def _drop(self, key, entry):
        self._check_process()
        with self._lock:
            if self._entries.get(key) is entry:
                entry.users -= 1
                if not entry.users:
                    self._remove(key)


class LogicalRef(Mapping):
    """Request ownership of immutable shards, independent of physical read leases."""

    def __init__(self, client, shards, keys):
        self._client = client
        self._shards = shards
        self._keys = keys
        self._drop_manifest = None
        self._lock = threading.Lock()

    def __getitem__(self, role):
        return self._shards[role]

    def __iter__(self):
        return iter(self._shards)

    def __len__(self):
        return len(self._shards)

    def release(self):
        with self._lock:
            if self._keys:
                if self._drop_manifest is not None:
                    self._drop_manifest()
                    self._drop_manifest = None
                try:
                    self._keys = self._client.decrease_refs(self._keys)
                except Exception as exc:
                    raise IncompleteRelease(self) from exc
                if self._keys:
                    raise IncompleteRelease(self)
                self._shards = {}

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.release()


class _ResolvedPages(Mapping):
    """Read-only page metadata for one admission. Each retain acquires an independent logical reference."""

    def __init__(self, store, page_keys):
        self._store = store
        self._epoch = store._cached_read_epoch
        live = store._live_manifests
        if live is None:
            self._pages = MappingProxyType({
                key: None if refs is None else MappingProxyType(refs)
                for key, refs in store._resolve_unique(page_keys).items()
            })
        else:
            self._revision, hits = live.lookup(page_keys)
            self._sizes = {}
            pages = store._resolve_unique(page_keys, hits=hits, sizes=self._sizes)
            self._pages = MappingProxyType({
                key: refs if refs is None or key in hits else MappingProxyType(refs)
                for key, refs in pages.items()
            })

    def __getitem__(self, key):
        return self._pages[key]

    def __iter__(self):
        return iter(self._pages)

    def __len__(self):
        return len(self._pages)

    def _admission_pages(self, page_keys):
        pages = {key: self._pages[key] for key in self._store._page_keys(page_keys)}
        for key, shards in pages.items():
            if shards is None or self._epoch != self._store._cached_read_epoch:
                raise PrefixUnavailableError(key)
        return pages

    def _retain_batch(self, pages, dependencies, holds):
        if not pages:
            return {}
        store = self._store
        keys = tuple(pages)
        live = store._live_manifests
        if live is not None:
            revision = live.revision()
            if revision != self._revision:
                for key, fresh in zip(keys, store.resolve(keys), strict=True):
                    if fresh != pages[key]:
                        raise PrefixUnavailableError(key)
        check = dependencies + [store._key("manifest", key) for key in keys]
        drops = {}
        try:
            for start in range(0, len(dependencies), _NATIVE_GET_LIMIT):
                group = dependencies[start:start + _NATIVE_GET_LIMIT]
                holds.enter_context(store._hold_keys(keys[0], {}, group))
            store._validate_retained(keys[0], check)
            if self._epoch != store._cached_read_epoch:
                raise PrefixUnavailableError(keys[0])
            if live is not None:
                for key, shards in pages.items():
                    drop = live.attach(key, shards, self._sizes[key], revision)
                    if drop is not None:
                        drops[key] = holds.callback(drop)
        except BaseException:
            if live is not None:
                live.invalidate(keys)
            raise
        if store._profile:
            store._profile.add(retain_snapshot_calls=len(keys), retain_groups=1,
                               retain_group_keys=len(dependencies))
        return drops

    @contextmanager
    def retain_group(self, page_keys):
        """Hold one verified set of immutable pages until a common request boundary."""
        pages = self._admission_pages(page_keys)
        dependencies = list(dict.fromkeys(ref.key for shards in pages.values() for ref in shards.values()))
        with ExitStack() as holds:
            self._retain_batch(pages, dependencies, holds)
            yield MappingProxyType(pages)

    def retain_independent(self, page_keys):
        """Acquire in batches and return one separately releasable LogicalRef per distinct page."""
        pages = self._admission_pages(page_keys)
        groups = {key: list(dict.fromkeys(ref.key for ref in shards.values())) for key, shards in pages.items()}
        dependencies = [item for group in groups.values() for item in group]
        result = {}
        with ExitStack() as rollback:
            if len(set(dependencies)) != len(dependencies):
                for key in pages:
                    result[key] = rollback.enter_context(self.retain(key))
            else:
                drops = self._retain_batch(pages, dependencies, rollback)
                for key, shards in pages.items():
                    held = LogicalRef(self._store._reader, shards, groups[key])
                    held._drop_manifest = drops.get(key)
                    result[key] = held
            rollback.pop_all()
        return result

    def retain(self, page_key):
        if self._epoch != self._store._cached_read_epoch:
            raise PrefixUnavailableError(page_key)
        store = self._store
        live = store._live_manifests
        if live is not None:
            revision = live.revision()
        if store._profile:
            store._profile.add(retain_snapshot_calls=1)
        shards = self._pages[page_key]
        if live is None or shards is None:
            return store._retain_shards(page_key, shards, check_manifest=True)
        if revision != self._revision and store.resolve([page_key])[0] != shards:
            raise PrefixUnavailableError(page_key)
        try:
            held = store._retain_shards(page_key, shards, check_manifest=True)
        except BaseException:
            live.invalidate([page_key])
            raise
        try:
            if self._epoch != store._cached_read_epoch:
                raise PrefixUnavailableError(page_key)
            held._drop_manifest = live.attach(page_key, shards, self._sizes[page_key], revision)
            return held
        except BaseException:
            held.release()
            raise


class _CandidateJournal:
    def __init__(self, directory, scope, writer):
        self.directory = Path(directory).absolute()
        created_parents = []
        parent = self.directory
        while not parent.exists():
            parent = parent.parent
            created_parents.append(parent)
        self.directory.mkdir(mode=0o700, exist_ok=True, parents=True)
        info = self.directory.lstat()
        if not stat.S_ISDIR(info.st_mode) or info.st_uid != os.geteuid() or info.st_mode & 0o077:
            raise ValueError("candidate journal requires an owner-only directory")
        for parent in reversed(created_parents):
            self._sync(parent)
        self.domain = _digest(_encode([scope, getattr(writer, "_tenant", ""), getattr(writer, "_endpoint", None)]))

    def path(self, attempt_id):
        return self.directory / f"{self.domain}.{attempt_id}.candidate.json"

    @staticmethod
    def _sync(path):
        directory = os.open(path, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        try:
            os.fsync(directory)
        finally:
            os.close(directory)

    def save(self, candidate):
        path = self.path(candidate.attempt_id)
        record = {"domain": self.domain, "page": candidate.page_key, "attempt": candidate.attempt_id,
                  "roles": sorted(candidate.roles)}
        fd, tmp = tempfile.mkstemp(prefix=".pending-", dir=self.directory)
        try:
            with os.fdopen(fd, "wb") as out:
                out.write(_encode(record))
                out.flush()
                os.fsync(out.fileno())
            os.link(tmp, path)
            self._sync(self.directory)
        finally:
            os.unlink(tmp)

    def remove(self, attempt_id):
        self.path(attempt_id).unlink(missing_ok=True)
        self._sync(self.directory)

    def read(self, path):
        path = Path(path)
        path = self.directory / path if path.parent == Path(".") else path.absolute()
        if path.parent != self.directory or not path.name.startswith(self.domain + "."):
            raise ValueError("candidate journal belongs to another store or directory")
        try:
            fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
        except FileNotFoundError:
            return None
        with os.fdopen(fd, "rb") as src:
            info = os.fstat(src.fileno())
            if not stat.S_ISREG(info.st_mode) or info.st_uid != os.geteuid() or info.st_mode & 0o077:
                raise ValueError("invalid candidate journal file")
            record = json.load(src)
        attempt = uuid.UUID(hex=record["attempt"]).hex
        if record["domain"] != self.domain or self.path(attempt) != path:
            raise ValueError("misaddressed candidate journal")
        return record


class PrefixCandidate:
    """Single-producer staging for a shared prefix. Only a complete manifest becomes visible."""

    def __init__(self, store, page_key, attempt_id, roles):
        self.store = store
        self.page_key = page_key
        if isinstance(roles, (str, bytes)):
            raise TypeError("supply a collection of candidate roles")
        self.roles = frozenset(roles) if roles is not None else None
        if self.roles is not None and (not self.roles or any(not isinstance(r, str) or not r for r in self.roles)):
            raise ValueError("expected nonempty role names")
        self.attempt_id = uuid.uuid4().hex if attempt_id is None else uuid.UUID(hex=attempt_id).hex
        self.publish_op_id = "prefix-manifest/" + page_key
        identifier = f"{_identifier(page_key)}/{self.attempt_id}"
        self._prefix = f"prefix-shard/{identifier}/"
        self._staging_key = store._key("candidate", identifier)
        self._registered = None
        self._journaled = False
        self._closing = False
        self._ops = {}
        self._proposal = None
        self._winner = {}
        self._confirmed = False
        self._closed = False
        self.matches = False

    def _start(self):
        if self._closing or self._proposal is not None:
            raise ValueError("prefix candidate is sealed")
        if self.store._journal is not None and not self._journaled:
            if self.roles is None:
                raise ValueError("record all candidate roles before staging to a journal")
            self.store._journal.save(self)
            self._journaled = True

    def shard_id(self, role):
        if self.roles is not None and role not in self.roles:
            raise ValueError("unknown prefix candidate role")
        self._start()
        op_id = self._prefix + _identifier(role)
        self._ops[op_id] = role
        if self._registered is not True:
            self._registered = False
            _logger.debug("Staging HiSparse prefix %s attempt %s", self.page_key, self.attempt_id)
            self.store._checked_record(self._staging_key, {"page": self.page_key})
            self._registered = True
        return op_id

    def _confirm(self, record):
        self._winner = self.store._manifest_refs(record)
        self.store._checked_record(self.store._key("intent", self.publish_op_id), record)
        self.store._checked_record(self.store._key("receipt", self.publish_op_id), record)
        self._confirmed = True

    def publish(self, shards, *, required_roles):
        if self.roles is not None and self.roles != set(shards):
            raise ValueError("candidate shards do not match the declared role set")
        self._start()
        self._proposal = self.store._prepare_manifest(self.page_key, shards, required_roles, self._ops)
        self._confirm(self.store._select_manifest(self._proposal))
        if self._winner.keys() != shards.keys():
            raise ValueError("published manifest has incompatible shard roles")
        self.matches = _equal_content(self._winner, shards)
        return dict(self._winner)

    def close(self):
        if self._closed:
            return
        self._closing = True
        try:
            # Repeat the exact NX after a lost reply, before deleting anything it could reference.
            if self._proposal is not None and not self._confirmed:
                self._confirm(self.store._select_manifest(self._proposal))
            for ref in self._winner.values():
                self._ops.pop(ref.op_id, None)
            for op_id in tuple(self._ops):
                intent = self.store._key("intent", op_id)
                record, = self.store._owner_records(intent)
                if record is not None:
                    ref = ObjectRef.from_dict(record["ref"])
                    self.store._check_ref(ref)
                    if record["type"] != "object" or ref.op_id != op_id:
                        raise ValueError("misaddressed candidate shard intent")
                    self.store._delete_existing([ref.key, self.store._key("receipt", op_id)])
                    self.store._delete_existing([intent])
                del self._ops[op_id]
            if self._registered is not None:
                self.store._delete_existing([self._staging_key])
            if self._journaled:
                self.store._journal.remove(self.attempt_id)
        except Exception as exc:
            raise IncompletePublication(self) from exc
        self._closed = True

    def __enter__(self):
        return self

    def __exit__(self, kind, error, _traceback):
        if kind is not None and self._proposal is None and self._ops:
            try:
                receipts = self.store._owner_records(*(self.store._key("receipt", op) for op in self._ops))
                pending = any(receipt is None for receipt in receipts)
            except Exception:
                pending = True
            if pending:
                # A timed-out shard RPC can arrive after a successful existence check and deletion.
                self._closing = True
                _logger.warning("Drain and reconcile HiSparse prefix candidate %s attempt %s: %s",
                                self.page_key, self.attempt_id, type(error).__name__)
                return
        self.close()


class _WorkerReads:
    """One native client's pin inventory, shared across its private scopes."""

    def __init__(self, client, limits):
        if not isinstance(limits, dict) or set(limits) - {"max_entries", "max_bytes", "preauthorize"}:
            raise ValueError("expected worker_read bounds max_entries and max_bytes")
        self.preauthorize = limits.get("preauthorize", False)
        if type(self.preauthorize) is not bool:
            raise TypeError("preauthorize must be a bool")
        if self.preauthorize and not callable(getattr(client, "prepare_worker_intervals", None)):
            raise RuntimeError("Worker READ preauthorization unavailable")
        self._entries = limits.get("max_entries", 4096)
        self._budget = limits.get("max_bytes", 256 << 20)
        if any(type(n) is not int or n <= 0 for n in (self._entries, self._budget)):
            raise ValueError("worker_read bounds must be positive integers")
        if not callable(getattr(client, "supports_worker_read", None)) or client.supports_worker_read() is not True:
            raise RuntimeError("Worker READ requires a compatible DataSystem SDK")
        self._client = client
        self._lock = threading.Lock()
        self._retire_lock = threading.Lock()
        self._sizes = OrderedDict()
        self._active = Counter()
        self._retiring = set()
        self._bytes = 0
        self._stats = Counter()

    def snapshot(self):
        with self._lock:
            return dict(self._stats, live_keys=len(self._sizes), live_bytes=self._bytes,
                        retiring=len(self._retiring), inflight=sum(self._active.values()))

    def batches(self, items, *, full):
        limit = min(self._budget, _PACKED_BYTES) if full else self._budget
        entries = min(self._entries, _NATIVE_GET_LIMIT)
        start = used = 0
        for i, item in enumerate(items):
            size = item.size if full else item.ref.size
            if size > limit:
                raise BufferError("worker READ object exceeds pin or transfer limit")
            if i - start == entries or used + size > limit:
                yield items[start:i]
                start, used = i, 0
            used += size
        if start < len(items):
            yield items[start:] if start else items

    def prepare(self, refs):
        sizes = {}
        with self._lock:
            free = self._budget - self._bytes
            count = self._entries - len(self._sizes)
            for ref in refs:
                if not count or not free:
                    break
                if ref.key in self._sizes or ref.key in sizes or ref.size > free:
                    continue
                if ".m.data3." not in ref.key and ".m.data2." not in ref.key:
                    raise ValueError("worker READ requires indexed or exact objects")
                sizes[ref.key] = ref.size
                count -= 1
                free -= ref.size
            if not sizes:
                return 0
            self._track(sizes, self._budget - free - self._bytes, len(sizes))
            self._stats.update(prepare_batches=1)
        start = perf_counter_ns()
        try:
            self._client.prepare_worker_intervals(list(sizes))
            with self._lock:
                self._stats.update(prepared_keys=len(sizes), prepare_ns=perf_counter_ns() - start)
            return len(sizes)
        finally:
            self._finish(sizes)

    def _track(self, sizes, growth, added):
        for key, size in sizes.items():
            self._sizes[key] = size
            self._sizes.move_to_end(key)
            self._active[key] += 1
        self._bytes += growth
        self._stats.update(first_touches=added)
        self._stats["peak_bytes"] = max(self._stats["peak_bytes"], self._bytes)

    def _finish(self, sizes):
        with self._lock:
            for key in sizes:
                self._active[key] -= 1
                if not self._active[key]:
                    del self._active[key]

    def _reserve(self, sizes):
        with self._lock:
            if self._retiring.intersection(sizes):
                raise RuntimeError("worker key pending retirement")
            new = [k for k in sizes if k not in self._sizes]
            growth = sum(sizes[k] for k in new)
            missing = len(self._sizes) + len(new) - self._entries
            excess = self._bytes + growth - self._budget
            if missing > 0 or excess > 0:
                victims = []
                for key, size in self._sizes.items():
                    if key in sizes or key in self._active or key in self._retiring:
                        continue
                    victims.append(key)
                    missing -= 1
                    excess -= size
                    if missing <= 0 and excess <= 0:
                        return victims
                raise BufferError("worker READ pin budget exhausted")
            self._track(sizes, growth, len(new))
            self._stats.update(calls=1, keys=len(sizes))
            return None

    def read(self, refs, requests):
        sizes = {ref.key: ref.size for ref in refs}
        if any(".m.data3." not in k and ".m.data2." not in k for k in sizes):
            raise ValueError("worker READ only accepts volatile indexed or exact objects")
        victims = self._reserve(sizes)
        if victims:
            with self._retire_lock:
                victims = self._reserve(sizes)
                if victims:
                    self._release(victims, evict=True)
                    if self._reserve(sizes):
                        raise BufferError("worker READ pin capacity changed during eviction")
        try:
            buffers = self._client.read_worker_intervals(requests)
            if getattr(buffers, "worker_read", None) is not True or len(buffers) != len(requests):
                raise RuntimeError("missing worker READ confirmation")
            with self._lock:
                self._stats.update(confirmed=1, ranges=len(requests), data_bytes=sum(r[2] for r in requests))
            return buffers
        finally:
            self._finish(sizes)

    def release(self, keys=None):
        with self._retire_lock:
            self._release(keys, evict=False)

    def _release(self, keys, *, evict):
        with self._lock:
            selected = list(self._sizes) if keys is None else [k for k in dict.fromkeys(keys) if k in self._sizes]
            if not selected:
                return
            if self._active.keys() & set(selected):
                raise RuntimeError("worker READ still in flight")
            self._retiring.update(selected)
        self._client.release_worker_intervals(selected)
        with self._lock:
            for key in selected:
                self._bytes -= self._sizes.pop(key)
            self._retiring.difference_update(selected)
            self._stats.update(releases=1, released_keys=len(selected), evictions=len(selected) if evict else 0)


class HiSparseStore:
    """One fixed write owner and one local reader, using the same authenticated tenant."""

    def __init__(self, client, window_bytes, *, owner_client=None, namespace="hisparse", durable=False, profile=False,
                 candidate_journal_dir=None, rh2d_mode="staged", device_read_provider=None, host_cache_provider=None,
                 expected_owner_id=None, sparse_chunk_bytes=None, sparse_index_max_bps=None, live_manifest_bytes=None,
                 packed_intervals=None, integrity_mode=None, integrity_sample_bps=None, worker_read=None):
        if integrity_mode is None:
            integrity_mode = os.getenv("HISPARSE_INTEGRITY_MODE", "strict")
        mode = {"0": "strict", "1": "standard", "2": "sample"}.get(integrity_mode, integrity_mode)
        if mode not in ("strict", "standard", "sample"):
            raise ValueError("expected integrity_mode strict, standard or sample")
        if integrity_sample_bps is None:
            integrity_sample_bps = int(os.getenv("HISPARSE_INTEGRITY_SAMPLE_BPS", "100"))
        if type(integrity_sample_bps) is not int or not 1 <= integrity_sample_bps <= 10000:
            raise ValueError("integrity_sample_bps must be in [1, 10000]")
        self.integrity_mode = mode
        self.integrity_sample_bps = integrity_sample_bps
        if sparse_chunk_bytes is None:
            sparse_chunk_bytes = int(os.getenv("HISPARSE_SPARSE_CHUNK_BYTES", "0"))
        if type(sparse_chunk_bytes) is not int or not 0 <= sparse_chunk_bytes <= _MAX_CHUNK_BYTES:
            raise ValueError("sparse_chunk_bytes must be an integer in [0, 2**63 - 1]")
        if sparse_index_max_bps is None:
            sparse_index_max_bps = int(os.getenv("HISPARSE_CHUNK_INDEX_MAX_BPS", "0"))
        if type(sparse_index_max_bps) is not int or not 0 <= sparse_index_max_bps <= 10000:
            raise ValueError("sparse_index_max_bps must be an integer in [0, 10000]")
        if mode != "strict" and (durable or sparse_chunk_bytes or sparse_index_max_bps):
            raise ValueError("standard/sample require volatile memory without a chunk index or index budget")
        self.sparse_chunk_bytes = sparse_chunk_bytes
        self.sparse_index_max_bps = sparse_index_max_bps
        if worker_read is not None:
            if (durable or rh2d_mode != "staged" or device_read_provider is not None or host_cache_provider is not None
                    or packed_intervals is False or (mode == "strict" and not sparse_chunk_bytes)):
                raise ValueError("worker_read requires staged volatile packed data2/data3 without an external provider")
            packed_intervals = True
        self._reader = _interval_reader(client, packed_intervals, durable)
        self._worker_reads = None if worker_read is None else _WorkerReads(self._reader, worker_read)
        reorder = os.getenv("HISPARSE_PACKED_REORDER", "1")
        if reorder not in ("0", "1"):
            raise ValueError("HISPARSE_PACKED_REORDER must be 0 or 1")
        self._packed_reorder = reorder == "1"
        self._packed_singletons = (self._worker_reads is not None
                                   or getattr(self._reader, "packed_singletons", False) is True)
        self._ds_packed = self.packed_intervals and callable(getattr(type(self._reader), "set_packed_intervals", None))
        if self._ds_packed and mode != "strict":
            supports = getattr(self._reader, "supports_exact_packed_intervals", None)
            if not callable(supports) or supports() is not True:
                raise NotImplementedError("data3 requires an exact-capable packed reader")
        self._writer = client if owner_client is None else owner_client
        if expected_owner_id is not None and (not isinstance(expected_owner_id, str) or not expected_owner_id.strip()):
            raise ValueError("expected_owner_id must be a nonempty directory worker ID")
        self._expected_owner_id = expected_owner_id
        if rh2d_mode not in ("staged", "auto", "required"):
            raise ValueError("rh2d_mode must be staged, auto or required")
        if device_read_provider is not None and not callable(
                getattr(device_read_provider, "acquire_verified_device_read", None)):
            raise TypeError("device_read_provider must support acquire_verified_device_read")
        if host_cache_provider is not None and not callable(getattr(host_cache_provider, "register_host_cache", None)):
            raise TypeError("host_cache_provider must support register_host_cache")
        self._host_cache_provider = host_cache_provider
        self.rh2d_mode = rh2d_mode
        self._device_read_provider = device_read_provider
        self._window = _Window(window_bytes)
        self._profile = _Profile() if profile else None
        self._scope_write_profile = None
        if live_manifest_bytes is None:
            live_manifest_bytes = int(os.getenv("HISPARSE_LIVE_MANIFEST_BYTES", "0"))
        if type(live_manifest_bytes) is not int or not 0 <= live_manifest_bytes <= (1 << 63) - 1:
            raise ValueError("live_manifest_bytes must be an integer in [0, 2**63 - 1]")
        self._live_manifests = _LiveManifests(live_manifest_bytes, self._profile) if live_manifest_bytes else None
        self._reads = _ReadPool(self._window, self._profile)
        self._device_gather_fault = threading.Event()
        self._cached_read_epoch = 0
        if type(durable) is not bool:
            raise TypeError("durable must be bool")
        self.durable = durable
        self._native_nx_batch = os.getenv("HISPARSE_NATIVE_NX_BATCH") == "1"
        self._seal_multi_publish = os.getenv("HISPARSE_SEAL_MULTI_PUBLISH") == "1"
        reuse = mode == "standard" and expected_owner_id is not None and os.getenv("HISPARSE_PD_REUSE_COMMIT") == "1"
        self._pd_reuse_pid = os.getpid() if reuse else None
        self._private_data_receipts = not durable and os.getenv("HISPARSE_PRIVATE_DATA_RECEIPT") == "1"
        self._data_receipt = False
        self._claim_registry = None
        self._scope = "hs1." + _identifier(namespace) + (".p" if durable else ".m")
        self._journal = (_CandidateJournal(candidate_journal_dir, self._scope, self._writer)
                         if candidate_journal_dir is not None else None)

    @property
    def window_bytes(self):
        return self._window.limit

    @property
    def window_used(self):
        with self._window.lock:
            return self._window.used

    @property
    def peak_window_bytes(self):
        with self._window.lock:
            return self._window.peak

    @property
    def worker_read_enabled(self):
        return self._worker_reads is not None

    def worker_read_stats(self):
        """Client inventory only. Physical pin hits and completed DMA belong to worker telemetry."""
        return self._worker_reads.snapshot() if self._worker_reads is not None else {}

    @property
    def worker_preauthorize(self):
        return self._worker_reads is not None and self._worker_reads.preauthorize

    def _worker_refs(self, refs):
        for ref in refs:
            self._check_ref(ref)
            yield ref

    def prepare_worker_reads(self, refs):
        """Pin an admission subset within the free budget, without transferring KV or evicting live grants."""
        if not self.worker_preauthorize:
            raise RuntimeError("Worker READ preauthorization not enabled")
        return self._worker_reads.prepare(self._worker_refs(refs))

    def release_worker_reads(self, refs=None):
        """Retire selected physical pins, or the full session after draining all shared scopes."""
        if self._worker_reads is not None:
            keys = None if refs is None else [ref.key for ref in self._worker_refs(refs)]
            self._worker_reads.release(keys)

    def profile_snapshot(self):
        snapshot = self._profile.snapshot() if self._profile is not None else {}
        if self._worker_reads is not None:
            snapshot.update({"worker_read_" + k: n for k, n in self.worker_read_stats().items()})
        return snapshot

    def register_host_cache(self, slab):
        """Register an exclusively owned host allocation. Close the returned handle after all consumers drain."""
        provider = self._host_cache_provider if self._host_cache_provider is not None else self._reader
        if not callable(getattr(provider, "register_host_cache", None)):
            raise NotImplementedError("registered host cache fills are unavailable for this session")
        return _RegisteredHostCache(provider, slab, self._window)

    def read_into_host_cache(self, ref, registration, offset):
        """Fill one exclusive slot and verify the visible immutable bytes before they can feed H2D."""
        if not isinstance(registration, _RegisteredHostCache) or registration._window is not self._window:
            raise ValueError("host cache registration belongs to another session")
        return registration._fill(self, ref, offset)

    def cached_read_version(self, ref):
        return self._cached_read_epoch

    def acquire_cached_read_guard(self, ref):
        """Validate the scope before reusing previously verified immutable bytes."""
        self._check_ref(ref)
        return _PUBLIC_READ_GUARD

    def _key(self, kind, identifier):
        return self._scope + "." + kind + "." + _identifier(identifier)

    def _checked_record(self, key, record):
        self._checked_bytes(key, _encode(record))

    def _checked_bytes(self, key, data):
        self._writer.set_immutable(key, data, durable=self.durable)
        actual = self._writer.get([key])[0]
        if actual is None:
            raise RuntimeError("immutable record disappeared after write")
        if actual != data:
            raise CommitConflict(f"immutable record conflict: {key}")

    def _data_key(self, op_id, digest, size):
        return f"{self._key('data', op_id)}.{size}.{digest}"

    def _payload_ref(self, op_id, data):
        size, digest = data.nbytes, _digest(data)
        if self.integrity_mode != "strict":
            key = f"{self._key('data3', op_id)}.{size}.{digest}"
            return ObjectRef(key, size, digest, False, op_id)
        chunk = self.sparse_chunk_bytes
        limit = _MAX_CHUNKS
        if chunk and self.sparse_index_max_bps:
            # Each complete quartet in the Base64 budget carries at most three digest bytes.
            quartets = size * self.sparse_index_max_bps // (10000 * 4)
            limit = min(limit, quartets * 3 // _DIGEST_BYTES)
        if not chunk or size <= chunk or limit < 2:
            return ObjectRef(self._data_key(op_id, digest, size), size, digest, self.durable, op_id)
        chunk <<= ((size - 1) // (chunk * limit)).bit_length()
        table = b"".join(hashlib.sha256(data[i:i + chunk]).digest() for i in range(0, size, chunk))
        binding = _chunk_identity(size, digest, chunk, table)
        key = f"{self._key('data2', op_id)}.{size}.{binding}"
        return ObjectRef(key, size, digest, self.durable, op_id, chunk, table)

    def _check_ref(self, ref):
        if (type(ref) is not ObjectRef or not isinstance(ref.key, str) or type(ref.size) is not int or ref.size <= 0
                or type(ref.durable) is not bool or not isinstance(ref.digest, str)
                or not _DIGEST.fullmatch(ref.digest)):
            raise ValueError("invalid HiSparse object reference")
        if ref.chunk_bytes:
            key = f"{self._key('data2', ref.op_id)}.{ref.size}.{ref._binding}"
        elif not self.durable and ".m.data3." in ref.key:
            key = f"{self._key('data3', ref.op_id)}.{ref.size}.{ref.digest}"
        else:
            key = self._data_key(ref.op_id, ref.digest, ref.size)
        if ref.durable != self.durable or key != ref.key:
            raise ValueError("object reference outside store scope or confirmation policy")

    def _present(self, client, keys):
        if self.durable:
            return [size > 0 for size in client.query_object_sizes(keys)]
        return client.exist(keys)

    def _read_records(self, keys, *, sizes=None, samples=None):
        if not keys:
            return []
        unique = list(dict.fromkeys(keys))
        records = {}
        for start in range(0, len(unique), 1000):
            chunk = unique[start:start + 1000]
            present = self._present(self._reader, chunk)
            if len(present) != len(chunk):
                raise RuntimeError("incomplete directory response")
            hits = [key for key, ok in zip(chunk, present) if ok]
            if samples is not None:
                samples["resolve_manifest_fetch_calls"] += 1
                samples["resolve_manifest_fetch_keys"] += len(chunk)
                samples["resolve_manifest_get_calls"] += int(bool(hits))
                samples["resolve_manifest_get_keys"] += len(hits)
            if hits:
                values = self._reader.get(hits)
                if len(values) != len(hits):
                    raise RuntimeError("incomplete object response")
                for key, value in zip(hits, values):
                    if value is None:
                        raise RuntimeError("object disappeared during resolution")
                    records[key] = json.loads(value)
                    if sizes is not None:
                        sizes[key] = len(value)
        return [records.get(key) for key in keys]

    def _delete_existing(self, keys):
        if not keys:
            return
        present = self._present(self._writer, keys)
        if len(present) != len(keys):
            raise RuntimeError("incomplete cleanup lookup")
        found = [key for key, ok in zip(keys, present) if ok]
        self._delete_known(found)

    def _delete_known(self, keys):
        if self._worker_reads is not None:
            self._worker_reads.release(keys)
        if keys and self._writer.delete(keys):
            raise RuntimeError("partial object cleanup")

    def purge_offline(self, op_ids):
        """Delete an entire quiesced namespace given its complete writer operation inventory."""
        if isinstance(op_ids, (str, bytes)):
            raise TypeError("supply a collection of operation IDs")
        ops = list(dict.fromkeys(op_ids))
        self._cached_read_epoch += 1
        if self._live_manifests is not None:
            self._live_manifests.invalidate()
        for kind in ("manifest", "object"):
            for start in range(0, len(ops), 1000):
                batch = ops[start:start + 1000]
                intents = [self._key("intent", op_id) for op_id in batch]
                records = self._read_records(intents)
                payloads, completed = {}, []
                for op_id, intent, record in zip(batch, intents, records, strict=True):
                    if record is None:
                        continue
                    if record["type"] not in ("manifest", "object"):
                        raise ValueError("unknown cleanup intent")
                    if record["type"] != kind:
                        continue
                    if kind == "manifest":
                        target = self._key("manifest", record["page"])
                    else:
                        ref = ObjectRef.from_dict(record["ref"])
                        self._check_ref(ref)
                        if ref.op_id != op_id:
                            raise ValueError("misaddressed cleanup intent")
                        target = ref.key
                    payloads.update(dict.fromkeys(self._payload_keys(op_id, target)))
                    completed.append(intent)
                keys = list(payloads)
                for pos in range(0, len(keys), 1000):
                    self._delete_existing(keys[pos:pos + 1000])
                if completed:
                    self._delete_existing(completed)

    def begin_write(self, op_id, size):
        _identifier(op_id)
        self._window.reserve(size)
        try:
            return WriteLease(self, op_id, size)
        except BaseException:
            self._window.release(size)
            raise

    def _payload_keys(self, op_id, target):
        return [target] if self._data_receipt else [target, self._key("receipt", op_id)]

    def _verify_memory_commit(self, refs, samples=None):
        # NX can report an existing key as a successful put. Validate before publishing its receipt.
        read = getattr(self._writer, "get_commit_buffers", None) or self._writer.get_read_only_buffers
        start = perf_counter_ns() if self._profile else 0
        calls = done = 0
        budget = min(self.window_bytes, _PACKED_BYTES)
        while done < len(refs):
            end, size = done, 0
            while end < min(done + _NATIVE_GET_LIMIT, len(refs)):
                length = refs[end].size
                if end > done and size + length > budget:
                    break
                size += length
                end += 1
            chunk = refs[done:end]
            calls += 1
            done = end
            buffers = read([ref.key for ref in chunk])
            if len(buffers) != len(chunk):
                raise CommitConflict("incomplete memory write confirmation")
            for ref, buffer in zip(chunk, buffers):
                if buffer is None:
                    raise CommitConflict("missing immutable memory payload")
                with buffer.immutable_data().cast("B") as view:
                    if view.nbytes != ref.size or _digest(view) != ref.digest:
                        raise CommitConflict("immutable memory payload conflict")
            del buffer, buffers
        if self._profile:
            sample = dict(write_confirm_calls=calls, write_confirm_bytes=sum(ref.size for ref in refs),
                          write_confirm_ns=perf_counter_ns() - start)
            if samples is not None:
                samples.update(sample)
            else:
                self._profile.add(**sample)
                if self._scope_write_profile is not None:
                    self._scope_write_profile.add(**sample)

    def _commit_bytes(self, op_id, data):
        if self._profile or self.integrity_mode != "strict":
            return self._commit_group([(self, op_id, data)], None, batch=False)[0]
        ref = self._payload_ref(op_id, data)
        record = _encode({"type": "object", "ref": ref.to_dict()})
        self._checked_bytes(self._key("intent", op_id), record)
        self._writer.set_immutable(ref.key, data, durable=self.durable)
        if not self._data_receipt:
            self._checked_bytes(self._key("receipt", op_id), record)
        return ref

    def commit(self, write):
        if write.store is not self:
            raise ValueError("write lease belongs to another session")
        with write._lock:
            if write._state == "committed":
                return write._receipt
            if write._state != "open":
                raise ValueError("write lease has been aborted")
            write._receipt = self._commit_bytes(write.op_id, write.view)
            write._finish("committed")
            return write._receipt

    def abort(self, write):
        """Drain device work first. An uncertain remote commit is still queryable."""
        if write.store is not self:
            raise ValueError("write lease belongs to another session")
        with write._lock:
            if write._state == "open":
                write._finish("aborted")
            return write._receipt

    def put(self, op_id, data):
        view = memoryview(data).cast("B")
        self._window.reserve(view.nbytes)
        try:
            stable = view if isinstance(view.obj, bytes) else memoryview(bytes(view))
            return self._commit_bytes(op_id, stable)
        finally:
            self._window.release(view.nbytes)

    @staticmethod
    def _timed_set(ticket, write, args, durable):
        ticket.append(perf_counter_ns())
        try:
            write(*args, durable=durable)
        finally:
            ticket.append(perf_counter_ns())

    def _write_group(self, entries, executor, stage, samples, *, sealed=False):
        many = len(entries) > 1
        group = many and sealed and self._seal_multi_publish
        requested = many and self._native_nx_batch
        native = requested and getattr(self._writer, "supports_immutable_batch", False) is True
        if group or native:
            write = self._writer.set_immutable_group if group else self._writer.set_immutable_batch
            if sealed and stage == "data" and callable(getattr(type(self._writer), "_set_immutable_values", None)):
                write = partial(self._writer._set_immutable_values, group=group, frozen=True)
            # Keep owner RPCs overlapped when the caller supplies a publication pool.
            chunk = len(entries) if group or executor is None else min(4, max(1, len(entries) // 2))
            tasks = ((entries[i:i + chunk],) for i in range(0, len(entries), chunk))
        else:
            write = self._writer.set_immutable
            tasks = entries
        profile = samples is not None
        if profile:
            prefix = "write_" + stage
            tickets = []
            calls = keys = 0
            start = perf_counter_ns()
        parallel = many and not group and executor is not None
        try:
            if parallel:
                # Drain every submitted operation before releasing its source window.
                with ExitStack() as drain:
                    for args in tasks:
                        if profile:
                            ticket = [perf_counter_ns()]
                            future = executor.submit(self._timed_set, ticket, write, args, self.durable)
                            tickets.append(ticket)
                            calls += 1
                            keys += len(args[0]) if native else 1
                        else:
                            future = executor.submit(write, *args, durable=self.durable)
                        drain.callback(future.result)
            else:
                for args in tasks:
                    if profile:
                        calls += 1
                        keys += len(args[0]) if group or native else 1
                    write(*args, durable=self.durable)
        finally:
            if profile:
                elapsed = perf_counter_ns() - start
                samples[prefix + "_set_ns"] = elapsed
                samples[prefix + "_set_calls"] = calls
                samples[prefix + "_set_keys"] = keys
                if group:
                    samples["write_multi_publish_calls"] += calls
                elif native:
                    samples["write_native_batch_calls"] += calls
                elif requested:
                    samples["write_native_fallback_groups"] += 1
                samples["write_queue_ns"] += sum(t[1] - t[0] for t in tickets if len(t) == 3)
                samples["write_task_ns"] += (sum(t[2] - t[1] for t in tickets if len(t) == 3)
                                             if parallel else elapsed)
        if stage == "data":
            return
        if profile:
            start = perf_counter_ns()
        try:
            values = self._writer.get([key for key, _ in entries])
            if len(values) != len(entries):
                raise RuntimeError("incomplete immutable record read-back")
            for (key, expected), actual in zip(entries, values):
                if actual is None:
                    raise RuntimeError("immutable record disappeared after write")
                if actual != expected:
                    raise CommitConflict(f"immutable record conflict: {key}")
        finally:
            if profile:
                samples[prefix + "_verify_ns"] = perf_counter_ns() - start
                samples[prefix + "_verify_calls"] = 1

    def _record_write_sizes(self, samples, refs, records):
        indexed = payload = raw = encoded = 0
        for ref in refs:
            length = len(ref.chunk_digests)
            if length:
                indexed += 1
                payload += ref.size
                raw += length
                encoded += 4 * ((length + 2) // 3)
        if self._data_receipt:
            samples["write_bound_objects"] = records.count(b"")
            samples["write_bound_bytes"] = sum(ref.size for ref, record in zip(refs, records) if not record)
            samples["write_intent_set_keys"] = len(records) - samples["write_bound_objects"]
        copies = 1 if self._data_receipt else 2
        samples.update(write_indexed_objects=indexed, write_indexed_bytes=payload,
                       write_chunk_count=raw // _DIGEST_BYTES, write_chunk_table_bytes=raw,
                       write_chunk_base64_bytes=encoded, write_record_bytes=copies * sum(map(len, records)))

    def _record_scope_writes(self, entries, refs, records, samples):
        if all(store is self for store, _, _ in entries):
            if self._scope_write_profile is not None:
                self._scope_write_profile.add(**samples)
            return
        # Split shared counters and wall time once. Keep object and byte accounting exact.
        scopes = {}
        for (store, _, _), ref, record in zip(entries, refs, records):
            group_refs, group_records = scopes.setdefault(store, ([], []))
            group_refs.append(ref)
            group_records.append(record)
        end = 0
        for store, (group_refs, group_records) in scopes.items():
            begin = end
            end += len(group_refs)
            if store._scope_write_profile is None:
                continue
            share = {key: value * end // len(refs) - value * begin // len(refs)
                     for key, value in samples.items()}
            store._record_write_sizes(share, group_refs, group_records)
            if "write_confirm_bytes" in samples:
                share["write_confirm_bytes"] = sum(ref.size for ref in group_refs)
            store._scope_write_profile.add(**share)

    def _commit_group(self, entries, executor, *, batch=True, sealed=False, profile_out=None):
        profile = self._profile
        samples = Counter() if profile else None
        start = perf_counter_ns() if profile else 0
        refs = [store._payload_ref(op_id, data) for store, op_id, data in entries]
        hashed = perf_counter_ns() if profile else 0
        records, intents = [], []
        for (store, op_id, _), ref in zip(entries, refs):
            if self._data_receipt and op_id.startswith(_BOUND_PREFIX):
                store._check_bound_write(ref)
                records.append(b"")
            else:
                record = _encode({"type": "object", "ref": ref.to_dict()})
                records.append(record)
                intents.append((store._key("intent", op_id), record))
        if not self._data_receipt:
            receipts = [(s._key("receipt", op_id), record) for (s, op_id, _), record in zip(entries, records)]
        if profile:
            samples["write_checksum_ns"] = hashed - start
            samples["write_metadata_prepare_ns"] = perf_counter_ns() - hashed
        try:
            if intents:
                self._write_group(intents, executor, "intent", samples, sealed=sealed)
            sending = perf_counter_ns() if profile else 0
            payloads = [(ref.key, data) for ref, (_, _, data) in zip(refs, entries)]
            self._write_group(payloads, executor, "data", samples, sealed=sealed)
            if self.integrity_mode != "strict":
                self._verify_memory_commit(refs, samples)
                if self._data_receipt and self._pd_reuse_pid is not None and self._pd_reuse_pid == os.getpid():
                    for (store, op, _), ref in zip(entries, refs):
                        if store._fresh_writer:
                            with store._lock:
                                if store._verified_writes is None:
                                    store._verified_writes = {}
                                store._verified_writes[op] = weakref.ref(ref)
            received = perf_counter_ns() if profile else 0
            if not self._data_receipt:
                self._write_group(receipts, executor, "receipt", samples, sealed=sealed)
        except BaseException:
            if profile:
                profile.add(write_failed_groups=1, **samples)
            raise
        if profile:
            samples["write_metadata_ns"] = (sending - hashed) + (perf_counter_ns() - received)
            samples["write_owner_ns"] = received - sending
            if batch:
                samples.update(write_batch_groups=1,
                               write_batch_verify_calls=int(bool(intents)) + int(not self._data_receipt))
            if self._data_receipt:
                samples["write_data_receipts"] = len(refs)
            self._record_write_sizes(samples, refs, records)
            profile.add(commits=len(refs), committed_bytes=sum(ref.size for ref in refs), **samples)
            self._record_scope_writes(entries, refs, records, samples)
            if profile_out is not None:
                profile_out.update(samples)
        return refs

    def put_batch(self, items, *, executor=None):
        """Commit ordered (op_id, buffer) pairs. Retry the same IDs and bytes after a partial failure.

        Each window-sized group checks all intents before writing data. Receipts are per object.
        An optional caller-owned thread pool overlaps independent owner writes within each stage.
        """
        results, pending = [], {}
        held = 0

        def flush():
            nonlocal held
            if pending:
                entries = [(self, op_id, data) for op_id, data in pending.items()]
                results.extend(self._commit_group(entries, executor))
                pending.clear()
                self._window.release(held)
                held = 0

        try:
            for op_id, data in items:
                _identifier(op_id)
                view = memoryview(data).cast("B")
                if op_id in pending or held + view.nbytes > self.window_bytes:
                    flush()
                try:
                    self._window.reserve(view.nbytes)
                except ReadWindowFull:
                    if not pending:
                        raise
                    flush()
                    self._window.reserve(view.nbytes)
                held += view.nbytes
                pending[op_id] = view if isinstance(view.obj, bytes) else memoryview(bytes(view))
                del view
                if len(pending) >= min(256, _NATIVE_GET_LIMIT) or held == self.window_bytes:
                    flush()
            flush()
            return results
        finally:
            if held:
                self._window.release(held)

    def query_commit(self, op_id):
        """Return a confirmed ref/manifest; None means no confirmation is visible."""
        record, = self._read_records([self._key("receipt", op_id)])
        if record is None:
            return None
        if record["type"] == "object":
            ref = ObjectRef.from_dict(record["ref"])
            self._check_ref(ref)
            return ref
        return self._manifest_refs(record)

    def _manifest_refs(self, record):
        if (record["type"] != "manifest" or not isinstance(record["shards"], dict)
                or not record["shards"] or any(not name for name in record["shards"])):
            raise ValueError("invalid page manifest")
        refs = {name: ObjectRef.from_dict(value) for name, value in record["shards"].items()}
        for ref in refs.values():
            self._check_ref(ref)
        return refs

    def _prepare_manifest(self, page_key, shards, required_roles, staged=None):
        _identifier(page_key)
        if not shards or any(not isinstance(name, str) or not name for name in shards):
            raise ValueError("manifest must contain named required shards")
        if required_roles is not None and set(required_roles) != set(shards):
            raise ValueError("the required shard roles do not match the manifest")
        refs = list(shards.values())
        published = {}
        for ref in refs:
            self._check_ref(ref)
        receipts = self._read_records([self._key("receipt", ref.op_id) for ref in refs])
        for (role, ref), receipt in zip(shards.items(), receipts):
            if receipt != {"type": "object", "ref": ref.to_dict()}:
                raise ValueError("missing matching shard receipt")
            if staged is not None and ref.op_id in staged:
                if staged[ref.op_id] != role:
                    raise ValueError("staged prefix shard role mismatch")
            elif match := _STAGED_ID.fullmatch(ref.op_id):
                attempt = match[1]
                if attempt not in published:
                    marker, = self._owner_records(self._key("candidate", attempt))
                    if marker is None:
                        published[attempt] = None
                    else:
                        origin, = self._owner_records(self._key("manifest", marker["page"]))
                        published[attempt] = set(self._manifest_refs(origin).values()) if origin is not None else set()
                if published[attempt] is not None and ref not in published[attempt]:
                    raise ValueError("cannot reference another producer's staged prefix shard")
        present = self._present(self._writer, [ref.key for ref in refs])
        if len(present) != len(refs) or not all(present):
            raise KeyError("manifest has a missing required shard")
        return {"type": "manifest", "page": page_key,
                "shards": {name: ref.to_dict() for name, ref in shards.items()}}

    def _select_manifest(self, record):
        target = self._key("manifest", record["page"])
        self._writer.set_immutable(target, _encode(record), durable=self.durable,
                                   dependencies={ref["key"] for ref in record["shards"].values()})
        existing = json.loads(self._writer.get([target])[0])
        if existing.get("page") != record["page"]:
            raise ValueError("misaddressed page manifest")
        return existing

    def publish_manifest(self, page_key, shards, *, op_id, required_roles=None):
        record = self._prepare_manifest(page_key, shards, required_roles)
        self._checked_record(self._key("intent", op_id), record)
        existing = self._select_manifest(record)
        current = self._manifest_refs(existing)
        if not _equal_content(current, shards):
            raise CommitConflict(f"page already published with different shards: {page_key}")
        self._checked_record(self._key("receipt", op_id), existing)
        return current

    def prefix_candidate(self, page_key, *, roles=None, attempt_id=None):
        """Stage one independent producer's shards for a first-complete-writer election."""
        return PrefixCandidate(self, page_key, attempt_id, roles)

    def reconcile_candidate_offline(self, page_key, attempt_id, roles):
        """Reconcile one stopped producer after all its submitted service operations have drained."""
        candidate = self.prefix_candidate(page_key, attempt_id=attempt_id, roles=roles)
        marker, existing = self._owner_records(candidate._staging_key, self._key("manifest", page_key))
        if marker is not None and marker != {"page": page_key}:
            raise ValueError("misaddressed prefix candidate")
        if marker:
            candidate._registered = True
            candidate._ops = {candidate._prefix + _identifier(role): role for role in candidate.roles}
        if existing is not None:
            if existing.get("page") != page_key:
                raise ValueError("misaddressed page manifest")
            candidate._confirm(existing)
        candidate.close()

    def reconcile_journal_offline(self, path):
        """Replay one durable local inventory only after its original writer and RPCs have drained."""
        if self._journal is None:
            raise ValueError("configure candidate_journal_dir for offline recovery")
        record = self._journal.read(path)
        if record is not None:
            self.reconcile_candidate_offline(record["page"], record["attempt"], record["roles"])
            self._journal.remove(record["attempt"])

    @staticmethod
    def _page_keys(page_keys):
        if isinstance(page_keys, (str, bytes)):
            raise TypeError("supply a collection of page keys")
        return list(page_keys)

    def _resolve_unique(self, page_keys, *, hits=None, sizes=None):
        profile = self._profile
        start = perf_counter_ns() if profile else 0
        result = dict.fromkeys(page_keys)
        fetch = result
        if hits:
            fetch = [page for page in result if page not in hits]
            for page, entry in hits.items():
                result[page] = entry.shards
                sizes[page] = entry.size
        keys = [self._key("manifest", name) for name in fetch]
        lengths = {} if sizes is not None else None
        samples = (Counter(resolve_manifest_fetch_calls=0, resolve_manifest_fetch_keys=0,
                           resolve_manifest_get_calls=0, resolve_manifest_get_keys=0) if profile else None)
        try:
            records = self._read_records(keys, sizes=lengths, samples=samples)
            for page, key, record in zip(fetch, keys, records):
                if record is not None:
                    if record.get("page") != page:
                        raise ValueError("misaddressed page manifest")
                    result[page] = self._manifest_refs(record)
                    if lengths is not None:
                        sizes[page] = lengths[key]
        except BaseException:
            if self._live_manifests is not None:
                self._live_manifests.invalidate(fetch)
            raise
        if self._live_manifests is not None and fetch:
            self._live_manifests.observe(fetch, result)
        if profile:
            profile.add(resolve_calls=1, resolve_keys=len(page_keys), resolve_unique_keys=len(result),
                        resolve_hits=sum(value is not None for value in result.values()),
                        resolve_manifest_hits=len(hits) if hits else 0, **samples,
                        resolve_ns=perf_counter_ns() - start)
        return result

    def resolve(self, page_keys):
        keys = self._page_keys(page_keys)
        unique = self._resolve_unique(keys)
        if len(unique) == len(keys):
            return list(unique.values())
        return [None if unique[key] is None else unique[key].copy() for key in keys]

    def resolve_snapshot(self, page_keys):
        """Resolve once for this admission, then call snapshot.retain(key) for each page in use."""
        return _ResolvedPages(self, self._page_keys(page_keys))

    def locations(self, refs):
        """Query directory placement without fetching payloads."""
        refs = list(refs)
        for ref in refs:
            self._check_ref(ref)
        return self._locations(refs)

    def _locations(self, refs):
        result = []
        for start in range(0, len(refs), 64):
            batch = refs[start:start + 64]
            locations = self._reader.get_object_locations([r.key for r in batch])
            if len(locations) != len(batch):
                raise RuntimeError("incomplete location response")
            result.extend(locations)
        return result

    def retain(self, page_key):
        """Shared manifests and dependencies use immutable, non-TTL keys."""
        shards, = self.resolve([page_key])
        try:
            return self._retain_shards(page_key, shards, check_manifest=False)
        except BaseException:
            if self._live_manifests is not None and shards is not None:
                self._live_manifests.invalidate([page_key])
            raise

    def _retain_shards(self, page_key, shards, *, check_manifest):
        if shards is None:
            raise PrefixUnavailableError(page_key)
        keys = list(dict.fromkeys(ref.key for ref in shards.values()))
        held = self._hold_keys(page_key, shards, keys)
        try:
            check = keys + [self._key("manifest", page_key)] if check_manifest else keys
            self._validate_retained(page_key, check)
        except BaseException:
            held.release()
            raise
        return held

    def _hold_keys(self, page_key, shards, keys):
        failed = set(self._reader.increase_refs(keys))
        held = LogicalRef(self._reader, shards, [key for key in keys if key not in failed])
        if failed:
            held.release()
            if failed < set(keys):
                raise PrefixUnavailableError(page_key)
            raise RuntimeError("incomplete logical reference acquisition")
        return held

    def _validate_retained(self, page_key, check):
        for start in range(0, len(check), _NATIVE_GET_LIMIT):
            group = check if len(check) <= _NATIVE_GET_LIMIT else check[start:start + _NATIVE_GET_LIMIT]
            if self._profile:
                started = perf_counter_ns()
                try:
                    exists = self._present(self._reader, group)
                finally:
                    self._profile.add(retain_validation_calls=1, retain_validation_keys=len(group),
                                      retain_validation_ns=perf_counter_ns() - started)
            else:
                exists = self._present(self._reader, group)
            if len(exists) != len(group):
                raise RuntimeError("incomplete directory response")
            if not all(exists):
                raise PrefixUnavailableError(page_key)

    @staticmethod
    def _verified_buffer(ref, buffer):
        if buffer is None:
            raise KeyError(ref.key)
        view = buffer.immutable_data().cast("B").toreadonly()
        try:
            if view.nbytes != ref.size or _digest(view) != ref.digest:
                raise ValueError("KV content length or checksum mismatch")
        except BaseException:
            view.release()
            raise
        return buffer, view

    def _get_read_buffers(self, refs):
        if self._worker_reads is not None:
            start = perf_counter_ns() if self._profile else 0
            buffers = self._worker_reads.read(refs, [(ref.key, 0, ref.size) for ref in refs])
            if self._profile:
                self._profile.add(read_native_calls=1, read_native_keys=len(refs), read_native_ns=perf_counter_ns() - start)
            return buffers
        keys = [ref.key for ref in refs]
        if not self._profile:
            return self._reader.get_read_only_buffers(keys)
        start = perf_counter_ns()
        try:
            return self._reader.get_read_only_buffers(keys)
        finally:
            self._profile.add(read_native_calls=1, read_native_keys=len(keys), read_native_ns=perf_counter_ns() - start)

    def _load_read(self, ref):
        profile = self._profile
        buffer, = self._get_read_buffers([ref])
        fetched = perf_counter_ns() if profile else 0
        result = self._verified_buffer(ref, buffer)
        if profile:
            profile.add(materializations=1, materialized_bytes=ref.size, read_verified_bytes=ref.size,
                        read_checksum_ns=perf_counter_ns() - fetched)
        return result

    def _load_read_batch(self, refs, *, stats=None):
        if self._worker_reads is None:
            return self._load_full_batch(refs, stats)
        results = []
        for batch in self._worker_reads.batches(refs, full=True):
            results.extend(self._load_full_batch(batch, stats))
        return results

    def _load_full_batch(self, refs, stats):
        profile = self._profile
        start = perf_counter_ns() if stats is not None else 0
        buffers = self._get_read_buffers(refs)
        fetched = perf_counter_ns() if profile or stats is not None else 0
        if len(buffers) != len(refs):
            raise RuntimeError("incomplete batch read response")
        results = []
        for ref, buffer in zip(refs, buffers):
            try:
                results.append(self._verified_buffer(ref, buffer))
            except Exception as exc:
                results.append(exc.with_traceback(None))
        if stats is not None:
            stats["native_ns"] += fetched - start
            stats["checksum_ns"] += perf_counter_ns() - fetched
            stats["native_calls"] += 1
            stats["native_keys"] += len(refs)
            total = sum(ref.size for ref in refs)
            stats["materialized_bytes"] += total
            stats["verified_bytes"] += total
        if profile:
            sizes = [ref.size for ref, result in zip(refs, results) if not isinstance(result, BaseException)]
            profile.add(materializations=len(sizes), materialized_bytes=sum(sizes), read_verified_bytes=sum(sizes),
                        read_checksum_ns=perf_counter_ns() - fetched, read_batches=1, read_batch_reads=len(refs))
        return results

    def _reserve_reads(self, refs):
        return self._reads.reserve(refs)

    _end_read = None

    def acquire_reads(self, refs):
        """Return independent leases in input order. Failure releases the whole caller batch."""
        return self._acquire_reads(refs, self._load_read_batch)

    def acquire_reads_with_stats(self, refs):
        """Attribute fresh SDK reads to this call, excluding joined reads and concurrent callers."""
        stats = dict(native_calls=0, native_keys=0, materialized_bytes=0, native_ns=0, checksum_ns=0,
                     verified_bytes=0, exact_bytes=0)
        leases = self._acquire_reads(refs, partial(self._load_read_batch, stats=stats))
        return leases, stats

    def supports_read_intervals(self):
        """Advertise native range support independently of the object format."""
        supports = getattr(self._reader, "supports_read_intervals", None)
        return (callable(supports) and supports() is True
                and callable(getattr(self._reader, "read_intervals", None)))

    @property
    def packed_intervals(self):
        return getattr(self._reader, "packed_intervals", False) is True

    def is_sampled(self, ref):
        return (self.integrity_mode == "sample" and ".m.data3." in ref.key
                and int(ref.key.rsplit(".", 3)[1][:16], 16) % 10000 < self.integrity_sample_bps)

    def requires_full_verification(self, ref):
        return not ref.chunk_bytes and (self.integrity_mode == "strict" or ".m.data3." not in ref.key
                                        or self.is_sampled(ref))

    def sparse_read_granularity(self, ref):
        self._check_ref(ref)
        if self.requires_full_verification(ref) or not self.supports_read_intervals():
            return 0
        return ref.chunk_bytes or 1

    def sparse_read_scratch(self, ranges):
        if len(ranges) < 2:
            return 0
        if not self.packed_intervals:
            return sum(n for _, n in ranges)
        if self._ds_packed and (len(ranges) > _PACKED_PER_KEY or sum(n for _, n in ranges) > _PACKED_BYTES):
            return max(size for _, _, size in _packed_fragments(ranges))
        return 0

    def _read_plan(self, ref, ranges, supported, stats):
        requested = _requested_intervals(ref, ranges)
        selected = sum(end - start for start, end in requested)
        stats["sparse_selected_bytes"] += selected
        if selected == ref.size:
            return ref
        chunk = ref.chunk_bytes
        if self.requires_full_verification(ref):
            stats["sparse_sampled_pages" if self.is_sampled(ref) else "sparse_unindexed_pages"] += 1
        elif not supported:
            stats["sparse_backend_missing_pages"] += 1
        else:
            aligned = (_merge_intervals((a // chunk * chunk, min(ref.size, (b + chunk - 1) // chunk * chunk))
                                        for a, b in requested) if chunk else requested)
            intervals = tuple((a, b - a) for a, b in aligned)
            size = sum(n for _, n in intervals)
            if size < ref.size:
                stats["sparse_pages"] += 1
                stats["sparse_ranges"] += len(intervals)
                return _SparsePlan(ref, intervals, size)
            stats["sparse_aligned_full_pages"] += 1
        stats["sparse_fallback_pages"] += 1
        return ref

    def acquire_sparse_reads(self, items):
        """Gather verified byte ranges in source order. Use lease.ranges to address each compact view."""
        return self._acquire_sparse_reads(items, scoped=False)

    def acquire_scoped_sparse_reads(self, items):
        """Read ordered (store, ref, ranges) triples in one staged session, with one lease per item."""
        return self._acquire_sparse_reads(items, scoped=True)

    def _acquire_sparse_reads(self, items, *, scoped):
        scopes = [] if scoped else None
        stats = dict(native_calls=0, native_keys=0, materialized_bytes=0, native_ns=0, checksum_ns=0,
                     verified_bytes=0, exact_bytes=0, sparse_sampled_pages=0, sparse_split_plans=0, sparse_split_bytes=0,
                     sparse_pages=0, sparse_ranges=0, sparse_selected_bytes=0, sparse_fallback_pages=0,
                     sparse_unindexed_pages=0, sparse_backend_missing_pages=0, sparse_aligned_full_pages=0,
                     sparse_copy_bytes=0, sparse_copy_ns=0, sparse_contiguous_bytes=0)
        plans = []
        supported = self.supports_read_intervals()
        shared = {}
        for item in items:
            if scoped:
                scope, ref, ranges = item
                self._check_read_scope(scope)
                scopes.append(scope)
            else:
                scope = self
                ref, ranges = item
            scope._check_ref(ref)
            # Multiple destinations may refer to the same immutable union in this batch.
            key = (scope if scoped else None, ref, id(ranges)) if type(ranges) is tuple and len(ranges) > 1 else None
            cached = shared.get(key)
            if cached is None:
                prior = stats["sparse_selected_bytes"]
                plan = scope._read_plan(ref, ranges, supported, stats)
                if key and isinstance(plan, _SparsePlan):
                    shared[key] = (ranges, plan, stats["sparse_selected_bytes"] - prior)
            else:
                _, plan, selected = cached
                stats["sparse_selected_bytes"] += selected
                stats["sparse_pages"] += 1
                stats["sparse_ranges"] += len(plan.ranges)
            plans.append(plan)
        entries, fresh = self._reserve_scoped_reads(scopes, plans) if scoped else self._reserve_reads(plans)
        load = partial(self._load_sparse_batch, stats=stats)
        leases = self._reads.acquire_batch(entries, fresh, load, self._end_read, scopes)
        for lease, plan in zip(leases, plans):
            lease.ranges = plan.ranges if isinstance(plan, _SparsePlan) else ((0, plan.size),)
        if self._profile:
            self._profile.add(**{k: v for k, v in stats.items() if k.startswith("sparse_")})
        return leases, stats

    def _load_sparse_batch(self, entries, *, stats):
        partials = [p for p in entries if isinstance(p, _SparsePlan)]
        if not partials:
            return self._load_read_batch(entries, stats=stats)
        packed = self.packed_intervals
        budgets = (self.sparse_read_scratch(p.ranges) for p in partials)
        temporary = max(budgets) if self._ds_packed else sum(budgets)
        if temporary:
            self._window.reserve(temporary)
        try:
            compact = self._read_intervals(partials, stats, packed)
        finally:
            if temporary:
                self._window.release(temporary)
        if len(partials) == len(entries):
            return compact
        full = iter(self._load_read_batch([p for p in entries if isinstance(p, ObjectRef)], stats=stats))
        parts = iter(compact)
        return [next(parts) if isinstance(p, _SparsePlan) else next(full) for p in entries]

    def _read_intervals(self, plans, stats, packed):
        if not self._ds_packed:
            return self._read_interval_batch(plans, stats, packed)
        if any(len(p.ranges) > _PACKED_PER_KEY or (len(p.ranges) > 1 and p.size > _PACKED_BYTES)
               for p in plans):
            results = []
            pending = []
            for plan in plans:
                if len(plan.ranges) <= _PACKED_PER_KEY and (len(plan.ranges) == 1 or plan.size <= _PACKED_BYTES):
                    pending.append(plan)
                    continue
                if pending:
                    results.extend(self._read_intervals(pending, stats, packed))
                    pending.clear()
                results.append(self._read_split_plan(plan, stats))
            if pending:
                results.extend(self._read_intervals(pending, stats, packed))
            return results
        batches = list(_packed_batches(plans, self._packed_singletons))
        if len(batches) == 1:
            return self._read_interval_batch(plans, stats, packed)
        order = None
        if self._packed_reorder:
            original = len(batches)
            batches, order = _packed_rounds(plans, batches, self._packed_singletons)
            if order is not None and self._profile:
                self._profile.add(read_reordered_batches=1, read_reordered_calls_saved=original - len(batches))
        results = []
        for batch in batches:
            results.extend(self._read_interval_batch(batch, stats, packed))
        if order is not None:
            restored = [None] * len(plans)
            for index, value in zip(order, results, strict=True):
                restored[index] = value
            return restored
        return results

    def _read_split_plan(self, plan, stats):
        packed = bytearray(plan.size)
        offset = 0
        contiguous = stats["sparse_contiguous_bytes"]
        stats["sparse_split_plans"] += 1
        for start, end, size in _packed_fragments(plan.ranges):
            part = _SparsePlan(plan.ref, plan.ranges[start:end], size)
            result, = self._read_interval_batch([part], stats, True)
            if isinstance(result, BaseException):
                raise result
            with result[1] as view, memoryview(packed) as target:
                before = perf_counter_ns()
                target[offset:offset + size] = view
                stats["sparse_copy_ns"] += perf_counter_ns() - before
            del result
            offset += size
        stats["sparse_contiguous_bytes"] = contiguous
        stats["sparse_split_bytes"] += offset
        stats["sparse_copy_bytes"] += offset
        return packed, memoryview(packed).toreadonly()

    def _read_interval_batch(self, plans, stats, packed):
        if self._worker_reads is None:
            return self._load_intervals(plans, stats, packed)
        results = []
        for batch in self._worker_reads.batches(plans, full=False):
            results.extend(self._load_intervals(batch, stats, packed))
        return results

    def _load_intervals(self, plans, stats, packed):
        requests = [(p.ref.key, start, length) for p in plans for start, length in p.ranges]
        start = perf_counter_ns()
        if self._worker_reads is not None:
            buffers = self._worker_reads.read((p.ref for p in plans), requests)
        else:
            buffers = self._reader.read_intervals(requests)
        fetched = perf_counter_ns()
        if packed and not callable(getattr(buffers, "compact_view", None)):
            raise RuntimeError("missing packed interval view")
        calls = getattr(buffers, "native_calls", None if self._ds_packed else 1)
        keys = len(plans) if self._ds_packed else getattr(buffers, "native_keys", len(requests))
        max_calls = 1 if self._ds_packed else len(requests)
        if (len(buffers) != len(requests) or type(calls) is not int or not 1 <= calls <= max_calls
                or type(keys) is not int or not calls <= keys <= len(requests)):
            raise RuntimeError("incomplete interval response or invalid native batch count")
        prior_copy = stats["sparse_copy_ns"]
        results = []
        index = size = count = exact = 0
        for plan in plans:
            try:
                results.append(_compact_read(plan, buffers, index, stats))
                size += plan.size
                if not plan.ref.chunk_bytes:
                    exact += plan.size
                count += 1
            except Exception as exc:
                results.append(exc.with_traceback(None))
            index += len(plan.ranges)
        checked = perf_counter_ns() - fetched - (stats["sparse_copy_ns"] - prior_copy)
        stats["native_calls"] += calls
        stats["native_keys"] += keys
        stats["materialized_bytes"] += size
        stats["native_ns"] += fetched - start
        stats["exact_bytes"] += exact
        stats["verified_bytes"] += size - exact
        stats["checksum_ns"] += checked
        if self._profile:
            if self._packed_singletons and len(requests) == len(plans):
                self._profile.add(read_packed_singleton_calls=calls, read_packed_singleton_keys=keys)
            self._profile.add(read_native_calls=calls, read_native_keys=keys, read_native_ns=fetched - start,
                              materializations=count, materialized_bytes=size, read_checksum_ns=checked,
                              read_verified_bytes=size - exact, read_exact_bytes=exact,
                              read_batches=calls, read_batch_reads=len(plans))
        return results

    def _acquire_reads(self, refs, load):
        refs = list(refs)
        for ref in refs:
            self._check_ref(ref)
        entries, fresh = self._reserve_reads(refs)
        return self._reads.acquire_batch(entries, fresh, load, self._end_read)

    def _subscribe(self, ref, executor, on_release=None):
        self._check_ref(ref)
        return self._reads.subscribe(ref, self._load_read, executor, on_release)

    def shares_read_session(self, other):
        """Only the original staged reader and its private stores share a batch domain."""
        return (type(self) in (HiSparseStore, _PrivateStore) and type(other) in (HiSparseStore, _PrivateStore)
                and self.rh2d_mode == other.rh2d_mode == "staged"
                and self._reader is other._reader and self._reads is other._reads)

    def acquire_scoped_reads(self, items):
        """Read ordered (store, ref) pairs together while pinning each source's private lifetime."""
        refs, scopes = [], []
        for scope, ref in items:
            self._check_read_scope(scope)
            scope._check_ref(ref)
            scopes.append(scope)
            refs.append(ref)
        entries, fresh = self._reserve_scoped_reads(scopes, refs)
        return self._reads.acquire_batch(entries, fresh, self._load_read_batch, None, scopes)

    def _check_read_scope(self, scope):
        if not self.shares_read_session(scope):
            raise ValueError("scoped reads require the same staged reader and window")

    def _reserve_scoped_reads(self, scopes, refs):
        entered = 0
        try:
            for scope, ref in zip(scopes, refs, strict=True):
                if type(scope) is _PrivateStore:
                    scope._enter_op(ref.op_id, writing=False)
                entered += 1
            return self._reads.reserve(refs)
        except BaseException:
            for index in range(entered):
                scope = scopes[index]
                if scope._end_read is not None:
                    scope._end_read(refs[index])
            raise

    def acquire_read(self, ref):
        self._check_ref(ref)
        entries, fresh = self._reserve_reads((ref,))
        return self._reads.acquire_one(ref, entries[0][1], bool(fresh), self._load_read, self._end_read)

    def acquire_device_read(self, ref):
        """Acquire an authenticated provider lease for one immutable object in this scope."""
        self._check_ref(ref)
        if self._device_gather_fault.is_set():
            raise DeviceGatherDrainError("device read session is quarantined")
        return self._open_device_read(ref)

    @property
    def device_read_policy(self):
        return getattr(self._device_read_backend, "device_read_policy", None)

    @property
    def device_gather_limit(self):
        provider = self._device_read_backend
        limit = getattr(provider, "device_gather_limit", 0)
        if type(limit) is not int or limit < 1 or not callable(getattr(provider, "gather_verified_device_batch", None)):
            return 0
        return limit

    def gather_device_batch(self, items, destination, *, stream):
        """Synchronously gather one scope into a byte view. Return bytes visible on the consumer stream."""
        if self._device_gather_fault.is_set():
            raise DeviceGatherDrainError("device read session is quarantined")
        limit = self.device_gather_limit
        if not limit:
            raise NotImplementedError("verified device batch reads are unavailable for this session")
        items = tuple(items)
        if not 1 <= len(items) <= limit:
            raise ValueError("invalid device gather batch size")
        provider = self._device_read_backend
        if (getattr(provider, "integrity_mode", "strict") != self.integrity_mode
                or (self.integrity_mode == "sample" and
                    getattr(provider, "integrity_sample_bps", None) != self.integrity_sample_bps)):
            raise ValueError("device provider and SDK integrity modes differ")
        gather = provider.gather_verified_device_batch
        guards, batch, intervals = [], [], []
        try:
            for ref, spans in items:
                guards.append(self.acquire_cached_read_guard(ref))
                checked = _checked_device_spans(spans, ref.size, len(destination), intervals)
                batch.append((ref.key, ref.size, ref.digest, checked))
            intervals.sort()
            expected = end = 0
            for lo, hi in intervals:
                if lo < end:
                    raise ValueError("overlapping device gather destinations")
                expected += hi - lo
                end = hi
            if self._device_gather_fault.is_set():
                raise DeviceGatherDrainError("device read session is quarantined")
            try:
                visible = gather(batch, destination, stream=stream)
                if type(visible) is not int or visible != expected:
                    raise ValueError("invalid device gather completion length")
            except BaseException as exc:
                self._device_gather_fault.set()
                _device_gather_quarantine.append((self, guards, batch, destination, stream))
                guards = ()
                raise DeviceGatherDrainError("device batch visibility or drain unknown") from exc
            return visible
        finally:
            for guard in guards:
                guard.release()

    @property
    def _device_read_backend(self):
        if self.rh2d_mode != "staged":
            return self._reader if self._device_read_provider is None else self._device_read_provider
        return None

    @property
    def supports_request_affinity(self):
        return getattr(self._device_read_backend, "supports_request_affinity", False) is True

    def device_read_stats(self):
        provider = self._device_read_backend
        if (not callable(getattr(provider, "acquire_verified_device_read", None))
                or not callable(getattr(type(provider), "stats", None))):
            return {}
        return provider.stats()

    def _open_device_read(self, ref):
        acquire = getattr(self._device_read_backend, "acquire_verified_device_read", None)
        if not callable(acquire):
            raise NotImplementedError("verified device reads are unavailable for this session")
        return acquire(ref.key, ref.size, ref.digest)

    def prefetch(self, ref, *, executor):
        """Reserve now and fetch on the supplied executor. The ticket yields a ReadLease."""
        return self._subscribe(ref, executor)

    def _owner_records(self, *keys):
        if not keys:
            return []
        present = self._present(self._writer, list(keys))
        if len(present) != len(keys):
            raise RuntimeError("incomplete handoff lookup")
        found = [key for key, exists in zip(keys, present) if exists]
        values = self._writer.get(found) if found else []
        if len(values) != len(found) or any(v is None for v in values):
            raise RuntimeError("incomplete handoff read; retry")
        records = dict(zip(found, values))
        return [json.loads(records[key]) if key in records else None for key in keys]

    def handoff_status(self, ticket):
        end, gate = self._owner_records(self._key("handoff-end", ticket), self._key("handoff-gate", ticket))
        if end is not None:
            if end["state"] == "adopted":
                source = _PrivateStore(self, end["source"])
                retired, = self._owner_records(source._retired_key)
                if retired is not None:
                    if retired != {"ticket": _identifier(ticket)}:
                        raise CommitConflict("unexpected handoff retirement record")
                    return "released"
            return end["state"]
        if gate is not None:
            return gate["state"]
        exists, = self._present(self._writer, [self._key("handoff-offer", ticket)])
        return "offered" if exists else "missing"

    def _confirm_handoff_sources(self, offers):
        items = ((o.store, ref) for o in offers for ref in o.refs)
        while chunk := list(islice(items, 1000)):
            receipts, d1 = [], []
            for store, ref in chunk:
                if store._data_receipt:
                    d1.append((store, ref))
                bound = store.bound_ref(ref.op_id)
                if bound is None:
                    kind = "intent" if store._data_receipt else "receipt"
                    receipts.append((store._key(kind, ref.op_id), ref))
                elif bound != ref:
                    raise ValueError("handoff contains an unconfirmed bound shard")
            records = self._owner_records(*(key for key, _ in receipts))
            for (_, ref), record in zip(receipts, records, strict=True):
                if record != {"type": "object", "ref": ref.to_dict()}:
                    raise ValueError("handoff contains an unconfirmed private shard")
            if d1:
                memory = []
                reused = 0
                locations = self._locations([ref for _, ref in d1])
                can_reuse = self._pd_reuse_pid is not None and self._pd_reuse_pid == os.getpid()
                for (store, ref), (size, workers) in zip(d1, locations, strict=True):
                    if not size or not workers:
                        raise ValueError("handoff contains an unconfirmed private payload")
                    if size != ref.size:
                        raise CommitConflict("private payload length differs from immutable intent")
                    if self._expected_owner_id is not None and self._expected_owner_id not in workers:
                        raise RuntimeError("private payload is missing from the fixed owner")
                    if ".m.data3." in ref.key:
                        prior = store._verified_writes and store._verified_writes.get(ref.op_id)
                        if can_reuse and prior and prior() is ref:
                            reused += ref.size
                        else:
                            memory.append(ref)
                if memory:
                    self._verify_memory_commit(memory)
                if self._profile:
                    self._profile.add(handoff_reused_commit_bytes=reused,
                                      handoff_reverified_bytes=sum(ref.size for ref in memory))

    def seal_handoffs(self, entries, *, parent_ticket=None, executor=None):
        """Seal {ticket: (source, shards, metadata)} before publishing the parent. Retry exact inputs."""
        if not isinstance(entries, Mapping):
            raise TypeError("expected a ticket to source mapping")
        owners = {t: item[0] for t, item in entries.items()}
        stores = self._handoff_sources(owners)
        if len(stores) > 1 and parent_ticket is None:
            raise ValueError("batch sealing requires a parent ticket")
        with ExitStack() as locks:
            for store in sorted(stores, key=id):
                locks.enter_context(store._lock)
            offers = [_HandoffOffer(t, *item, parent_ticket) for t, item in entries.items()]
            records = self._owner_records(*(o.owner_key for o in offers))
            for offer, existing in zip(offers, records, strict=True):
                if existing is not None and existing != offer.reservation:
                    raise CommitConflict("ticket already reserved for different snapshot bytes")
            self._confirm_handoff_sources(offers)
            for offer in offers:
                offer.store._sealed_ticket = offer.fence["ticket"]
                offer.store._pending_fence = offer.fence
            try:
                self._handoff_write([(o.store._fence_key, _encode(o.fence)) for o in offers])
            except CommitConflict:
                if len(offers) == 1:
                    offers[0].restore()
                else:
                    actual = self._owner_records(*(o.store._fence_key for o in offers))
                    for offer, fence in zip(offers, actual, strict=True):
                        if fence is not None and fence != offer.fence:
                            offer.restore()
                raise
            self._handoff_write([(o.owner_key, _encode(o.reservation)) for o in offers])
            for offer in offers:
                offer.store._pending_fence = None
            records = self._owner_records(*(self._key(role, o.ticket) for o in offers
                                            for role in ("handoff-end", "handoff-gate")))
            ready = []
            for i, offer in enumerate(offers):
                end, gate = records[2 * i:2 * i + 2]
                if end is not None:
                    continue
                if gate is not None and gate["state"] == "cancelled":
                    raise CommitConflict("handoff was cancelled")
                ready.append(offer)
            if executor is None or len(ready) < 2:
                written = [offer.write() for offer in ready]
            else:
                tasks = []
                with ExitStack() as drain:
                    for offer in ready:
                        task = executor.submit(offer.write)
                        drain.callback(task.result)
                        tasks.append(task)
                written = [task.result() for task in tasks]
            if written:
                self._handoff_readback(written)
            if self._profile:
                self._profile.add(handoff_seal_batches=1, handoff_seal_scopes=len(offers),
                                  handoff_offer_sets=len(written))

    def _handoff_links(self, ticket, count):
        if type(count) is not int or not 0 <= count <= _NATIVE_GET_LIMIT:
            raise ValueError("invalid handoff dependency count")
        return [self._key("handoff-link", f"{_identifier(ticket)}.{i}") for i in range(count)]

    def _delete_offer(self, ticket, count):
        self._delete_existing([self._key("handoff-offer", ticket)])
        if count:
            self._delete_existing(self._handoff_links(ticket, count))

    def _handoff_write(self, entries):
        if not entries:
            return
        writer = self._writer
        if len(entries) > 1 and not self.durable and getattr(writer, "supports_immutable_group", False) is True:
            try:
                writer.set_immutable_group(entries, durable=False)
            except RuntimeError:
                # Some multi-publish implementations reject a replay with existing NX keys.
                found = self._owner_records(*(key for key, _ in entries))
                if all(record is None for record in found):
                    raise
                missing = []
                for (key, data), record in zip(entries, found, strict=True):
                    if record is None:
                        missing.append((key, data))
                    elif _encode(record) != data:
                        raise CommitConflict("conflicting handoff replay")
                for key, data in missing:
                    writer.set_immutable(key, data, durable=False)
                if self._profile:
                    self._profile.add(handoff_group_reconciliations=1, handoff_repair_sets=len(missing))
            stage = "group"
        elif len(entries) > 1 and getattr(writer, "supports_immutable_batch", False) is True:
            writer.set_immutable_batch(entries, durable=self.durable)
            stage = "batch"
        else:
            for key, data in entries:
                writer.set_immutable(key, data, durable=self.durable)
            stage = "single"
        self._handoff_readback(entries)
        if self._profile:
            self._profile.add(**{"handoff_" + stage + "_sets": len(entries) if stage == "single" else 1,
                                "handoff_record_keys": len(entries)})

    def _handoff_readback(self, entries):
        values = self._writer.get([key for key, _ in entries])
        if len(values) != len(entries) or any(value is None for value in values):
            raise RuntimeError("incomplete handoff write confirmation")
        if any(value != data for value, (_, data) in zip(values, entries)):
            raise CommitConflict("immutable handoff record differs")

    @staticmethod
    def _handoff_tickets(tickets):
        if isinstance(tickets, (str, bytes)):
            raise TypeError("expected a collection of tickets")
        result = []
        for ticket in tickets:
            if len(result) == _HANDOFF_MAX_SCOPES:
                raise ValueError("handoff batch exceeds 256 scopes")
            _identifier(ticket)
            result.append(ticket)
        if not result or len(set(result)) != len(result):
            raise ValueError("expected nonempty, distinct handoff tickets")
        return result

    def claim_handoff(self, ticket, claimant, *, parent_ticket=None):
        """Claim one snapshot in this session. Bound children require a matching live root."""
        return self.claim_handoffs([ticket], claimant, parent_ticket=parent_ticket)[ticket]

    def claim_handoffs(self, tickets, claimant, *, parent_ticket=None):
        """Open up to 256 children of a live root. Retry the same tickets and claimant on uncertainty."""
        _identifier(claimant)
        tickets = self._handoff_tickets(tickets)
        parent_id = _identifier(parent_ticket) if parent_ticket is not None else None
        if len(tickets) > 1 and parent_id is None:
            raise ValueError("batch claim requires a request root")
        with self._window.lock:
            if self._claim_registry is None:
                self._claim_registry = _Claims()
            registry = self._claim_registry
        registry.check_process()
        with registry.lock:
            root = registry.claims.get(parent_ticket) if parent_id is not None else None
            if parent_id is not None and (root is None or root.claimant != claimant or root._parent_id is not None
                                          or parent_ticket in tickets):
                raise CommitConflict("claim the matching request root first")
            claims = {}
            for ticket in tickets:
                claim = registry.claims.get(ticket)
                if claim is None:
                    claim = ClaimedHandoff(self, ticket, claimant, registry, parent_id)
                if claim.claimant != claimant or claim._parent_id != parent_id:
                    raise CommitConflict("ticket belongs to another claimant or request")
                claims[ticket] = claim
            registry.claims.update(claims)
        with ExitStack() as locks:
            if root is not None:
                locks.enter_context(root._lock)
            for claim in sorted(claims.values(), key=id):
                locks.enter_context(claim._lock)
            pending = [c for c in claims.values() if c.store is None]
            try:
                if root is not None and (root.store is None or root._verdict is not None):
                    raise CommitConflict("request root is not open for child admission")
                with registry.lock:
                    if any(registry.claims.get(c.ticket) is not c for c in claims.values()):
                        raise CommitConflict("handoff session changed during claim")
                if pending:
                    roles = ("handoff-offer", "handoff-end", "handoff-owner")
                    records = self._owner_records(*(self._key(r, c.ticket) for c in pending for r in roles))
                    for i, claim in enumerate(pending):
                        claim._parse(*records[3 * i:3 * i + 3])
                    self._handoff_write([(self._key("handoff-gate", c.ticket), _encode(c._gate)) for c in pending])
                    for claim in pending:
                        claim.store = _SnapshotReader(claim._source, claim.shards.values())
            except (KeyError, ValueError, CommitConflict):
                for claim in pending:
                    registry.remove(claim)
                raise
            return claims

    def adopt_handoffs(self, claims):
        """Adopt a group without copying KV. Receipt failure keeps the holds for the same-session retry."""
        selected = {}
        for claim in claims:
            if not isinstance(claim, ClaimedHandoff) or claim._parent is not self:
                raise ValueError("foreign handoff claim")
            if len(selected) == _HANDOFF_MAX_SCOPES or claim.ticket in selected:
                raise ValueError("expected at most 256 distinct handoff claims")
            selected[claim.ticket] = claim
        if not selected or len({(c._parent_id, c.claimant) for c in selected.values()}) != 1:
            raise ValueError("expected claims from one request")
        claims = list(selected.values())
        if len(claims) > 1 and claims[0]._parent_id is None:
            raise ValueError("batch adoption requires a request root")
        claims[0]._registry.check_process()
        with ExitStack() as locks:
            for claim in sorted(claims, key=id):
                locks.enter_context(claim._lock)
                if claim.store is None or claim._verdict not in (None, "adopted"):
                    raise CommitConflict("receiver already selected another handoff outcome")
                if claim._adoption is None:
                    claim._adoption = AdoptedHandoff(claim)
            fresh = [c._adoption for c in claims if c._verdict is None]
            if fresh:
                AdoptedHandoff._retain_many(self, fresh)
                for held in fresh:
                    held._claim._verdict = "adopted"
            pending = [c for c in claims if not c._adoption._confirmed]
            self._handoff_write([(self._key("handoff-end", c.ticket), _encode({
                "state": "adopted", "claimant": c._gate["claimant"], "source": c._source._source_scope
            })) for c in pending])
            for claim in pending:
                claim._adoption._confirmed = True
            return {c.ticket: c._adoption for c in claims}

    def _handoff_sources(self, owners):
        if not isinstance(owners, Mapping):
            raise TypeError("expected handoff owners by ticket")
        self._handoff_tickets(owners)
        stores = [owner.store for owner in owners.values()]
        if any(s._parent is not self for s in stores) or len({s._source_scope for s in stores}) != len(stores):
            raise ValueError("expected distinct source scopes on the same producer session")
        return stores

    def finish_adopted_handoffs(self, owners):
        """Drop P responsibility only after verifying every receiver's ownership decision."""
        stores = self._handoff_sources(owners)
        with ExitStack() as locks:
            for store in sorted(stores, key=id):
                locks.enter_context(store._lock)
            todo = []
            for ticket, owner in owners.items():
                owner._check_ticket(ticket)
                store = owner.store
                if store._pending_fence or store._active:
                    raise BufferError("handoff still busy")
                if not store._retired:
                    todo.append((ticket, store))
            records = self._owner_records(*(self._key(r, t) for t, _ in todo
                                            for r in ("handoff-owner", "handoff-end")))
            for i, (_, store) in enumerate(todo):
                reservation, end = records[2 * i:2 * i + 2]
                if not reservation or reservation.get("source") != store._source_scope:
                    raise CommitConflict("source reservation changed")
                if not end or end.get("state") != "adopted" or end.get("source") != store._source_scope:
                    raise BufferError("handoff has no adoption receipt")
            for _, store in todo:
                store._finish_adopted()

    def release_adopted_handoffs(self, holders):
        """Retire drained sources from one request. Retry incomplete phases on the original handles."""
        selected = {}
        for held in holders:
            if not isinstance(held, AdoptedHandoff) or held._claim._parent is not self:
                raise ValueError("foreign handoff holder")
            if len(selected) == _HANDOFF_MAX_SCOPES or held.ticket in selected:
                raise ValueError("expected at most 256 distinct handoff holders")
            selected[held.ticket] = held
        claims = [h._claim for h in selected.values()]
        if not claims or len({(c._parent_id, c.claimant) for c in claims}) != 1:
            raise ValueError("expected holders from one request")
        if len(claims) > 1 and claims[0]._parent_id is None:
            raise ValueError("batch retirement requires a request root")
        claims[0]._registry.check_process()
        with ExitStack() as locks:
            for claim in sorted(claims, key=id):
                locks.enter_context(claim._lock)
            pending = [h for h in selected.values() if not h._released]
            if not pending:
                return
            if any(not h._confirmed or h._claim._adoption is not h for h in pending):
                raise RuntimeError("unconfirmed handoff adoption")
            sources = [h._claim._source for h in pending]
            with ExitStack() as guards:
                for source in sorted(sources, key=id):
                    guards.enter_context(source._lock)
                    if source._active:
                        raise BufferError("drain adopted reads and DMA before release")
                for source in sources:
                    source._closed = True
            if self._worker_reads is not None:
                keys = (ref.key for h in pending for ref in h.shards.values())
                while batch := list(islice(keys, _NATIVE_GET_LIMIT)):
                    self._worker_reads.release(batch)
            AdoptedHandoff._drop_many(self, pending)
            self._delete_existing([self._key("handoff-offer", h.ticket) for h in pending])
            links = (k for h in pending for k in self._handoff_links(h.ticket, h._claim._links))
            while batch := list(islice(links, _NATIVE_GET_LIMIT)):
                self._delete_existing(batch)
            self._discard_adopted(sources)
            self._handoff_write([(h._claim._source._retired_key, _encode({"ticket": _identifier(h.ticket)}))
                                 for h in pending])
            self._delete_existing([source._fence_key for source in sources])
            for held in pending:
                held._released = True
                claim = held._claim
                claim._verdict = "released"
                claim._adoption = None
                claim._registry.remove(claim)
            if self._profile:
                self._profile.add(handoff_release_batches=1, handoff_release_scopes=len(pending))

    def _discard_adopted(self, sources):
        ops = ((source, op) for source in sources for op in tuple(source._ops))
        while batch := list(islice(ops, PrivateRequest.max_close_batch_size)):
            grouped, intents = {}, []
            for source, op in batch:
                grouped.setdefault(source, []).append(op)
                if not op.startswith(_BOUND_PREFIX):
                    intents.append(source._key("intent", op))
            lookup = dict(zip(intents, self._owner_records(*intents), strict=True))
            targets, live = [], []
            for source, ids in grouped.items():
                payloads, records = source._retire_keys(ids, lookup=lookup)
                targets.extend(payloads)
                live.extend(records)
            self._delete_existing(targets)
            self._delete_known(live)
            for source, ids in grouped.items():
                source._ops.difference_update(ids)
            if self._profile:
                self._profile.add(close_batch_groups=1, close_batch_ops=len(batch))

    def purge_handoffs_offline(self, tickets):
        """Reclaim retired control records in a quiesced namespace; tickets cannot be reused."""
        pending = iter(dict.fromkeys(tickets))
        while batch := list(islice(pending, _HANDOFF_MAX_SCOPES)):
            self._purge_handoff_batch(batch)

    def _purge_handoff_batch(self, tickets):
        keys = [(self._key("handoff-owner", t), self._key("handoff-gc", t)) for t in tickets]
        records = iter(self._owner_records(*(key for pair in keys for key in pair)))
        active, pending = {}, []
        for ticket, (owner, journal) in zip(tickets, keys, strict=True):
            reservation, cleanup = next(records), next(records)
            if reservation is None and cleanup is None:
                continue
            if reservation is not None:
                scope = _PrivateStore(self, reservation["source"])
                expected = {"retired": scope._retired_key, "fence": scope._fence_key}
                if cleanup is None:
                    pending.append((journal, _encode(expected)))
                    cleanup = expected
                elif cleanup != expected:
                    raise CommitConflict("handoff cleanup journal does not match the owner")
            else:
                self._check_orphan_journal(cleanup)
            active[ticket] = owner, journal, cleanup
        if not active:
            return
        markers = self._owner_records(*(c["retired"] for _, _, c in active.values()))
        prepared = {key for key, _ in pending}
        controls, journals = [], []
        for (ticket, (owner, journal, cleanup)), retired in zip(active.items(), markers, strict=True):
            if (retired is not None or journal in prepared) and retired != {"ticket": _identifier(ticket)}:
                raise BufferError("source has not finished retiring the handoff")
            controls.extend((owner, self._key("handoff-offer", ticket), self._key("handoff-gate", ticket),
                             self._key("handoff-end", ticket), cleanup["retired"], cleanup["fence"]))
            journals.append(journal)
        self._handoff_write(pending)
        self._delete_existing(controls)
        self._delete_existing(journals)
        if self._profile:
            self._profile.add(handoff_purge_batches=1, handoff_purge_scopes=len(active))

    def _check_orphan_journal(self, cleanup):
        # A previous delete may already have removed both the owner and the retirement marker.
        retired = cleanup.get("retired") if isinstance(cleanup, dict) else None
        if not isinstance(retired, str):
            raise CommitConflict("invalid handoff cleanup journal")
        scope, _, suffix = retired.rpartition(".handoff.")
        mode = "p" if self.durable else "m"
        if (not re.fullmatch(r"hs1\.[0-9a-f]{64}\." + mode, scope) or suffix != _identifier("retired")
                or cleanup.get("fence") != scope + ".handoff." + _identifier("source")):
            raise CommitConflict("invalid handoff cleanup targets")

    def private_request(self, request_secret=None):
        restoring = request_secret is not None
        if not restoring:
            request_secret = ("dr1-" if self._private_data_receipts else "") + uuid.uuid4().hex
        data_receipt = isinstance(request_secret, str) and bool(_DATA_RECEIPT_SECRET.fullmatch(request_secret))
        if isinstance(request_secret, str) and re.match(r"dr[0-9]+-", request_secret) and not data_receipt:
            raise ValueError("unsupported private request secret version")
        scope = self._key("private-d1" if data_receipt else "private", request_secret)
        private = _PrivateStore(self, scope)
        private._fresh_writer = not restoring
        if restoring:
            fence, retired = self._owner_records(private._fence_key, private._retired_key)
            if fence is None and retired is None:
                try:
                    self._checked_record(private._fence_key, {"state": "reopened"})
                except CommitConflict:
                    fence, retired = self._owner_records(private._fence_key, private._retired_key)
            if fence and fence["state"] == "sealed":
                private._sealed_ticket = fence["ticket"]
                private._ops.update(fence["ops"])
            if retired:
                private._sealed_ticket = retired["ticket"]
                private._closed = private._retired = True
        return PrivateRequest(private, request_secret)


@dataclass
class _AppendState:
    sealed: int = 0
    pending: tuple = ()
    busy: bool = False
    quarantined: bool = False
    closed: bool = False


@dataclass(frozen=True, eq=False)
class _AppendLease:
    scope: str = field(repr=False)
    generation: int
    offset: int
    size: int
    view: memoryview = field(repr=False)
    _arena: object = field(repr=False)
    _state: _AppendState = field(default_factory=_AppendState, repr=False)

    def _check_generation(self, generation):
        if type(generation) is not int or generation != self.generation:
            raise PermissionError("stale append generation")

    def seal(self, store, items, *, generation, executor=None, profile_out=None):
        """The provider must finish and freeze the ranges before sealing this contiguous prefix."""
        self._check_generation(generation)
        if not isinstance(store, _PrivateStore) or store._source_scope != self.scope:
            raise PermissionError("wrong private append owner")
        batch = []
        for name, offset, size in items:
            if (len(batch) == 256 or type(name) is not str or not name or name.startswith(_BOUND_PREFIX)
                    or type(offset) is not int or type(size) is not int or size <= 0 or offset < 0
                    or offset + size > self.size
                    or batch and offset != batch[-1][1] + batch[-1][2]):
                raise ValueError("invalid append seal range")
            batch.append((name, offset, size))
        if not batch or len({row[0] for row in batch}) != len(batch):
            raise ValueError("empty or duplicate append seal batch")
        state = self._state
        with self._arena._lock:
            if state.busy or state.quarantined or self._arena._live.get(self.scope) is not self:
                raise BufferError("append window unavailable")
            if batch[0][1] != state.sealed or (state.pending and state.pending != tuple(batch)):
                raise CommitConflict("append seal overlaps or skips the expected prefix")
            state.pending = tuple(batch)
            state.busy = True
        try:
            with ExitStack() as held:
                values = [(name, held.enter_context(self.view[start:start + length].toreadonly()))
                          for name, start, length in batch]
                refs = store.commit_append_batch(values, executor=executor, profile_out=profile_out)
            with self._arena._lock:
                if state.quarantined:
                    raise BufferError("append window quarantined during seal")
                state.sealed = batch[-1][1] + batch[-1][2]
                state.pending = ()
            return refs
        finally:
            with self._arena._lock:
                state.busy = False

    def close(self, *, generation, drained):
        """Pass True only after revocation and successful drain of all reads and writes."""
        self._check_generation(generation)
        arena, state = self._arena, self._state
        with arena._lock:
            if state.closed:
                return
            if arena._live.get(self.scope) is not self:
                raise PermissionError("invalid append lease")
            if drained is not True:
                state.quarantined = True
                raise BufferError("append window quarantined until drain is confirmed")
            if state.busy:
                raise BufferError("append seal still active")
            self.view.release()
            del arena._live[self.scope]
            arena._free.append(self.offset)
            arena._used -= self.size
            arena._releases += 1
            state.closed = True


class PrivateAppendArena:
    """Dedicated writable provider memory. Export only ACL-checked, bounded lease ranges.

    The provider owns registration, peer authorization, session fencing and DMA drain.
    Retain the backing and this arena until close succeeds, including on provider failure.
    """

    def __init__(self, buffer, *, slot_bytes):
        view = memoryview(buffer)
        if (view.readonly or not view.c_contiguous or view.itemsize != 1 or view.format[-1:] not in ("B", "b", "c")
                or type(slot_bytes) is not int or not 0 < slot_bytes <= view.nbytes or view.nbytes % slot_bytes):
            raise ValueError("expected a writable contiguous arena with whole append slots")
        self._backing = view.cast("B")
        self._slot_bytes, self._capacity = slot_bytes, view.nbytes
        self._zero = bytes(min(65536, slot_bytes))
        self._lock = threading.Lock()
        self._live, self._free = {}, []
        self._closed = False
        self._next = self._generation = self._releases = self._used = self._peak = 0

    def reserve(self, scope, nbytes):
        """Reserve one zeroed slot for an authenticated, single-writer D1 request."""
        if (type(scope) is not str or not re.fullmatch(r"hs1\.[a-f0-9]{64}\.m\.private-d1\.[a-f0-9]{64}", scope)
                or type(nbytes) is not int or not 0 < nbytes <= self._slot_bytes):
            raise ValueError("invalid private append scope or window length")
        with self._lock:
            if self._closed:
                raise ValueError("append arena closed")
            if scope in self._live:
                raise CommitConflict("private request already owns an append window")
            if self._generation >= _MAX_CHUNK_BYTES or (not self._free and self._next == self._capacity):
                raise BufferError("append arena exhausted")
            offset = self._free[-1] if self._free else self._next
            lease = _AppendLease(scope, self._generation + 1, offset, nbytes,
                                 self._backing[offset:offset + nbytes], self)
            self._live[scope] = lease
            if self._free:
                self._free.pop()
            else:
                self._next += self._slot_bytes
            self._used += nbytes
            self._peak = max(self._peak, self._used)
            self._generation = lease.generation
        try:
            for start in range(0, nbytes, len(self._zero)):
                lease.view[start:start + len(self._zero)] = self._zero[:nbytes - start]
            return lease
        except BaseException:
            lease.close(generation=lease.generation, drained=True)
            raise

    def stats(self):
        with self._lock:
            held = [x for x in self._live.values() if x._state.quarantined]
            return dict(capacity_bytes=self._capacity, slot_bytes=self._slot_bytes,
                        slots=self._capacity // self._slot_bytes, live_leases=len(self._live),
                        live_bytes=self._used, peak_bytes=self._peak, reservations=self._generation,
                        releases=self._releases, quarantined_slots=len(held),
                        quarantined_bytes=sum(x.size for x in held), closed=self._closed)

    def close(self):
        with self._lock:
            if self._live:
                raise BufferError("append windows have not drained")
            if not self._closed:
                self._backing.release()
                self._closed = True


class _PrivateStore(HiSparseStore):
    def __init__(self, parent, scope):
        prefix, _, suffix = scope.rpartition(".") if isinstance(scope, str) else ("", "", "")
        data_receipt = prefix == parent._scope + ".private-d1"
        if (not _DIGEST.fullmatch(suffix) or (data_receipt and parent.durable)
                or (not data_receipt and prefix != parent._scope + ".private")):
            raise ValueError("handoff references a different namespace or unsupported private format")
        # Reuse the validated client and read services without building a throwaway window per source.
        self._scope = "hs1." + _identifier(scope) + (".p" if parent.durable else ".m")
        self._parent = parent
        self._reader, self._writer = parent._reader, parent._writer
        self.durable = parent.durable
        self.rh2d_mode = parent.rh2d_mode
        self._expected_owner_id = parent._expected_owner_id
        self._host_cache_provider = parent._host_cache_provider
        self._device_read_provider = parent._device_read_provider
        self._device_gather_fault = parent._device_gather_fault
        self._worker_reads = parent._worker_reads
        self._ds_packed = parent._ds_packed
        self._packed_singletons = parent._packed_singletons
        self._packed_reorder = parent._packed_reorder
        self._window = parent._window
        self._reads = parent._reads
        self._profile = parent._profile
        self.sparse_chunk_bytes = parent.sparse_chunk_bytes
        self.sparse_index_max_bps = parent.sparse_index_max_bps
        self.integrity_mode = parent.integrity_mode
        self.integrity_sample_bps = parent.integrity_sample_bps
        self._data_receipt = data_receipt
        self._private_data_receipts = parent._private_data_receipts
        self._pd_reuse_pid = parent._pd_reuse_pid
        self._native_nx_batch = parent._native_nx_batch
        self._seal_multi_publish = parent._seal_multi_publish
        self._scope_write_profile = self._live_manifests = self._journal = None
        self._claim_registry = self._verified_writes = None
        self._cached_read_epoch = 0
        self._source_scope = scope
        self._bound_scope = self._scope.split(".")[1]
        self._sealed_ticket = None
        self._pending_fence = None
        self._cached_versions = None
        self._retired = False
        self._ops = set()
        self._fresh_writer = False
        self._bindings = None
        self._retiring = {}
        self._active = {}
        self._lock = threading.Lock()
        self._closed = False

    @property
    def _fence_key(self):
        return self._key("handoff", "source")

    @property
    def _retired_key(self):
        return self._key("handoff", "retired")

    def _finish_adopted(self):
        self._closed = self._retired = True
        self._ops.clear()
        self._verified_writes = None
        self._bindings = None

    def _require_mutable(self):
        if self._sealed_ticket is not None:
            raise RuntimeError("source is sealed for a P/D handoff")

    def scope_write_snapshot(self):
        """Start on first call and count successful write stages for this private handle only."""
        if self._profile is None:
            return {}
        with self._lock:
            if self._scope_write_profile is None:
                self._scope_write_profile = _Profile()
                return {}
        return self._scope_write_profile.snapshot()

    def check_local_access(self):
        """Check a worker-serialized private tail. Does not pin storage or replace a read lease."""
        with self._lock:
            if self._closed:
                raise ValueError("private request closed")
            self._require_mutable()

    def purge_offline(self, op_ids):
        with self._lock:
            self._require_mutable()
            if self._active:
                raise BufferError("private request still has active accesses")
            if isinstance(op_ids, (str, bytes)):
                raise TypeError("supply a collection of operation IDs")
            ops = list(dict.fromkeys(op_ids))
            bound = [self.bound_ref(op).key for op in ops if op.startswith(_BOUND_PREFIX)]
            super().purge_offline([op for op in ops if not op.startswith(_BOUND_PREFIX)])
            for offset in range(0, len(bound), 1000):
                self._delete_existing(bound[offset:offset + 1000])
            self._delete_existing([self._fence_key])
            self._ops.difference_update(ops)
            if self._verified_writes is not None:
                for op_id in ops:
                    self._verified_writes.pop(op_id, None)
            for op in ops:
                self._retiring.pop(op, None)

    def bound_ref(self, op_id):
        """Derive a private immutable address. Only query_commit or a verified write proves presence."""
        if not isinstance(op_id, str) or not op_id:
            raise ValueError("expected a non-empty operation ID")
        if not op_id.startswith(_BOUND_PREFIX):
            return None
        match = _BOUND_OP.fullmatch(op_id)
        if (not self._data_receipt or not match or match[1] != self._bound_scope
                or int(match[3]) > _MAX_CHUNK_BYTES):
            raise ValueError("invalid or foreign bound operation ID")
        size, digest = int(match[3]), match[4]
        key = f"{self._key('data3', op_id)}.{size}.{digest}"
        return ObjectRef(key, size, digest, False, op_id)

    def _check_bound_write(self, ref):
        if self.bound_ref(ref.op_id) != ref:
            raise CommitConflict("bound payload changed before submission")
        logical_id = ref.op_id.split(":", 3)[2]
        with self._lock:
            if (self._bindings is None or self._bindings.get(logical_id) != ref.op_id
                    or ref.op_id not in self._active or ref.op_id in self._retiring):
                raise CommitConflict("missing active bound operation")

    def _enter_op(self, op_id, *, writing, binding=None):
        if writing:
            identity = _identifier(op_id) if binding is None else binding
            if binding is None and op_id.startswith(_BOUND_PREFIX):
                raise ValueError("reserved private operation prefix")
        with self._lock:
            if self._closed:
                raise ValueError("private request closed")
            self._require_mutable()
            if op_id in self._retiring:
                raise BufferError("private object is retiring")
            if writing:
                if binding is not None and self._bindings is None:
                    self._bindings = {_identifier(op): op for op in self._ops}
                if self._bindings is not None and self._bindings.setdefault(identity, op_id) != op_id:
                    raise CommitConflict("logical operation already bound to a different identity")
                self._ops.add(op_id)
            self._active[op_id] = self._active.get(op_id, 0) + 1

    def _leave_op(self, op_id):
        with self._lock:
            self._active[op_id] -= 1
            if not self._active[op_id]:
                del self._active[op_id]

    @property
    def sealed_batch_domain(self):
        """Opaque batch identity shared by compatible private writers in this process."""
        return None if self.durable else (self._parent, self._data_receipt)

    def commit_sealed_batch(self, leases, *, executor=None, profile_out=None):
        """Commit 1–256 frozen private writes in order, without a second window reservation.

        Callers must drain device writes and keep all aliases frozen. On failure, reconcile
        each operation independently and abort remaining leases before reclaiming buffers.
        An optional executor for independent NX writes must not run this call itself.
        A fresh profile_out dict receives only this group's successful SDK stages.
        """
        if profile_out is not None and (type(profile_out) is not dict or profile_out or self._profile is None):
            raise ValueError("group tracing requires an empty dict and an enabled profile")
        domain = self.sealed_batch_domain
        if domain is None:
            raise ValueError("sealed batches require a non-durable private request")
        writes, identities = [], set()
        for lease in leases:
            if (len(writes) >= 256 or not isinstance(lease, WriteLease)
                    or not isinstance(lease.store, _PrivateStore) or lease.store.sealed_batch_domain != domain):
                raise ValueError("expected at most 256 private leases in the same sealed batch domain")
            identity = (lease.store._scope, lease.op_id)
            if identity in identities:
                raise ValueError("duplicate private operation in sealed batch")
            identities.add(identity)
            writes.append(lease)
        if not writes:
            raise ValueError("empty sealed batch")
        with ExitStack() as locked:
            for lease in sorted(writes, key=id):
                locked.enter_context(lease._lock)
                if lease._state != "open" or lease._on_release is None or lease.view.nbytes != lease.size:
                    raise ValueError("expected open private write leases")
            if len(writes) > 1 and self._seal_multi_publish:
                if (getattr(self._writer, "supports_immutable_group", False) is not True
                        or not callable(getattr(self._writer, "set_immutable_group", None))):
                    raise NotImplementedError("sealed multi-publish requires a fixed-owner group binding")
            entries = [(lease.store, lease.op_id, locked.enter_context(lease.view.toreadonly())) for lease in writes]
            refs = self._commit_group(entries, executor, sealed=True, profile_out=profile_out)
            for lease, ref in zip(writes, refs, strict=True):
                lease._receipt = ref
                lease._finish("committed")
            return refs

    def commit_append_batch(self, items, *, executor=None, profile_out=None):
        """Commit up to 256 (logical ID, frozen read-only memoryview) pairs after DMA completion.

        Keep aliases immutable until return. Retry uncertain batches with the same IDs and bytes.
        Failed attempts remain in this request's retirement ledger until close.
        """
        with ExitStack() as cleanup:
            writes = []
            names = set()
            for name, view in items:
                if type(name) is not str or name in names or len(writes) == 256:
                    raise ValueError("expected at most 256 distinct append IDs")
                names.add(name)
                lease = self.begin_bound_write(name, view)
                cleanup.callback(self.abort, lease)
                writes.append(lease)
            if not writes:
                raise ValueError("empty append batch")
            try:
                refs = self.commit_sealed_batch(writes, executor=executor, profile_out=profile_out)
            except (NotImplementedError, PermissionError, CommitConflict):
                raise
            except (OSError, RuntimeError):
                refs = self.query_commits([lease.op_id for lease in writes])
                if any(ref is None for ref in refs):
                    raise
                if self._profile:
                    self._profile.add(append_reconciled_batches=1, append_reconciled_objects=len(writes))
            if len(refs) != len(writes) or any(
                    ref != self.bound_ref(lease.op_id) for ref, lease in zip(refs, writes)):
                raise CommitConflict("append receipt differs from the submitted bytes")
            return refs

    def begin_sealed_write(self, op_id, payload):
        """Borrow frozen private bytes until commit succeeds or abort releases the lease.

        The caller must drain all writers and forbid writes through any alias until release.
        """
        return self._begin_frozen_write(op_id, payload, bind=False)

    def begin_bound_write(self, op_id, payload):
        """Bind a single-writer logical ID to frozen bytes. Journal lease.op_id before submitting."""
        if (not self._fresh_writer or not self._data_receipt or self._expected_owner_id is None
                or self.integrity_mode != "standard"):
            raise ValueError("bound writes require a fresh D1 private writer, fixed owner and standard integrity")
        return self._begin_frozen_write(op_id, payload, bind=True)

    def _begin_frozen_write(self, op_id, payload, *, bind):
        if self.durable:
            raise ValueError("sealed writes require a non-durable private request")
        if not isinstance(payload, memoryview):
            raise TypeError("sealed payload must be a memoryview")
        if (not payload.readonly or not payload.c_contiguous or not payload.nbytes
                or payload.itemsize != 1 or payload.format not in ("B", "b", "c")):
            raise ValueError("sealed payload must contain nonempty read-only contiguous bytes")
        size = payload.nbytes
        binding = None
        if bind:
            start = perf_counter_ns() if self._profile else 0
            binding = _identifier(op_id)
            if op_id.startswith(_BOUND_PREFIX):
                raise ValueError("reserved private operation prefix")
            op_id = f"{_BOUND_PREFIX}{self._bound_scope}:{binding}:{size}:{_digest(payload)}"
            if self._profile:
                self._profile.add(write_bound_bind_ns=perf_counter_ns() - start)
        self._enter_op(op_id, writing=True, binding=binding)
        try:
            self._window.reserve(size)
            try:
                lease = WriteLease(self, op_id, size, sealed=payload)
                lease._on_release = lambda: self._leave_op(op_id)
                return lease
            except BaseException:
                self._window.release(size)
                raise
        except BaseException:
            self._leave_op(op_id)
            raise

    def begin_write(self, op_id, size):
        self._enter_op(op_id, writing=True)
        try:
            lease = super().begin_write(op_id, size)
            lease._on_release = lambda: self._leave_op(op_id)
            return lease
        except BaseException:
            self._leave_op(op_id)
            raise

    def put(self, op_id, data):
        self._enter_op(op_id, writing=True)
        try:
            return super().put(op_id, data)
        finally:
            self._leave_op(op_id)

    def put_batch(self, items, *, executor=None):
        active = []

        def guarded():
            for op_id, data in items:
                self._enter_op(op_id, writing=True)
                active.append(op_id)
                yield op_id, data

        try:
            return super().put_batch(guarded(), executor=executor)
        finally:
            for op_id in active:
                self._leave_op(op_id)

    def _reserve_reads(self, refs):
        with self._lock:
            if self._closed:
                raise ValueError("private request closed")
            self._require_mutable()
            if self._retiring and any(ref.op_id in self._retiring for ref in refs):
                raise BufferError("private object is retiring")
            reserved = self._reads.reserve(refs)
            for ref in refs:
                self._active[ref.op_id] = self._active.get(ref.op_id, 0) + 1
            return reserved

    def _end_read(self, ref):
        self._leave_op(ref.op_id)

    def _subscribe(self, ref, executor, on_release=None):
        self._check_ref(ref)
        self._enter_op(ref.op_id, writing=False)
        try:
            return self._reads.subscribe(ref, self._load_read, executor, self._end_read)
        except BaseException:
            self._leave_op(ref.op_id)
            raise

    def cached_read_version(self, ref):
        with self._lock:
            if self._cached_versions is None:
                self._cached_versions = weakref.WeakValueDictionary()
            token = self._cached_versions.get(ref.op_id)
            if token is None:
                token = self._cached_versions[ref.op_id] = _CachedReadVersion()
            return self._cached_read_epoch, token

    def acquire_cached_read_guard(self, ref):
        self._check_ref(ref)
        guard = _CachedReadGuard(lambda: self._leave_op(ref.op_id))
        self._enter_op(ref.op_id, writing=False)
        return guard

    def _open_device_read(self, ref):
        self._enter_op(ref.op_id, writing=False)
        try:
            lease = super()._open_device_read(ref)
        except BaseException:
            self._leave_op(ref.op_id)
            raise
        return _PrivateDeviceReadLease(lease, self, ref.op_id)

    def publish_manifest(self, page_key, shards, *, op_id, required_roles=None):
        raise ValueError("request-private shards cannot be published")

    def prefix_candidate(self, page_key, *, roles=None, attempt_id=None):
        raise ValueError("request-private shards cannot be published")

    def _private_intent_ref(self, op_id, record):
        if not isinstance(record, dict) or record.get("type") != "object":
            raise CommitConflict("intent does not match the private operation")
        ref = ObjectRef.from_dict(record["ref"])
        self._check_ref(ref)
        if ref.op_id != op_id:
            raise CommitConflict("intent does not match the private operation")
        return ref

    def _confirmed_payloads(self, refs):
        owner = self._expected_owner_id
        confirmed = []
        for ref, (size, workers) in zip(refs, self.locations(refs)):
            if size == 0 or not workers:
                confirmed.append(None)
                continue
            if size != ref.size:
                raise CommitConflict("private payload length differs from immutable intent")
            if owner is not None and owner not in workers:
                raise RuntimeError("private payload is missing from the fixed owner")
            confirmed.append(ref)
        memory = [ref for ref in confirmed if ref is not None and ".m.data3." in ref.key]
        if memory:
            self._verify_memory_commit(memory)
        return confirmed

    def query_commits(self, op_ids):
        """Reconcile private writes in input order, preserving duplicates and missing receipts."""
        if isinstance(op_ids, (str, bytes)):
            raise TypeError("supply a collection of operation IDs")
        ops = list(op_ids)
        unique = list(dict.fromkeys(ops))
        resolved = {}
        kind = "intent" if self._data_receipt else "receipt"
        for offset in range(0, len(unique), 1000):
            chunk = unique[offset:offset + 1000]
            refs = {op: self.bound_ref(op) for op in chunk}
            ordinary = [op for op, ref in refs.items() if ref is None]
            keys = [self._key(kind, op) for op in ordinary]
            records = self._owner_records(*keys) if self._data_receipt else self._read_records(keys)
            for op, record in zip(ordinary, records):
                if record is not None:
                    refs[op] = self._private_intent_ref(op, record)
            if self._data_receipt:
                found = [ref for ref in refs.values() if ref is not None]
                for ref, confirmed in zip(found, self._confirmed_payloads(found)):
                    refs[ref.op_id] = confirmed
            resolved.update(refs)
        return [resolved[op] for op in ops]

    def query_commit(self, op_id):
        return self.query_commits([op_id])[0]

    def _discard(self, op_id):
        if op_id in self._active:
            raise BufferError("private object still has active accesses")
        if self._cached_versions is not None:
            self._cached_versions.pop(op_id, None)
        targets, intents = self._retire_keys([op_id])
        self._delete_existing(targets)
        self._delete_known(intents)
        self._ops.discard(op_id)
        if self._verified_writes is not None:
            self._verified_writes.pop(op_id, None)

    def discard(self, ref):
        self.discard_batch([ref])

    def _retire_keys(self, op_ids, expected=None, *, known=False, lookup=None):
        targets, live_intents, ordinary, missing = [], [], [], []
        for op_id in op_ids:
            bound = self.bound_ref(op_id)
            if bound is None:
                ordinary.append(op_id)
            elif expected is not None and expected[op_id] != bound:
                raise CommitConflict("ref does not match the bound operation")
            else:
                targets.append(bound.key)
        intents = [self._key("intent", op_id) for op_id in ordinary]
        if known and intents:
            values = self._writer.get(intents)
            if len(values) != len(intents) or any(value is None for value in values):
                raise CommitConflict("missing private retirement intent")
            records = [json.loads(value) for value in values]
        elif lookup is not None:
            records = [lookup[key] for key in intents]
        else:
            records = self._owner_records(*intents)
        for op_id, intent, record in zip(ordinary, intents, records):
            if record is None:
                if expected is not None:
                    missing.extend(self._payload_keys(op_id, expected[op_id].key))
                continue
            ref = self._private_intent_ref(op_id, record)
            if expected is not None and expected[op_id] != ref:
                raise CommitConflict("ref does not match the private operation")
            targets.extend(self._payload_keys(op_id, ref.key))
            live_intents.append(intent)
        if missing:
            present = self._present(self._writer, missing)
            if len(present) != len(missing) or any(present):
                raise CommitConflict("private payload or receipt without retirement intent")
        return targets, live_intents

    def discard_batch(self, refs):
        """Retire up to 500 drained references. Retry with the same refs after partial failure."""
        if isinstance(refs, (str, bytes)):
            raise TypeError("supply a collection of object references")
        expected = {}
        for index, ref in enumerate(refs):
            if index >= PrivateRequest.max_close_batch_size:
                raise ValueError("discard batch exceeds 500 references")
            self._check_ref(ref)
            if expected.setdefault(ref.op_id, ref) != ref:
                raise CommitConflict("conflicting identities in discard batch")
        if not expected:
            return
        start = perf_counter_ns() if self._profile else 0
        with self._lock:
            self._require_mutable()
            pending = set()
            for op_id, ref in expected.items():
                if op_id in self._active:
                    raise BufferError("private object still has active accesses")
                if self._bindings is not None and op_id.startswith(_BOUND_PREFIX):
                    bound = self._bindings.get(op_id.split(":", 3)[2])
                    if bound is not None and bound != op_id:
                        raise CommitConflict("retirement conflicts with a live binding")
                if op_id in self._retiring:
                    if self._retiring[op_id] != ref:
                        raise CommitConflict("retirement already pending for another version")
                    pending.add(op_id)
            known = not pending and self._ops.issuperset(expected)
            self._retiring.update(expected)
            self._active.update(dict.fromkeys(expected, 1))
        submitted = success = False
        try:
            targets, intents = self._retire_keys(expected, expected, known=known)
            submitted = True
            if known:
                self._delete_known(targets)
            else:
                self._delete_existing(targets)
            self._delete_known(intents)
            success = True
        finally:
            with self._lock:
                for op_id in expected:
                    del self._active[op_id]
                    if success or (not submitted and op_id not in pending):
                        del self._retiring[op_id]
                    if submitted and self._verified_writes is not None:
                        self._verified_writes.pop(op_id, None)
                    if submitted and self._cached_versions is not None:
                        self._cached_versions.pop(op_id, None)
                    if success and self._bindings is not None and op_id.startswith(_BOUND_PREFIX):
                        logical = op_id.split(":", 3)[2]
                        if self._bindings.get(logical) == op_id:
                            self._bindings[logical] = None
                if success:
                    self._ops.difference_update(expected)
            if self._profile:
                self._profile.add(discard_batch_groups=1, discard_batch_ops=len(expected),
                                  discard_batch_failed=int(not success), discard_batch_retries=len(pending),
                                  discard_batch_ns=perf_counter_ns() - start)

    def _discard_group(self, op_ids):
        targets, live_intents = self._retire_keys(op_ids)
        if targets:
            self._delete_existing(targets)
            self._delete_known(live_intents)
        self._ops.difference_update(op_ids)
        if self._verified_writes is not None:
            for op_id in op_ids:
                self._verified_writes.pop(op_id, None)
        if self._profile:
            self._profile.add(close_batch_groups=1, close_batch_ops=len(op_ids))

    def close(self, *, batch_size=1):
        if type(batch_size) is not int or not 1 <= batch_size <= PrivateRequest.max_close_batch_size:
            raise ValueError("close batch_size must be in [1, 500]")
        with self._lock:
            if self._retired:
                return
            self._require_mutable()
            if self._active:
                raise BufferError("private request still has active accesses")
            self._closed = True
            ops = tuple(self._ops)
            if batch_size == 1:
                for op_id in ops:
                    self._discard(op_id)
            else:
                if self._cached_versions is not None:
                    self._cached_versions.clear()
                for offset in range(0, len(ops), batch_size):
                    self._discard_group(ops[offset:offset + batch_size])
            self._retiring.clear()
            self._bindings = None


def _handoff_reservation(source, fence):
    reservation = {"source": source, "digest": fence["offer_digest"]}
    if fence.get("links"):
        reservation["links"] = fence["links"]
    return reservation


class _HandoffOffer:
    def __init__(self, ticket, owner, shards, metadata, parent_ticket):
        store = self.store = owner.store
        self.ticket = ticket
        ticket_hash = _identifier(ticket)
        self.owner_key = store._parent._key("handoff-owner", ticket)
        if store._closed or store._sealed_ticket not in (None, ticket_hash):
            raise CommitConflict("source already retired or sealed for a different ticket")
        if store._active or store._retiring:
            raise BufferError("drain source accesses before sealing")
        if not isinstance(metadata, dict) or not isinstance(shards, Mapping):
            raise TypeError("handoff requires JSON metadata and a shard mapping")
        roles = {}
        for role, ref in shards.items():
            _identifier(role)
            store._check_ref(ref)
            roles[role] = ref.to_dict()
        self.refs = list(dict.fromkeys(shards.values()))
        record = {"source": store._source_scope, "shards": roles, "metadata": metadata}
        if parent_ticket is not None:
            if parent_ticket == ticket:
                raise ValueError("request root cannot be its own child")
            record["parent_ticket"] = _identifier(parent_ticket)
        self.payload = _encode(record)
        self.previous = store._sealed_ticket, store._pending_fence
        self.fence = {"state": "sealed", "ticket": ticket_hash, "ops": sorted(store._ops),
                      "offer_digest": _digest(self.payload)}
        if len(self.refs) > _NATIVE_GET_LIMIT:
            self.fence["links"] = (len(self.refs) + _NATIVE_GET_LIMIT - 1) // _NATIVE_GET_LIMIT
        self.reservation = _handoff_reservation(store._source_scope, self.fence)
        if store._pending_fence is not None and store._pending_fence != self.fence:
            raise CommitConflict("retry the original handoff bytes")

    def restore(self):
        self.store._sealed_ticket, self.store._pending_fence = self.previous

    def write(self):
        parent = self.store._parent
        keys = sorted(r.key for r in self.refs)
        if self.fence.get("links"):
            links = parent._handoff_links(self.ticket, self.fence["links"])
            for i, link in enumerate(links):
                chunk = keys[i * _NATIVE_GET_LIMIT:(i + 1) * _NATIVE_GET_LIMIT]
                value = _encode({"digest": _digest(_encode(chunk))})
                parent._writer.set_immutable(link, value, durable=parent.durable, dependencies=chunk)
                parent._handoff_readback([(link, value)])
            keys = links
        key = parent._key("handoff-offer", self.ticket)
        parent._writer.set_immutable(key, self.payload, durable=parent.durable, dependencies=keys)
        return key, self.payload


class PrivateRequest:
    max_close_batch_size = 500

    def __init__(self, store, secret):
        self.store = store
        self.secret = secret

    def put(self, op_id, data):
        return self.store.put(op_id, data)

    def put_batch(self, items, *, executor=None):
        return self.store.put_batch(items, executor=executor)

    def discard(self, ref):
        self.store.discard(ref)

    def discard_batch(self, refs):
        self.store.discard_batch(refs)

    def close(self, *, batch_size=1):
        """Call after handoff and all local and remote consumers have drained."""
        self.store.close(batch_size=batch_size)


    def seal_handoff(self, ticket, shards, metadata, *, parent_ticket=None):
        """Freeze the source owner and publish an immutable private snapshot."""
        self.store._parent.seal_handoffs({ticket: (self, shards, metadata)}, parent_ticket=parent_ticket)

    def cancel_handoff(self, ticket):
        """Return false if decode already won the claim/cancel race."""
        with self.store._lock:
            self._check_ticket(ticket)
            parent = self.store._parent
            owner_key = parent._key("handoff-owner", ticket)
            fence, reservation = parent._owner_records(self.store._fence_key, owner_key)
            pending = self.store._pending_fence
            if pending is not None:
                expected = _handoff_reservation(self.store._source_scope, pending)
                if (fence is not None and fence != pending) or (reservation is not None and reservation != expected):
                    raise CommitConflict("source ownership changed during sealing")
                if fence is None:
                    retired, = parent._owner_records(self.store._retired_key)
                    if retired is not None:
                        if retired != {"ticket": self.store._sealed_ticket} or reservation != expected:
                            raise CommitConflict("source already retired under another handoff")
                        self.store._pending_fence = None
                        self.store._closed = self.store._retired = True
                        return parent.handoff_status(ticket) == "cancelled"
                    self.store._checked_record(self.store._fence_key, pending)
                fence = pending
            if fence is not None:
                if fence.get("state") != "sealed" or fence.get("ticket") != self.store._sealed_ticket:
                    raise CommitConflict("conflicting handoff fence")
                expected = _handoff_reservation(self.store._source_scope, fence)
                if reservation is None:
                    parent._checked_record(owner_key, expected)
                    reservation = expected
                elif reservation != expected:
                    raise CommitConflict("ticket reserved for a different source or snapshot")
                self.store._pending_fence = None
            if reservation is None or reservation["source"] != self.store._source_scope:
                raise CommitConflict("ticket belongs to another source")
            key = parent._key("handoff-gate", ticket)
            try:
                parent._checked_record(key, {"state": "cancelled"})
            except CommitConflict:
                return False
            return True

    def _check_ticket(self, ticket):
        if self.store._sealed_ticket != _identifier(ticket):
            raise ValueError("handoff ticket does not belong to this source")

    def finish_handoff(self, ticket):
        """Retire source objects after a winning cancellation or a drained decoder."""
        store = self.store
        parent = store._parent
        with store._lock:
            self._check_ticket(ticket)
            if store._retired:
                return
            if store._pending_fence is not None:
                raise BufferError("retry seal or cancel before retiring an uncertain handoff")
            reservation, = parent._owner_records(parent._key("handoff-owner", ticket))
            owns_ticket = reservation is not None and reservation["source"] == store._source_scope
            status = parent.handoff_status(ticket) if owns_ticket else None
            if reservation is None or (owns_ticket and status not in
                                       ("acked", "aborted", "cancelled", "adopted", "released")):
                raise BufferError("handoff has no terminal receipt")
            if store._active:
                raise BufferError("source has active readers")
            store._closed = True
            if status in ("adopted", "released"):
                store._finish_adopted()
                return
            if owns_ticket:
                parent._delete_offer(ticket, reservation.get("links", 0))
            ops = tuple(store._ops)
            for start in range(0, len(ops), self.max_close_batch_size):
                store._discard_group(ops[start:start + self.max_close_batch_size])
            store._checked_record(store._retired_key, {"ticket": _identifier(ticket)})
            store._delete_existing([store._fence_key])
            store._bindings = None
            store._retired = True


class _Claims:
    def __init__(self):
        self.session_id = uuid.uuid4().hex
        self._pid = os.getpid()
        self.lock = threading.Lock()
        self.claims = {}

    def check_process(self):
        if self._pid != os.getpid():
            raise RuntimeError("handoff authority cannot be inherited after fork")

    def remove(self, claim):
        with self.lock:
            if self.claims.get(claim.ticket) is claim:
                del self.claims[claim.ticket]


class _SnapshotReader:
    def __init__(self, store, refs):
        self._store = store
        self._allowed = frozenset(refs)

    def cached_read_version(self, ref):
        if ref not in self._allowed:
            raise ValueError("shard outside claimed snapshot")
        return self._store.cached_read_version(ref)

    def acquire_cached_read_guard(self, ref):
        if ref not in self._allowed:
            raise ValueError("shard outside claimed snapshot")
        return self._store.acquire_cached_read_guard(ref)

    def read_into_host_cache(self, ref, registration, offset):
        if ref not in self._allowed:
            raise ValueError("shard outside claimed snapshot")
        return self._store.read_into_host_cache(ref, registration, offset)

    def _checked_refs(self, refs):
        refs = list(refs)
        if any(ref not in self._allowed for ref in refs):
            raise ValueError("shard outside claimed snapshot")
        return refs

    @property
    def worker_read_enabled(self):
        return self._store.worker_read_enabled

    @property
    def worker_preauthorize(self):
        return self._store.worker_preauthorize

    def prepare_worker_reads(self, refs):
        refs = self._checked_refs(refs)
        if not refs:
            return 0
        guard = self._store.acquire_cached_read_guard(refs[0])
        try:
            return self._store.prepare_worker_reads(refs)
        finally:
            guard.release()

    def release_worker_reads(self, refs=None):
        self._store.release_worker_reads(self._allowed if refs is None else self._checked_refs(refs))

    def acquire_reads(self, refs):
        return self._store.acquire_reads(self._checked_refs(refs))

    def acquire_reads_with_stats(self, refs):
        return self._store.acquire_reads_with_stats(self._checked_refs(refs))

    @property
    def packed_intervals(self):
        return self._store.packed_intervals

    @property
    def integrity_mode(self):
        return self._store.integrity_mode

    @property
    def integrity_sample_bps(self):
        return self._store.integrity_sample_bps

    def is_sampled(self, ref):
        self._checked_refs([ref])
        return self._store.is_sampled(ref)

    def requires_full_verification(self, ref):
        self._checked_refs([ref])
        return self._store.requires_full_verification(ref)

    def sparse_read_scratch(self, ranges):
        return self._store.sparse_read_scratch(ranges)

    def sparse_read_granularity(self, ref):
        self._checked_refs([ref])
        return self._store.sparse_read_granularity(ref)

    def acquire_sparse_reads(self, items):
        items = [(ref, ranges) for ref, ranges in items]
        self._checked_refs(ref for ref, _ in items)
        return self._store.acquire_sparse_reads(items)

    def acquire_read(self, ref):
        if ref not in self._allowed:
            raise ValueError("shard outside claimed snapshot")
        return self._store.acquire_read(ref)

    @property
    def rh2d_mode(self):
        return self._store.rh2d_mode

    @property
    def supports_request_affinity(self):
        return self._store.supports_request_affinity

    def acquire_device_read(self, ref):
        if ref not in self._allowed:
            raise ValueError("shard outside claimed snapshot")
        return self._store.acquire_device_read(ref)

    @property
    def device_read_policy(self):
        return self._store.device_read_policy

    @property
    def device_gather_limit(self):
        return self._store.device_gather_limit

    def gather_device_batch(self, items, destination, *, stream):
        items = [(ref, spans) for ref, spans in items]
        if any(ref not in self._allowed for ref, _ in items):
            raise ValueError("shard outside claimed snapshot")
        return self._store.gather_device_batch(items, destination, stream=stream)

    def prefetch(self, ref, *, executor):
        if ref not in self._allowed:
            raise ValueError("shard outside claimed snapshot")
        return self._store.prefetch(ref, executor=executor)

    @property
    def window_bytes(self):
        return self._store.window_bytes

    @property
    def window_used(self):
        return self._store.window_used


class ClaimedHandoff:
    def __init__(self, parent, ticket, claimant, registry, parent_id=None):
        self._parent = parent
        self._parent_id = parent_id
        self._registry = registry
        self.ticket = ticket
        self.claimant = claimant
        self._gate = {"state": "claimed", "claimant": _identifier(claimant), "session": registry.session_id}
        self._lock = threading.Lock()
        self._verdict = None
        self._adoption = None
        self.store = None

    def _parse(self, offer, end, reservation):
        p = self._parent
        if end is not None:
            raise CommitConflict("handoff already concluded")
        if offer is None:
            raise KeyError("handoff has no live offer")
        if offer.get("parent_ticket") != self._parent_id:
            raise CommitConflict("handoff belongs to a different request root")
        source = offer["source"]
        self._source = _PrivateStore(p, source)
        self._links = reservation.get("links", 0) if reservation else 0
        expected = _handoff_reservation(source, {"offer_digest": _digest(_encode(offer)), "links": self._links})
        if reservation != expected:
            raise CommitConflict("handoff offer differs from the owner's reservation")
        shards = {role: ObjectRef.from_dict(record) for role, record in offer["shards"].items()}
        for ref in shards.values():
            self._source._check_ref(ref)
        count = len({ref.key for ref in shards.values()})
        if self._links != (0 if count <= _NATIVE_GET_LIMIT else (count + _NATIVE_GET_LIMIT - 1) // _NATIVE_GET_LIMIT):
            raise CommitConflict("handoff dependencies do not match the offered snapshot")
        if not isinstance(offer["metadata"], dict):
            raise ValueError("invalid handoff metadata")
        self._digest = reservation["digest"]
        self.shards = MappingProxyType(shards)
        self.metadata = offer["metadata"]

    @property
    def adoption_started(self):
        """A missing local result may still require adopt() and release() instead of abort()."""
        with self._lock:
            return self._verdict == "adopted"

    @property
    def adoption_pending(self):
        """Only the same adopt() may reconcile a possibly published transfer."""
        with self._lock:
            return self._verdict == "adopted" and not self._adoption._confirmed

    def adopt(self):
        """Transfer cleanup to this live receiver, preserving its existing read guards."""
        return self._parent.adopt_handoffs([self])[self.ticket]

    def _finish(self, verdict):
        self._registry.check_process()
        with self._lock:
            if self._verdict not in (None, verdict):
                raise CommitConflict("receiver already selected another handoff outcome")
            with self._source._lock:
                if self._source._active:
                    raise BufferError("drain snapshot DMA and release read leases before acknowledging")
                self._source._closed = True
            self._verdict = verdict
            self.store.release_worker_reads()
            if self._adoption is not None:
                self._adoption._drop_refs()
                self._adoption = None
            self._parent._checked_record(self._parent._key("handoff-end", self.ticket),
                                         {"state": verdict, "claimant": self._gate["claimant"]})
            self._registry.remove(self)

    def ack(self):
        self._finish("acked")

    def abort(self):
        self._finish("aborted")


class AdoptedHandoff:
    """Single-session read-only owner of a sealed source. Explicitly drain and release."""

    def __init__(self, claim):
        self._claim = claim
        self.ticket = claim.ticket
        self.store = claim.store
        self.shards = claim.shards
        self.metadata = claim.metadata
        self._holds = []
        self._confirmed = False
        self._released = False

    def _drop_refs(self):
        while self._holds:
            self._holds[-1].release()
            self._holds.pop()

    def _check_fence(self, fence):
        if (not fence or fence.get("state") != "sealed" or fence.get("ticket") != _identifier(self.ticket)
                or fence.get("links", 0) != self._claim._links
                or fence.get("offer_digest") != self._claim._digest or not isinstance(fence.get("ops"), list)):
            raise CommitConflict("source fence does not match the offered snapshot")
        ops = set(fence["ops"])
        if (any(type(op) is not str or not op for op in ops)
                or any(ref.op_id not in ops for ref in self.shards.values())):
            raise CommitConflict("incomplete sealed source inventory")
        self._claim._source._ops = ops

    @staticmethod
    def _retain_many(parent, holders):
        fences = parent._owner_records(*(h._claim._source._fence_key for h in holders))
        owners, controls = {}, []
        for held, fence in zip(holders, fences, strict=True):
            held._drop_refs()
            held._check_fence(fence)
            controls.extend((parent._key("handoff-offer", held.ticket), held._claim._source._fence_key))
            controls.extend(parent._handoff_links(held.ticket, held._claim._links))
            for ref in held.shards.values():
                if owners.setdefault(ref.key, held) is not held:
                    raise CommitConflict("private payload belongs to two scopes")
        keys = list(owners)
        try:
            for offset in range(0, len(keys), _NATIVE_GET_LIMIT):
                batch = keys[offset:offset + _NATIVE_GET_LIMIT]
                failed = set(parent._reader.increase_refs(batch))
                groups = {}
                for key in batch:
                    if key not in failed:
                        groups.setdefault(owners[key], []).append(key)
                for held, group in groups.items():
                    held._holds.append(LogicalRef(parent._reader, {}, group))
                if failed:
                    if failed < set(batch):
                        raise PrefixUnavailableError(holders[0].ticket)
                    raise RuntimeError("incomplete logical reference acquisition")
            parent._validate_retained(holders[0].ticket, keys + controls)
        except BaseException:
            with ExitStack() as rollback:
                for held in holders:
                    rollback.callback(held._drop_refs)
            raise

    @staticmethod
    def _drop_many(parent, holders):
        refs = [ref for h in holders for ref in h._holds]
        with ExitStack() as locks:
            for ref in sorted(refs, key=id):
                locks.enter_context(ref._lock)
            entries = ((key, ref) for ref in refs for key in ref._keys)
            while chunk := list(islice(entries, _NATIVE_GET_LIMIT)):
                batch = [key for key, _ in chunk]
                if len(set(batch)) != len(batch):
                    raise CommitConflict("private payload belongs to two scopes")
                try:
                    failed = set(parent._reader.decrease_refs(batch))
                    if not failed.issubset(batch):
                        raise RuntimeError("unexpected reference release response")
                except Exception as exc:
                    raise IncompleteRelease(chunk[0][1]) from exc
                dropped = set(batch) - failed
                for ref in {id(ref): ref for _, ref in chunk}.values():
                    ref._keys = [k for k in ref._keys if k not in dropped]
                if parent._profile:
                    parent._profile.add(handoff_decrease_calls=1, handoff_decrease_keys=len(batch))
                if failed:
                    raise IncompleteRelease(next(ref for key, ref in chunk if key in failed))
        for held in holders:
            held._holds.clear()

    def release(self):
        """Retry on this handle after any uncertain retirement. Never infer a drain from time."""
        self._claim._parent.release_adopted_handoffs([self])
