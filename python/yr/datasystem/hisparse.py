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
import struct
import tempfile
import threading
import uuid
import weakref
from bisect import bisect_right
from collections import Counter
from collections.abc import Mapping
from concurrent.futures import CancelledError, Future, ThreadPoolExecutor
from contextlib import ExitStack, contextmanager
from copy import copy
from dataclasses import dataclass, field
from functools import partial
from numbers import Integral
from pathlib import Path
from time import perf_counter_ns, sleep
from types import MappingProxyType
from typing import Optional


_DATA_RECEIPT_SECRET = re.compile(r"dr1-[0-9a-f]{32}")
_DIGEST = re.compile(r"[0-9a-f]{64}")
_MAX_CHUNKS = 4096
_MAX_CHUNK_BYTES = (1 << 63) - 1
_DIGEST_BYTES = hashlib.sha256().digest_size
_STAGED_ID = re.compile(r"prefix-shard/([0-9a-f]{64}/[0-9a-f]{32})/[0-9a-f]{64}")
_logger = logging.getLogger(__name__)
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
    digest: Optional[str]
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


@dataclass(frozen=True, init=False)
class PageSlice:
    """A logical page of an immutable parent. Only HSP3 stores a page digest."""
    __slots__ = ("parent", "offset", "size", "digest")
    parent: ObjectRef
    offset: int
    size: int
    digest: Optional[str]

    def __init__(self, parent, offset, size, digest=None):
        if (type(parent) is not ObjectRef or type(size) is not int or type(offset) is not int
                or not 0 < size < parent.size <= _PACKED_BYTES or parent.size % size
                or parent.size // size > 1024 or offset % size or not 0 <= offset <= parent.size - size
                or (digest is not None and (not isinstance(digest, str) or not _DIGEST.fullmatch(digest)))):
            raise ValueError("invalid extent page")
        object.__setattr__(self, "parent", parent)
        object.__setattr__(self, "offset", offset)
        object.__setattr__(self, "size", size)
        object.__setattr__(self, "digest", digest)

    @property
    def key(self):
        return f"{self.parent.key}#{self.offset}+{self.size}"

    @property
    def op_id(self):
        return self.parent.op_id


def _physical(ref):
    return ref.parent if type(ref) is PageSlice else ref


def _role_axis(name):
    first, sep, rest = name.partition("/")
    if sep and first.isascii() and first.isdecimal() and str(int(first)) == first:
        return ("", "/" + rest), int(first)
    stem, sep, last = name.rpartition("/")
    if last.isascii() and last.isdecimal() and str(int(last)) == last:
        return (stem + sep, ""), int(last)
    return None, 0


def _page_digest(digests, slot):
    if digests is None:
        return None
    pos = slot * _DIGEST_BYTES
    return digests[pos:pos + _DIGEST_BYTES].hex()


class _SlicePermissions:
    def __init__(self, singles, runs, *, bitmap=False):
        self.singles = frozenset(singles)
        self.parents = {}
        self.bitmap = bitmap
        for ref, start, size, count, digests in runs:
            if bitmap:
                if digests is not None:
                    raise ValueError("page digests require explicit permissions")
                key = ref, size
                self.parents[key] = self.parents.get(key, 0) | (((1 << count) - 1) << (start // size))
            else:
                self.parents.setdefault(ref, []).append((start, start + size * count, size, digests))

    def __contains__(self, ref):
        if type(ref) is not PageSlice:
            return ref in self.singles
        if self.bitmap:
            bits = self.parents.get((ref.parent, ref.size), 0)
            return ref.digest is None and bool(bits & (1 << (ref.offset // ref.size)))
        for start, end, size, digests in self.parents.get(ref.parent, ()):
            delta = ref.offset - start
            if ref.size == size and delta >= 0 and ref.offset + size <= end and delta % size == 0:
                if digests is None:
                    return ref.digest is None
                if ref.digest == _page_digest(digests, delta // size):
                    return True
        return False


class _SliceTable(Mapping):
    """One role interval per run. No dictionary entry or ObjectRef per logical page."""

    _header = struct.Struct(">4sII")
    _run = struct.Struct(">IIIII")  # parent number, name length, offset, stride, pages

    @classmethod
    def pack(cls, entries):
        physical, grouped = {}, {}
        magic = None
        for role, (store, ref) in entries.items():
            if not isinstance(role, str) or not role or role.startswith("\0"):
                raise ValueError("invalid request role")
            if type(ref) is PageSlice:
                if type(store) is not _PrivateStore:
                    raise ValueError("extents require a private source")
                version = b"HSP4" if ref.digest is None else b"HSP3"
                if magic is not None and magic != version:
                    raise ValueError("mixed extent digest formats")
                magic = version
                grouped.setdefault((store, ref.parent), []).append((ref.offset, role, ref))
            else:
                physical[role] = store, ref
        runs = bytearray()
        for number, ((store, parent), pages) in enumerate(sorted(grouped.items(), key=lambda x: x[0][1].key)):
            physical[f"\0{number}"] = store, parent
            pages.sort(key=lambda row: (row[0], row[1]))
            i = 0
            while i < len(pages):
                start, name, ref = pages[i]
                axis, ordinal = _role_axis(name)
                j = i + 1
                while axis and j < len(pages):
                    offset, role, page = pages[j]
                    if (page.size != ref.size or offset != start + (j - i) * ref.size
                            or role != f"{axis[0]}{ordinal + j - i}{axis[1]}"):
                        break
                    j += 1
                raw = name.encode()
                runs.extend(cls._run.pack(number, len(raw), start, ref.size, j - i))
                runs.extend(raw)
                if magic == b"HSP3":
                    for _, _, page in pages[i:j]:
                        runs.extend(bytes.fromhex(page.digest))
                i = j
        return physical, (magic, runs) if magic else None

    @classmethod
    def wrap(cls, payload, directory):
        magic, runs = directory
        return cls._header.pack(magic, len(payload), len(runs)) + payload + runs

    @classmethod
    def unpack(cls, payload):
        if not payload.startswith((b"HSP3", b"HSP4")):
            return payload, None
        if len(payload) < cls._header.size:
            raise ValueError("short extent header")
        magic, size, length = cls._header.unpack_from(payload)
        end = cls._header.size + size
        if not length or end + length != len(payload) or payload[cls._header.size:cls._header.size + 4] != b"HSP2":
            raise ValueError("invalid extent directory")
        return payload[cls._header.size:end], (magic, payload[end:])

    def __init__(self, physical, directory, private, *, bitmap=False, fast_index=False):
        magic, data = directory
        legacy = magic == b"HSP3"
        self._singles = {name: ref for name, ref in physical.items() if not name.startswith("\0")}
        self.physical = tuple(dict.fromkeys(physical.values()))
        self._axes = {}
        self._length = len(self._singles)
        parents = {ref for refs in private.values() for ref in refs}
        strides, permissions = {}, []
        pos = 0
        while pos < len(data):
            if pos + self._run.size > len(data):
                raise ValueError("truncated extent directory")
            number, width, offset, size, count = self._run.unpack_from(data, pos)
            pos += self._run.size
            parent = physical.get(f"\0{number}")
            end = pos + width + (_DIGEST_BYTES * count if legacy else 0)
            if (end > len(data) or not width or not 0 < count <= 1024 or parent not in parents
                    or not size or offset + count * size > parent.size
                    or strides.setdefault(number, size) != size):
                raise ValueError("invalid extent run")
            name = data[pos:pos + width].decode()
            digests = data[pos + width:end] if legacy else None
            pos = end
            first = PageSlice(parent, offset, size, _page_digest(digests, 0))
            permissions.append((parent, offset, size, count, digests))
            axis, ordinal = _role_axis(name)
            if name.startswith("\0") or (axis is None and count != 1):
                raise ValueError("invalid extent role")
            if axis is None:
                if name in self._singles:
                    raise ValueError("duplicate extent role")
                self._singles[name] = first
            else:
                self._axes.setdefault(axis, []).append((ordinal, ordinal + count, parent, offset, size, digests))
            self._length += count
        if len(strides) != sum(name.startswith("\0") for name in physical):
            raise ValueError("unreachable extent")
        for axis, runs in self._axes.items():
            runs.sort(key=lambda row: row[0])
            if any(a[1] > b[0] for a, b in zip(runs, runs[1:])):
                raise ValueError("overlapping roles")
            self._axes[axis] = tuple(row[0] for row in runs), runs
        self._fast_index = fast_index and not legacy
        self._one_axis = None
        if self._fast_index and len(self._axes) == 1:
            (prefix, suffix), item = next(iter(self._axes.items()))
            self._one_axis = (prefix, suffix, item)
        if any(self._find(name) is not None for name in self._singles):
            raise ValueError("duplicate logical page")
        singles = (v for v in self._singles.values() if type(v) is ObjectRef)
        self.allowed = _SlicePermissions(singles, permissions, bitmap=bitmap and not legacy)

    def _find(self, name):
        if self._one_axis is not None:
            prefix, suffix, item = self._one_axis
            if not name.startswith(prefix) or not name.endswith(suffix):
                return None
            number = name[len(prefix):len(name) - len(suffix)]
            if not number.isascii() or not number.isdecimal() or (len(number) > 1 and number[0] == "0"):
                return None
            ordinal = int(number)
        else:
            axis, ordinal = _role_axis(name)
            item = self._axes.get(axis)
        if item:
            i = bisect_right(item[0], ordinal) - 1
            if i >= 0 and ordinal < item[1][i][1]:
                return item[1][i], ordinal - item[1][i][0]
        return None

    def __contains__(self, name):
        return name in self._singles or self._find(name) is not None

    def __len__(self):
        return self._length

    def __iter__(self):
        yield from self._singles
        for (prefix, suffix), (_, runs) in self._axes.items():
            for first, end, *_ in runs:
                for q in range(first, end):
                    yield f"{prefix}{q}{suffix}"

    def __getitem__(self, name):
        if name in self._singles:
            return self._singles[name]
        match = self._find(name)
        if match is None:
            raise KeyError(name)
        (_, _, parent, offset, size, digests), i = match
        offset += i * size
        if not self._fast_index:
            return PageSlice(parent, offset, size, _page_digest(digests, i))
        # HSP4 validated the parent, stride, first slot and end of this immutable run at admission.
        page = object.__new__(PageSlice)
        object.__setattr__(page, "parent", parent)
        object.__setattr__(page, "offset", offset)
        object.__setattr__(page, "size", size)
        object.__setattr__(page, "digest", None)
        return page

    def parent_for(self, name):
        if name in self._singles:
            return _physical(self._singles[name])
        match = self._find(name)
        if match is None:
            raise KeyError(name)
        return match[0][2]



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
        if type(start) is not int or type(length) is not int:
            if any(isinstance(n, bool) or not isinstance(n, Integral) for n in (start, length)):
                raise ValueError("expected integer byte range")
            start, length = int(start), int(length)
        if start < 0 or length < 1 or start + length > ref.size:
            raise ValueError("sparse range outside object")
        intervals.append((start, start + length))
    if not intervals:
        raise ValueError("empty sparse read")
    if len(intervals) == 1:
        return intervals
    intervals.sort()
    return _merge_intervals(intervals)


def _verify_slice(ref, view, offset, length):
    if view.nbytes != length:
        raise ValueError("short sparse read")
    chunk = ref.chunk_bytes
    if not chunk:
        if ".m.data3." not in ref.key and ".m.data4." not in ref.key:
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


def _compact_read(plan, buffers, index, stats, grouped=False):
    if len(plan.ranges) == 1:
        buffer = buffers[index]
        return buffer, _verified_part(plan.ref, buffer, *plan.ranges[0])
    packed = getattr(buffers, "compact_view", None)
    if grouped or callable(packed):
        owner = buffers[index] if grouped else packed(index, len(plan.ranges))
        view = (owner.immutable_data() if grouped else memoryview(owner)).cast("B").toreadonly()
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
        self._direct = os.getenv("DS_NATIVE_READ_DIRECT_STATS") == "1"
        self.counts = {} if self._direct else Counter()
        self.lock = threading.Lock()

    def add(self, **samples):
        with self.lock:
            if self._direct:
                counts = self.counts
                for key, value in samples.items():
                    counts[key] = counts.get(key, 0) + value
            else:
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

    def __init__(self, view, release, *, lock=None):
        self.view = view
        self._release = release
        self._lock = lock if lock is not None else threading.Lock()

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
                release, self._release = self._release, None
                release()

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.release()


class _ExtentLoan:
    __slots__ = ("lease", "users", "lock", "ends", "spans")

    def __init__(self, lease):
        self.lease = lease
        self.users = 1
        self.lock = threading.Lock()
        self.ends, self.spans = [], []
        packed = 0
        for start, length in lease.ranges:
            self.ends.append(start + length)
            self.spans.append((start, start + length, packed))
            packed += length

    def page(self, offset, size):
        hi, pos, length = offset + size, None, 0
        ranges = []
        for i in range(bisect_right(self.ends, offset), len(self.ends)):
            start, end, base = self.spans[i]
            if start >= hi:
                break
            lo = max(offset, start)
            if pos is None:
                pos = base + lo - start
            n = min(hi, end) - lo
            ranges.append((lo - offset, n))
            length += n
        if not length:
            raise RuntimeError("missing extent bytes")
        result = ReadLease(self.lease.view[pos:pos + length], self._release_locked, lock=self.lock)
        result.ranges = tuple(ranges)
        self.users += 1
        return result

    def _release_locked(self):
        self.users -= 1
        if not self.users:
            self.lease.release()

    def release(self):
        with self.lock:
            self._release_locked()


def _slice_reads(store, entries, scoped):
    groups, plans, order = {}, [], []
    for entry in entries:
        if scoped:
            scope, ref, ranges = entry
            scope = store._check_read_scope(scope)
        else:
            ref, ranges = entry
            scope = store
        scope._check_ref(ref)
        parent = _physical(ref)
        spans = _requested_intervals(ref, ranges)
        if parent is ref:
            order.append((len(plans), 0, ref.size))
            plans.append((scope, parent, spans))
            continue
        bucket = groups.setdefault((scope, parent), [])
        for index, offsets in bucket:
            if ref.offset not in offsets or offsets[ref.offset] == (ref.size, spans):
                break
        else:
            index, offsets = len(plans), {}
            plans.append((scope, parent, []))
            bucket.append((index, offsets))
        if ref.offset not in offsets:
            offsets[ref.offset] = (ref.size, spans)
            plans[index][2].extend((ref.offset + a, ref.offset + b) for a, b in spans)
        order.append((index, ref.offset, ref.size))
    # Only translate checked half-open page intervals. Reassemble by physical address once per parent.
    for bucket in groups.values():
        for index, _ in bucket:
            scope, parent, spans = plans[index]
            spans.sort()
            plans[index] = (scope, parent, _merge_intervals(spans))
    leases, stats = store._acquire_sparse_reads(plans, scoped=True, physical=True)
    result = []
    with ExitStack() as cleanup:
        loans = []
        for lease in leases:
            loan = _ExtentLoan(lease)
            loans.append(loan)
            cleanup.callback(loan.release)
        try:
            for i, offset, size in order:
                result.append(loans[i].page(offset, size))
        except BaseException:
            for lease in result:
                lease.release()
            raise
    stats.update(extent_read_pages=len(order), extent_read_plans=len(plans))
    if store._profile:
        store._profile.add(extent_read_pages=len(order), extent_read_plans=len(plans))
    return result, stats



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


class _NativeReadBatches:
    """Use spare lanes of a shared session for independent packed reads."""

    def __init__(self, minimum):
        self.limit = int(os.getenv("DS_NATIVE_READ_CONCURRENCY", "1"))
        if not 2 <= self.limit <= 8 or not 0 < minimum <= _PACKED_BYTES:
            raise ValueError("native sharding requires 2 to 8 lanes and a positive threshold <= 64 MiB")
        self.minimum = minimum
        self._busy = threading.Lock()
        self._pool = None

    def close(self):
        if self._pool is not None:
            self._pool.shutdown(wait=True)
            self._pool = None

    def _split(self, batch):
        total = sum(p.size for p in batch)
        lanes = min(self.limit, len(batch), total // self.minimum)
        if lanes <= 1:
            return [batch]
        parts = []
        begin = size = 0
        for pos, plan in enumerate(batch):
            size += plan.size
            if lanes > 1 and size * lanes >= total and total - size >= self.minimum:
                parts.append(batch[begin:pos + 1])
                begin = pos + 1
                total -= size
                lanes = min(lanes - 1, total // self.minimum)
                size = 0
        parts.append(batch[begin:])
        return parts

    def _run(self, store, batches, stats):
        if self._pool is None:
            self._pool = ThreadPoolExecutor(self.limit - 1, thread_name_prefix="ds-read")
        started = perf_counter_ns()
        counters = [store._sparse_stats() for _ in batches]
        pending = []
        try:
            for batch, local in zip(batches[:-1], counters):
                pending.append(self._pool.submit(store._read_interval_batch, batch, local, True))
            last = store._read_interval_batch(batches[-1], counters[-1], True)
            results = [item for future in pending for item in future.result()]
            results.extend(last)
        except BaseException:
            # The caller owns all window reservations and private read guards.
            for future in pending:
                while not future.done():
                    try:
                        future.exception()
                    except BaseException:
                        continue
            raise
        for local in counters:
            for name, value in local.items():
                stats[name] += value
        stats["sparse_parallel_groups"] = stats.get("sparse_parallel_groups", 0) + 1
        stats["sparse_parallel_batches"] = stats.get("sparse_parallel_batches", 0) + len(batches)
        stats["sparse_parallel_wall_ns"] = stats.get("sparse_parallel_wall_ns", 0) + perf_counter_ns() - started
        return results

    def read(self, store, batches, stats):
        if not self._busy.acquire(blocking=False):
            return None
        try:
            if len(batches) == 1:
                batches = self._split(batches[0])
                if len(batches) == 1:
                    return None
            results = []
            for start in range(0, len(batches), self.limit):
                group = batches[start:start + self.limit]
                if len(group) == 1:
                    results.extend(store._read_interval_batch(group[0], stats, True))
                else:
                    results.extend(self._run(store, group, stats))
            return results
        finally:
            self._busy.release()


class _RowIndex:
    """Derived page map for one layer. The framework serializes logical page replacement."""

    def __init__(self, store, domain, page_rows):
        self._store = store
        self._domain = domain
        self._table = domain.table(page_rows)
        self.batch_history = (os.getenv("DS_NATIVE_READ_INSTALL_SLICES") == "1"
                              and hasattr(self._table, "install_slices"))
        self.history_batches = 0

    def install_history(self, pages, owner, refs, masks):
        """Install fresh transferred slices. False requests scalar fallback, exceptions invalidate the index."""
        if not self.batch_history or not pages or len(pages) != len(refs) or len(pages) != len(masks):
            return False
        scope = self._store._check_read_scope(owner)
        if type(scope) is not _GrantedStore or any(type(ref) is not PageSlice for ref in refs):
            return False
        if scope._reads.row_domain is not self._domain or len(set(pages)) != len(pages):
            return False
        with scope._lock:
            if scope._closed:
                raise ValueError("private request closed")
            scope._require_mutable()
            groups = []
            last = None
            for i, ref in enumerate(refs):
                scope._check_ref(ref)
                parent = ref.parent
                if last is not parent or ref.size != refs[i - 1].size or i - groups[-1][0] == 1024:
                    if parent.chunk_bytes or scope.requires_full_verification(parent):
                        return False
                    groups.append((i, parent))
                    last = parent
            for k, (start, parent) in enumerate(groups):
                end = groups[k + 1][0] if k + 1 < len(groups) else len(pages)
                size = refs[start].size
                grant = scope._index_grant(self._domain, (parent.key, size), parent, size)
                self._table.install_slices(grant, pages[start:end], [r.offset for r in refs[start:end]],
                                           masks[start:end])
                self.history_batches += 1
        return True

    def set(self, page_id, owner, ref, valid_mask):
        try:
            scope = self._store._check_read_scope(owner)
            if type(ref) in (ObjectRef, PageSlice) and valid_mask:
                parent = _physical(ref)
                if not parent.chunk_bytes and not scope.requires_full_verification(parent):
                    if type(scope) is HiSparseStore:
                        scope._check_ref(ref)
                        if scope._public_rows is None:
                            scope._public_rows = self._domain.scope()
                        grant = scope._public_rows.parent(ref.key, ref.size, ref.size)
                        self._table.set(page_id, grant, 0, valid_mask)
                        return True
                    if scope._index_page(self._table, page_id, ref, valid_mask):
                        return True
        except BaseException:
            self.erase(page_id)
            raise
        self.erase(page_id)
        return False

    @property
    def storage_bytes(self):
        """Table chunk payload, excluding shared grants, container overhead and allocator slack."""
        return self._table.storage_bytes

    def set_local(self, page_id, valid_mask):
        self._table.set(page_id, None, 0, valid_mask)

    def append_local(self, page_ids, valid_masks):
        """Extend existing local masks atomically. False leaves the entire table unchanged."""
        append = getattr(self._table, "append_local", None)
        return append is not None and append(page_ids, valid_masks)

    def erase(self, page_id):
        self._table.erase(page_id)

    def clear(self):
        self._table.clear()


class _IndexedLease(ReadLease):
    def release(self):
        with self._lock:
            if self._release is not None:
                self.view.release()
                self.spans = None
                release, self._release = self._release, None
                release()


class _IndexedTicket:
    def __init__(self, pool, job, size, span_view, trace):
        self._pool, self._job, self._size = pool, job, size
        self._span_view, self._trace = span_view, trace
        self._lock = threading.Lock()

    def _take(self):
        with self._lock:
            job, self._job = self._job, None
            return job

    def done(self):
        """Non-blocking scheduling hint. The caller must still consume or close the ticket."""
        with self._lock:
            return self._job is None or self._job.ready()

    def result(self):
        job = self._take()
        if job is None:
            raise RuntimeError("Indexed read ticket already consumed")
        pool, size = self._pool, self._size
        profile = pool._profile
        view = None
        accepted = False
        try:
            start = perf_counter_ns() if profile else 0
            (batch, status, buffer, read_ns), a, b, cpu = job.wait()
            received = perf_counter_ns() if profile else 0
            if batch is None:
                if profile:
                    profile.add(read_index_async_declines=1)
                return None
            if status.is_error():
                raise RuntimeError(status.to_string())
            plan = batch.plan
            view = memoryview(buffer).cast("B").toreadonly()
            if len(view) != size or plan.size != size:
                raise ValueError("Incomplete asynchronous indexed read")
            lease = _IndexedLease(view, partial(pool.retire_indexed, size, job))
            lease.spans = memoryview(plan) if self._span_view else plan.spans
            lease.copied = plan.copied
            lease.indexed_count, lease.indexed_pages = batch.count, batch.pages
            lease.async_times_ns, lease.async_cpu_ns = (a, b), cpu
            if profile:
                extra = getattr(plan, "extra_bytes", 0)
                profile.add(read_native_calls=1, read_native_keys=batch.keys, read_native_ns=read_ns,
                            read_native_row_batches=1, read_native_row_keys=batch.keys, read_native_row_pages=batch.pages,
                            read_native_row_intervals=plan.intervals, read_native_row_bytes=size,
                            read_index_batches=1, read_index_keys=batch.keys, read_index_pages=batch.pages,
                            read_index_intervals=plan.intervals, read_index_bytes=size,
                            read_index_unique_bytes=size - extra, read_index_extra_bytes=extra,
                            read_index_saved_intervals=getattr(plan, "saved_intervals", 0),
                            read_index_scopes=batch.scopes, read_index_misses=batch.count,
                            read_index_plan_ns=b - a - read_ns, read_index_native_ns=read_ns,
                            read_index_result_ns=perf_counter_ns() - received, read_index_fused_calls=1,
                            read_index_async_calls=1, read_index_async_wait_ns=received - start,
                            read_index_async_cpu_ns=cpu, read_native_client_calls=1,
                            read_native_client_ranges=plan.intervals, read_native_client_bytes=size,
                            **(plan.phase_ns if self._trace else {}))
            accepted = True
            return lease
        except BaseException:
            if profile:
                profile.add(read_native_client_failures=1)
            raise
        finally:
            if not accepted:
                if view is not None:
                    view.release()
                pool.retire_indexed(size, job, abandoned=True)

    def close(self):
        job = self._take()
        if job is not None:
            self._pool.retire_indexed(self._size, job, abandoned=True)

    def __del__(self):
        self.close()


class _ReadPool:
    def __init__(self, window, profile, *, shard_bytes=0):
        self.parallel = _NativeReadBatches(shard_bytes) if shard_bytes else None
        self._window = window
        self._profile = profile
        self._pending = {}
        self._active_plans = 0
        self._lock = threading.Lock()
        self._draining = False
        self._mapping_cache = None
        self.row_domain = None
        self._lanes = None
        self._reap_lock = threading.Lock()
        self.lane_stats = os.getenv("DS_NATIVE_READ_LANE_STATS") == "1"
        self._retire_depth = int(os.getenv("DS_NATIVE_READ_RETIRE_DEPTH", "0"))
        if not 0 <= self._retire_depth <= 64:
            raise ValueError("Expected 0..64 queued retirements")
        self._retiring = []
        owner = os.getenv("DS_NATIVE_READ_OWNER_RETIRE", "1")
        if owner not in ("0", "1"):
            raise ValueError("Expected DS_NATIVE_READ_OWNER_RETIRE=0 or 1")
        self._owner_retire = owner == "1"
        count = int(os.getenv("DS_NATIVE_READ_ASYNC_THREADS", "0"))
        if not 0 <= count <= 8:
            raise ValueError("Expected 0..8 native readers")
        cpus = os.getenv("DS_NATIVE_READ_ASYNC_CPUS", "") if count else ""
        self.async_cpus = [int(c) for c in cpus.split(",")] if cpus else [-1] * count
        if cpus and (len(set(self.async_cpus)) != count or len(self.async_cpus) != count or min(self.async_cpus) < 0):
            raise ValueError("Expected one distinct CPU per native reader")

    def readers(self, backend):
        with self._lock:
            if self._draining:
                raise BufferError("read session is draining")
            if self._lanes is None:
                self._lanes = backend.NewIndexedReaders(self.async_cpus)
            return self._lanes

    def retire_indexed(self, size, job, abandoned=False):
        try:
            job.retire(self._owner_retire)
        except BaseException:
            self._drop_plan(size, None, None)
            raise
        with self._lock:
            self._retiring.append((size, job, abandoned))
            depth = self._retire_depth or len(self.async_cpus)
            pressure = len(self._retiring) >= depth
        if abandoned or pressure:
            self.reap(incremental=not abandoned and bool(self._retire_depth))

    def reap(self, *, incremental=False):
        with self._reap_lock:
            with self._lock:
                pending, self._retiring = self._retiring, []
            if not pending:
                return
            begin = perf_counter_ns() if self._profile else 0
            deferred = []
            failure = None
            waited = retired = unpin_ns = free_ns = released = 0
            for size, job, abandoned in pending:
                if incremental and not abandoned and failure is None:
                    ready = getattr(job, "retire_ready", None)
                    try:
                        if ready is not None and not ready():
                            deferred.append((size, job, abandoned))
                            continue
                    except BaseException as exc:
                        failure = exc
                try:
                    unpin, free = job.drain()
                    retired += int(not abandoned)
                    unpin_ns += unpin
                    free_ns += free
                except BaseException as exc:
                    failure = failure or exc
                released += size
            # Back pressure must make progress even if every lane is still busy.
            if deferred and not released:
                size, job, abandoned = deferred.pop(0)
                waited = 1
                try:
                    unpin_ns, free_ns = job.drain()
                    retired = int(not abandoned)
                except BaseException as exc:
                    failure = exc
                released = size
            with self._lock:
                if deferred:
                    self._retiring[:0] = deferred
                self._window.release(released)
                self._active_plans -= len(pending) - len(deferred)
            if self._profile:
                self._profile.add(read_index_async_retired=retired, read_index_async_unpin_ns=unpin_ns,
                                  read_index_async_free_ns=free_ns, read_index_async_reaps=1,
                                  read_index_async_reap_ns=perf_counter_ns() - begin,
                                  read_index_async_deferred=len(deferred), read_index_async_pressure=waited,
                                  read_index_async_owner=int(self._owner_retire) * retired)
            if failure is not None:
                raise failure

    def index_domain(self, backend, *, direct=False):
        with self._lock:
            if self._draining:
                raise BufferError("read session is draining")
            if self.row_domain is None:
                if direct and callable(getattr(type(backend), "NewClientRowDomain", None)):
                    self.row_domain = backend.NewClientRowDomain()
                else:
                    self.row_domain = backend.NewRowDomain()
            return self.row_domain

    def mapping_cache(self, factory):
        with self._lock:
            if self._draining:
                raise BufferError("read session is draining")
            if self._mapping_cache is None:
                self._mapping_cache = factory()
            return self._mapping_cache

    def drain(self, release):
        self.reap()
        with self._lock:
            if self._pending or self._active_plans or self._draining:
                raise BufferError("read session is busy")
            self._draining = True
        try:
            self._lanes = None
            if self.parallel is not None:
                self.parallel.close()
            if self._mapping_cache is not None:
                self._mapping_cache.close()
                self._mapping_cache = None
            if release is not None:
                release()
        finally:
            with self._lock:
                self._draining = False

    def reserve_plan(self, size):
        """Charge each unique plan once, through its final buffer release."""
        with self._lock:
            if self._draining:
                raise BufferError("read session is draining")
            self._window.reserve(size)
            self._active_plans += 1
        if self._profile:
            try:
                self._profile.add(read_reservations=1, read_requested_refs=1)
            except BaseException:
                self._drop_plan(size, None, None)
                raise
        return True

    def _drop_plan(self, size, release, keepalive):
        try:
            if release is not None:
                release()
        finally:
            with self._lock:
                self._window.release(size)
                self._active_plans -= 1

    def acquire_plan(self, size, load, release):
        try:
            buffer, view = load()
            return ReadLease(view, partial(self._drop_plan, size, release, buffer))
        except BaseException:
            self._drop_plan(size, release, None)
            raise

    def reserve(self, refs):
        with self._lock:
            if self._draining:
                raise BufferError("read session is draining")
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
            if self._draining:
                raise BufferError("read session is draining")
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
        self._decode_ref = None
        self._on_release = None

    @property
    def decode_ref(self):
        return self._decode_ref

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

    @contextmanager
    def retain_group(self, page_keys):
        """Hold one verified set of immutable pages until a common request boundary."""
        store = self._store
        keys = tuple(dict.fromkeys(store._page_keys(page_keys)))
        pages = {key: self._pages[key] for key in keys}
        if not pages:
            yield MappingProxyType(pages)
            return
        for key, shards in pages.items():
            if shards is None or self._epoch != store._cached_read_epoch:
                raise PrefixUnavailableError(key)
        live = store._live_manifests
        if live is not None:
            revision = live.revision()
            if revision != self._revision:
                for key, fresh in zip(keys, store.resolve(keys), strict=True):
                    if fresh != pages[key]:
                        raise PrefixUnavailableError(key)
        dependencies = list(dict.fromkeys(ref.key for shards in pages.values() for ref in shards.values()))
        check = dependencies + [store._key("manifest", key) for key in keys]
        with ExitStack() as holds:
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
                            holds.callback(drop)
            except BaseException:
                if live is not None:
                    live.invalidate(keys)
                raise
            if store._profile:
                store._profile.add(retain_snapshot_calls=len(keys), retain_groups=1,
                                   retain_group_keys=len(dependencies))
            yield MappingProxyType(pages)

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


class HiSparseStore:
    """One fixed write owner and one local reader, using the same authenticated tenant."""

    @staticmethod
    def validate_read_config(*, native_read_mode="off", native_read_trusted=False, durable=False, packed_intervals=None,
                             integrity_mode=None, integrity_sample_bps=None, sparse_chunk_bytes=None,
                             sparse_index_max_bps=None):
        """Validate read settings before opening SDK clients and return the normalized integrity policy."""
        if integrity_mode is None:
            integrity_mode = os.getenv("HISPARSE_INTEGRITY_MODE", "strict")
        mode = {"0": "strict", "1": "standard", "2": "sample"}.get(integrity_mode, integrity_mode)
        if mode not in ("strict", "standard", "sample"):
            raise ValueError("expected integrity_mode strict, standard or sample")
        if integrity_sample_bps is None:
            integrity_sample_bps = int(os.getenv("HISPARSE_INTEGRITY_SAMPLE_BPS", "100"))
        if type(integrity_sample_bps) is not int or not 1 <= integrity_sample_bps <= 10000:
            raise ValueError("integrity_sample_bps must be in [1, 10000]")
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
        if native_read_mode not in ("off", "worker", "client") or type(native_read_trusted) is not bool:
            raise ValueError("Expected native_read_mode off, worker or client and boolean native_read_trusted")
        if native_read_mode != "off":
            if durable or (packed_intervals is not None and packed_intervals is not True):
                raise ValueError("Native READ requires volatile packed intervals")
            if native_read_mode == "client" and not native_read_trusted:
                raise ValueError("Client READ requires native_read_trusted=True")
            if mode == "strict" and not sparse_chunk_bytes:
                raise ValueError("Native READ cannot use .m.data. keys. Configure strict with sparse_chunk_bytes "
                                 "for data2, or explicitly select integrity_mode=standard or sample for data3")
            for option in ("HISPARSE_PACKED_INTERVALS", "HISPARSE_PACKED_SINGLETONS"):
                if os.getenv(option, "1") != "1":
                    raise ValueError(f"Native READ requires {option}=1 or unset")
        return mode, integrity_sample_bps, sparse_chunk_bytes, sparse_index_max_bps

    def __init__(self, client, window_bytes, *, owner_client=None, namespace="hisparse", durable=False, profile=False,
                 candidate_journal_dir=None, rh2d_mode="staged", device_read_provider=None, host_cache_provider=None,
                 expected_owner_id=None, sparse_chunk_bytes=None, sparse_index_max_bps=None, live_manifest_bytes=None,
                 packed_intervals=None, integrity_mode=None, integrity_sample_bps=None,
                 native_read_mode="off", native_read_trusted=False, native_read_prebind="lazy",
                 native_read_prebind_bytes=0, native_commit_bind=False, request_index_format="compact",
                 extent_pages=1):
        mode, self.integrity_sample_bps, self.sparse_chunk_bytes, self.sparse_index_max_bps = self.validate_read_config(
            native_read_mode=native_read_mode, native_read_trusted=native_read_trusted, durable=durable,
            packed_intervals=packed_intervals, integrity_mode=integrity_mode, integrity_sample_bps=integrity_sample_bps,
            sparse_chunk_bytes=sparse_chunk_bytes, sparse_index_max_bps=sparse_index_max_bps)
        if request_index_format not in ("compact", "hsp3", "json"):
            raise ValueError("invalid request_index_format")
        if native_read_prebind not in ("lazy", "prefetch", "all"):
            raise ValueError("invalid native_read_prebind")
        if type(native_read_prebind_bytes) is not int or not 0 <= native_read_prebind_bytes <= _MAX_CHUNK_BYTES:
            raise ValueError("invalid native_read_prebind_bytes")
        if native_read_prebind == "prefetch" and not native_read_prebind_bytes:
            raise ValueError("prefetch requires a positive grant budget")
        if native_read_prebind != "lazy" and native_read_mode == "off":
            raise ValueError("physical grants require native READ")
        if type(native_commit_bind) is not bool or (native_commit_bind and native_read_mode != "client"):
            raise ValueError("native_commit_bind requires trusted client READ")
        if native_commit_bind and mode == "strict":
            raise ValueError("native_commit_bind requires standard or sample data3 objects")
        self.native_read_prebind = native_read_prebind
        self.native_read_prebind_bytes = native_read_prebind_bytes
        self.native_commit_bind = native_commit_bind
        if type(extent_pages) is not int or not 1 <= extent_pages <= 1024:
            raise ValueError("extent_pages must be an integer in [1,1024]")
        if extent_pages > 1 and (request_index_format == "json" or rh2d_mode != "staged"):
            raise ValueError("extents require the compact staged path")
        self.extent_pages = extent_pages
        self.request_index_format = request_index_format
        self.integrity_mode = mode
        self._writer = client if owner_client is None else owner_client
        self._native_read_mode = native_read_mode
        self._native_read_trusted = native_read_trusted and native_read_mode == "client"
        self._native_reader = None
        if native_read_mode == "off":
            self._reader = _interval_reader(client, packed_intervals, durable)
        else:
            if rh2d_mode != "staged" or host_cache_provider is not None or device_read_provider is not None:
                raise ValueError("Native READ requires staged reads without external providers")
            self._reader = client
            self._native_reader = client if native_read_mode == "worker" else self._writer
            supports = getattr(self._native_reader, "supports_native_reads", None)
            if not callable(supports) or supports() is not True:
                raise RuntimeError("Native READ requires matching DataSystem SDK and bindings")
        required = []
        if native_read_prebind != "lazy":
            required.append("prepare_native_reads")
        if native_commit_bind:
            required.append("set_immutable_and_bind")
        supports = getattr(self._native_reader, "supports_native_grants", None)
        if required and callable(supports) and not supports():
            raise RuntimeError("grant bindings are not installed")
        if native_commit_bind and getattr(self._writer, "supports_commit_and_bind", True) is not True:
            raise RuntimeError("commit-and-bind bindings are not installed")
        if required:
            required.append("release_native_grants")
            if any(not callable(getattr(self._native_reader, name, None)) for name in required):
                raise RuntimeError("native READ requires matching grant bindings")
        reorder = os.getenv("HISPARSE_PACKED_REORDER", "1")
        if reorder not in ("0", "1"):
            raise ValueError("HISPARSE_PACKED_REORDER must be 0 or 1")
        self._packed_reorder = reorder == "1"
        self._native_groups = None
        if self._native_reader is not None:
            groups = os.getenv("HISPARSE_NATIVE_READ_GROUPS", "1")
            if groups not in ("0", "1"):
                raise ValueError("HISPARSE_NATIVE_READ_GROUPS must be 0 or 1")
            supports = getattr(self._native_reader, "supports_native_read_groups", None)
            if groups == "1" and callable(supports) and supports() is True:
                self._native_groups = self._native_reader.native_read_groups
        self._packed_singletons = getattr(self._reader, "packed_singletons", False) is True
        if self._native_reader is not None:
            self._packed_singletons = self._ds_packed = True
        else:
            self._ds_packed = self.packed_intervals and callable(getattr(type(self._reader), "set_packed_intervals", None))
        if self._native_reader is None and self._ds_packed and mode != "strict":
            supports = getattr(self._reader, "supports_exact_packed_intervals", None)
            if not callable(supports) or supports() is not True:
                raise NotImplementedError("data3 requires an exact-capable packed reader")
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
        self._pair_read = os.getenv("DS_NATIVE_READ_FUSED_ACQUIRE") == "1"
        self._span_view = os.environ.get("DS_NATIVE_READ_SPAN_VIEW", "0") == "1"
        self._plan_trace = os.environ.get("DS_NATIVE_READ_PLAN_TRACE", "0") == "1"
        self._scope_write_profile = None
        if live_manifest_bytes is None:
            live_manifest_bytes = int(os.getenv("HISPARSE_LIVE_MANIFEST_BYTES", "0"))
        if type(live_manifest_bytes) is not int or not 0 <= live_manifest_bytes <= (1 << 63) - 1:
            raise ValueError("live_manifest_bytes must be an integer in [0, 2**63 - 1]")
        self._live_manifests = _LiveManifests(live_manifest_bytes, self._profile) if live_manifest_bytes else None
        shard_bytes = int(os.getenv("HISPARSE_NATIVE_READ_SHARD_BYTES", "0")) if self._native_reader is not None else 0
        self._reads = _ReadPool(self._window, self._profile, shard_bytes=shard_bytes)
        self._device_gather_fault = threading.Event()
        self._cached_read_epoch = 0
        self._public_rows = None
        if type(durable) is not bool:
            raise TypeError("durable must be bool")
        self.durable = durable
        self._native_nx_batch = os.getenv("HISPARSE_NATIVE_NX_BATCH") == "1"
        self._private_data_receipts = not durable and os.getenv("HISPARSE_PRIVATE_DATA_RECEIPT") == "1"
        confirm = os.getenv("HISPARSE_CONFIRM_CREATED", "1")
        if confirm not in ("0", "1"):
            raise ValueError("HISPARSE_CONFIRM_CREATED must be 0 or 1")
        self._private_confirm = (confirm == "1" and mode == "standard" and not durable
                                 and getattr(self._writer, "supports_immutable_confirmed", False) is True)
        self._pd_confirm = self._private_confirm and os.getenv("DS_NATIVE_PD_CONFIRM") == "1"
        self._pd_batch = os.getenv("DS_NATIVE_PD_BATCH") == "1"
        self._pd_bitmap = os.getenv("DS_NATIVE_PD_BITMAP") == "1"
        self._pd_index = os.getenv("DS_NATIVE_PD_INDEX") == "1"
        self._pd_profile = os.getenv("DS_NATIVE_PD_PROFILE") == "1"
        self._pd_extents = int(os.getenv("DS_NATIVE_PD_EXTENTS", "0"))
        self._pd_hash_workers = int(os.getenv("DS_NATIVE_PD_HASH_WORKERS", "0"))
        if not 0 <= self._pd_hash_workers <= 8:
            raise ValueError("DS_NATIVE_PD_HASH_WORKERS must be in [0,8]")
        if not 0 <= self._pd_extents <= 32:
            raise ValueError("DS_NATIVE_PD_EXTENTS must be in [0,32]")
        self._seal_pairs = os.getenv("DS_NATIVE_SEAL_PAIRS") == "1"
        self._seal_timing = os.getenv("HISPARSE_SEAL_TIMING") == "1"
        self._seal_phase = os.getenv("DS_NATIVE_SEAL_PHASE", "all")
        if self._seal_phase not in ("all", "metadata", "data"):
            raise ValueError("expected DS_NATIVE_SEAL_PHASE=all, metadata or data")
        decode_receipts = os.getenv("HISPARSE_DECODE_DATA_RECEIPT", "0")
        if decode_receipts not in ("0", "1"):
            raise ValueError("HISPARSE_DECODE_DATA_RECEIPT must be 0 or 1")
        self._decode_data_receipts = self._private_confirm and decode_receipts == "1"
        if self._decode_data_receipts and os.getenv("HISPARSE_DECODE_IDENTITY") == "1":
            raise ValueError("data receipts require a digest-bearing decode object")
        if (self._private_confirm and os.getenv("DS_NATIVE_SEAL_WRITERS", "0") != "0"
                and callable(getattr(type(self._writer), "prepare_native_seals", None))):
            self._writer.prepare_native_seals()
        self.confirm_created = False
        self._data_receipt = False
        self._claim_registry = None
        self._request_registry = None
        self._scope = "hs1." + _identifier(namespace) + (".p" if durable else ".m")
        self._journal = (_CandidateJournal(candidate_journal_dir, self._scope, self._writer)
                         if candidate_journal_dir is not None else None)

        # Only validated connection policy and explicitly shared pools belong to the session.
        self._private_config = None
        if not durable and rh2d_mode == "staged" and os.getenv("HISPARSE_REUSE_PRIVATE_CONFIG") == "1":
            shared = (
                "_reader", "_writer", "_native_reader", "_native_read_mode", "_native_read_trusted",
                "_expected_owner_id", "_device_read_provider", "_host_cache_provider", "rh2d_mode",
                "_packed_singletons", "_ds_packed", "_pair_read", "_span_view", "_plan_trace", "_private_confirm",
                "_private_data_receipts", "_decode_data_receipts", "_seal_phase",
                "_pd_batch", "_pd_bitmap", "_pd_confirm", "_pd_index", "_pd_profile", "_pd_extents", "_pd_hash_workers", "_seal_pairs", "_seal_timing",
                "durable", "integrity_mode", "integrity_sample_bps",
                "sparse_chunk_bytes", "sparse_index_max_bps",
            )
            self._private_config = {key: getattr(self, key) for key in shared}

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

    def profile_snapshot(self):
        if self._profile is None:
            return {}
        result = self._profile.snapshot()
        if callable(getattr(type(self._writer), "native_seal_stats", None)):
            result.update(self._writer.native_seal_stats())
        lanes = self._reads._lanes
        if self._reads.lane_stats and lanes is not None and callable(getattr(type(lanes), "stats", None)):
            result.update(lanes.stats())
        return result

    @property
    def native_read_mode(self):
        return self._native_read_mode

    def native_read_recovery_ticket(self, ref):
        """Reserve a private recovery credential for this entire direct client session."""
        if self.native_read_mode != "client":
            raise ValueError("only Client READ exposes an offline recovery ticket")
        return self._native_reader.native_read_recovery_ticket(anchor_key=_physical(ref).key)

    def native_read_stats(self):
        return self._native_reader.native_read_stats() if self._native_reader is not None else {}

    def read_mapping_cache(self, factory):
        """Share one device-mapping cache across all readers in the same window."""
        return self._reads.mapping_cache(factory)

    def release_native_reads(self):
        """Release the root session after all prefetches and consuming streams have drained."""
        if isinstance(self, _PrivateStore):
            raise RuntimeError("Only the root store can drain the shared native read session")
        if self._native_reader is not None or self._reads._mapping_cache is not None:
            self._reads.drain(self._native_reader.release_native_reads if self._native_reader is not None else None)

    def register_host_cache(self, slab):
        """Register an exclusively owned host allocation. Close the returned handle after all consumers drain."""
        if self._native_reader is not None:
            raise ValueError("A native READ session cannot use an alternate host-cache transport")
        provider = self._host_cache_provider if self._host_cache_provider is not None else self._reader
        if not callable(getattr(provider, "register_host_cache", None)):
            raise NotImplementedError("registered host cache fills are unavailable for this session")
        return _RegisteredHostCache(provider, slab, self._window)

    def read_into_host_cache(self, ref, registration, offset):
        """Fill one exclusive slot and verify the visible immutable bytes before they can feed H2D."""
        if not isinstance(registration, _RegisteredHostCache) or registration._window is not self._window:
            raise ValueError("host cache registration belongs to another session")
        if type(ref) is PageSlice:
            raise ValueError("registered host fills require a complete object")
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

    def _chunk_size(self, size):
        chunk = self.sparse_chunk_bytes
        limit = _MAX_CHUNKS
        if chunk and self.sparse_index_max_bps:
            # Each complete quartet in the Base64 budget carries at most three digest bytes.
            quartets = size * self.sparse_index_max_bps // (10000 * 4)
            limit = min(limit, quartets * 3 // _DIGEST_BYTES)
        if not chunk or size <= chunk or limit < 2:
            if self._native_reader is not None:
                raise ValueError("Native READ requires at least two checksum chunks per data2 object. "
                                 "Reduce sparse_chunk_bytes or increase the index budget")
            return 0
        return chunk << ((size - 1) // (chunk * limit)).bit_length()

    def _payload_ref(self, op_id, data):
        size = data.nbytes
        chunk = self._chunk_size(size) if self.integrity_mode == "strict" else 0
        digest = _digest(data)
        if self.integrity_mode != "strict":
            key = f"{self._key('data3', op_id)}.{size}.{digest}"
            return ObjectRef(key, size, digest, False, op_id)
        if not chunk:
            return ObjectRef(self._data_key(op_id, digest, size), size, digest, self.durable, op_id)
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
            if self._native_reader is not None:
                raise ValueError("Native READ cannot import .m.data. keys. Republish this prefix as data2 or data3")
            key = self._data_key(ref.op_id, ref.digest, ref.size)
        if ref.durable != self.durable or key != ref.key:
            raise ValueError("object reference outside store scope or confirmation policy")

    def _check_stored_ref(self, ref):
        self._check_ref(ref)

    def _present(self, client, keys):
        if not keys:
            return []
        return [size > 0 for size in client.query_object_sizes(keys)]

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

    def _drop_native_keys(self, keys):
        drop = getattr(self._native_reader, "release_native_keys", None)
        if callable(drop):
            for start in range(0, len(keys), _NATIVE_GET_LIMIT):
                drop(keys[start:start + _NATIVE_GET_LIMIT])

    def _delete_existing(self, keys):
        trace = self._profile if self._pd_profile else None
        if trace:
            start = perf_counter_ns()
        present = self._present(self._writer, keys)
        if trace:
            trace.add(pd_delete_lookup_ns=perf_counter_ns() - start, pd_delete_lookup_calls=1,
                      pd_delete_lookup_keys=len(keys))
        if len(present) != len(keys):
            raise RuntimeError("incomplete cleanup lookup")
        found = [key for key, ok in zip(keys, present) if ok]
        self._delete_known(found)

    def _delete_known(self, keys):
        if not keys:
            return
        trace = self._profile if self._pd_profile else None
        if trace:
            start = perf_counter_ns()
        failed = self._writer.delete(keys)
        if trace:
            trace.add(pd_delete_ns=perf_counter_ns() - start, pd_delete_calls=1, pd_delete_keys=len(keys))
        if failed:
            raise RuntimeError("partial object cleanup")

    def purge_offline(self, op_ids):
        """Delete an entire quiesced namespace given its complete writer operation inventory."""
        if isinstance(op_ids, (str, bytes)):
            raise TypeError("supply a collection of operation IDs")
        ops = list(dict.fromkeys(op_ids))
        if self._public_rows is not None:
            if not self._public_rows.close():
                raise BufferError("drain indexed public reads before cleanup")
            self._public_rows = None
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
                        self._check_stored_ref(ref)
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
        if self._native_reader is not None and self.integrity_mode == "strict" and type(size) is int:
            self._chunk_size(size)
        self._window.reserve(size)
        try:
            return WriteLease(self, op_id, size)
        except BaseException:
            self._window.release(size)
            raise

    def _payload_keys(self, op_id, target):
        return [target] if self._data_receipt else [target, self._key("receipt", op_id)]

    def _verify_memory_commit(self, refs, pending=None):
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
                    if view.nbytes != ref.size:
                        raise CommitConflict("immutable memory payload conflict")
                    if ref.digest is None:
                        matches = pending is not None and view == pending[ref.op_id]
                    else:
                        matches = _digest(view) == ref.digest
                    if not matches:
                        raise CommitConflict("immutable memory payload conflict")
            del buffer, buffers
        if self._profile:
            sample = dict(write_confirm_calls=calls, write_confirm_bytes=sum(ref.size for ref in refs),
                          write_confirm_ns=perf_counter_ns() - start)
            self._profile.add(**sample)
            if self._scope_write_profile is not None:
                self._scope_write_profile.add(**sample)

    def _commit_bytes(self, op_id, data):
        if self._profile or self.integrity_mode != "strict" or self.native_commit_bind:
            return self._commit_group({op_id: data}, None, batch=False)[0]
        ref = self._payload_ref(op_id, data)
        record = _encode({"type": "object", "ref": ref.to_dict()})
        self._checked_bytes(self._key("intent", op_id), record)
        self._writer.set_immutable(ref.key, data, durable=self.durable)
        if not self._data_receipt:
            self._checked_bytes(self._key("receipt", op_id), record)
        return ref

    def commit(self, write):
        """Drain all writers first. No alias may mutate the payload until the lease finishes."""
        if write.store is not self:
            raise ValueError("write lease belongs to another session")
        with write._lock:
            if write._state == "committed":
                return write._receipt
            if write._state != "open":
                raise ValueError("write lease has been aborted")
            if write._decode_ref is not None:
                write._receipt = self._commit_group({write.op_id: write.view}, None, batch=False,
                                                    decode_ref=write._decode_ref)[0]
            else:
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
            return write(*args, durable=durable)
        finally:
            ticket.append(perf_counter_ns())

    def _confirmed_set(self, entries, *, durable=False, grant_set=None, phase="data"):
        frozen = [(key, value if isinstance(value, bytes) else memoryview(value).toreadonly())
                  for key, value in entries]
        controls = {}
        if self._seal_phase not in ("all", phase) and callable(getattr(type(self._writer), "prepare_native_seals", None)):
            controls["parallel"] = False
        reply = self._writer.set_immutable_batch_confirmed(
            frozen, durable=durable, frozen=True, grant_set=grant_set, trusted=grant_set is not None, **controls)
        if (not isinstance(reply, (tuple, list)) or len(reply) != len(entries)
                or any(not isinstance(pair, (tuple, list)) or len(pair) != 2
                       or type(pair[0]) is not bool or type(pair[1]) is not bool
                       or (pair[1] and grant_set is None) for pair in reply)):
            raise RuntimeError("invalid immutable creation reply")
        return reply

    @staticmethod
    def _record_created(samples, stage, entries, created):
        prefix = "write_" + stage
        samples[prefix + "_created_keys"] = sum(created)
        samples[prefix + "_unconfirmed_keys"] = len(entries) - sum(created)
        samples[prefix + "_created_bytes"] = sum(len(value) for (_, value), ok in zip(entries, created) if ok)

    def _write_group(self, entries, executor, stage, samples):
        many = len(entries) > 1
        requested = many and self._native_nx_batch
        native = self.confirm_created or (requested and getattr(self._writer, "supports_immutable_batch", False) is True)
        results = []
        if native:
            write = self._confirmed_set if self.confirm_created else self._writer.set_immutable_batch
            if self.confirm_created and stage != "data" and self._seal_phase != "all":
                write = partial(write, phase="metadata")
            # Preserve caller-selected owner parallelism, including one-task-per-key.
            chunk = len(entries)
            if executor is not None:
                chunk = min(4, max(1, len(entries) // 2)) if requested else 1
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
        parallel = many and executor is not None
        try:
            if parallel:
                # Drain every submitted operation before releasing its source window.
                futures = []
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
                        if self.confirm_created:
                            futures.append(future)
                for future in futures:
                    results.extend(future.result())
            else:
                for args in tasks:
                    if profile:
                        calls += 1
                        keys += len(args[0]) if native else 1
                    result = write(*args, durable=self.durable)
                    if self.confirm_created:
                        results.extend(result)
        finally:
            if profile:
                elapsed = perf_counter_ns() - start
                samples[prefix + "_set_ns"] = elapsed
                samples[prefix + "_set_calls"] = calls
                samples[prefix + "_set_keys"] = keys
                if native:
                    samples["write_native_batch_calls"] += calls
                elif requested:
                    samples["write_native_fallback_groups"] += 1
                samples["write_queue_ns"] += sum(t[1] - t[0] for t in tickets if len(t) == 3)
                samples["write_task_ns"] += (sum(t[2] - t[1] for t in tickets if len(t) == 3)
                                             if parallel else elapsed)
        created = [pair[0] for pair in results] if self.confirm_created else None
        if profile and created is not None:
            self._record_created(samples, stage, entries, created)
        if stage == "data":
            return created
        if created is not None:
            entries = [entry for entry, ok in zip(entries, created) if not ok]
            if not entries:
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
        copies = 1 if self._data_receipt else 2
        samples.update(write_indexed_objects=indexed, write_indexed_bytes=payload,
                       write_chunk_count=raw // _DIGEST_BYTES, write_chunk_table_bytes=raw,
                       write_chunk_base64_bytes=encoded, write_record_bytes=copies * sum(map(len, records)))

    def _commit_group(self, pending, executor, *, batch=True, decode_ref=None, hash_workers=0):
        profile = self._profile
        samples = Counter() if profile else None
        start = perf_counter_ns() if profile else 0
        if decode_ref is not None:
            refs = [decode_ref]
        elif hash_workers > 1:
            with ThreadPoolExecutor(hash_workers, thread_name_prefix="kv-parent") as hashes:
                refs = list(hashes.map(self._payload_ref, pending.keys(), pending.values()))
            if profile:
                samples.update(pd_parallel_hash_groups=1, pd_parallel_hash_parents=len(refs))
        else:
            refs = [self._payload_ref(op_id, data) for op_id, data in pending.items()]
        hashed = perf_counter_ns() if profile else 0
        records = [_encode({"type": "object", "ref": ref.to_dict()}) for ref in refs]
        intents = [(self._key("intent", op_id), record) for op_id, record in zip(pending, records)]
        if not self._data_receipt:
            receipts = [(self._key("receipt", op_id), record) for op_id, record in zip(pending, records)]
        if profile:
            if decode_ref is not None:
                samples["write_decode_identity_keys"] = 1
                samples["write_decode_identity_bytes"] = decode_ref.size
            else:
                samples["write_checksum_ns"] = hashed - start
                samples["write_checksum_bytes"] = sum(ref.size for ref in refs)
            samples["write_metadata_prepare_ns"] = perf_counter_ns() - hashed
        try:
            self._write_group(intents, executor, "intent", samples)
            sending = perf_counter_ns() if profile else 0
            verify = refs
            if self.native_commit_bind and isinstance(self, _PrivateStore):
                verify = self._commit_with_grants(refs, pending, samples)
            else:
                entries = [(ref.key, pending[ref.op_id]) for ref in refs]
                created = self._write_group(entries, executor, "data", samples)
                if created is not None:
                    verify = [ref for ref, ok in zip(refs, created) if not ok]
            if self.integrity_mode != "strict" and verify:
                self._verify_memory_commit(verify, pending)
            received = perf_counter_ns() if profile else 0
            if not self._data_receipt:
                self._write_group(receipts, executor, "receipt", samples)
        except BaseException:
            if profile:
                profile.add(write_failed_groups=1, **samples)
            raise
        if profile:
            samples["write_metadata_ns"] = (sending - hashed) + (perf_counter_ns() - received)
            samples["write_owner_ns"] = received - sending
            if batch:
                checks = samples["write_intent_verify_calls"] + samples["write_receipt_verify_calls"]
                samples.update(write_batch_groups=1, write_batch_verify_calls=checks)
            if self._data_receipt:
                samples["write_data_receipts"] = len(refs)
            self._record_write_sizes(samples, refs, records)
            profile.add(commits=len(refs), committed_bytes=sum(ref.size for ref in refs), **samples)
            if self._scope_write_profile is not None:
                self._scope_write_profile.add(**samples)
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
                results.extend(self._commit_group(pending, executor))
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
            if ref.op_id != op_id:
                raise CommitConflict("receipt belongs to another operation")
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
            if view.nbytes != ref.size or (ref.digest is not None and _digest(view) != ref.digest):
                raise ValueError("KV content length or checksum mismatch")
        except BaseException:
            view.release()
            raise
        return buffer, view

    def _native_batch(self, intervals):
        mode = self.native_read_mode
        try:
            buffers = self._native_reader.native_read_intervals(mode, intervals, trusted=self._native_read_trusted)
        except BaseException:
            if self._profile:
                self._profile.add(**{f"read_native_{mode}_failures": 1})
            raise
        if self._profile:
            self._profile.add(**{f"read_native_{mode}_calls": 1, f"read_native_{mode}_ranges": len(intervals),
                                 f"read_native_{mode}_bytes": sum(size for _, _, size in intervals)})
        return buffers

    def _get_read_buffers(self, refs):
        start = perf_counter_ns() if self._profile else 0
        calls = 0
        try:
            if self._native_reader is None:
                calls = 1
                return self._reader.get_read_only_buffers([ref.key for ref in refs]), calls
            buffers = []
            batch, size = [], 0
            for ref in refs:
                if ref.size > _PACKED_BYTES:
                    raise ValueError("one whole object exceeds native READ capacity")
                if size + ref.size > _PACKED_BYTES:
                    calls += 1
                    buffers.extend(self._native_batch(batch))
                    batch, size = [], 0
                batch.append((ref.key, 0, ref.size))
                size += ref.size
            if batch:
                calls += 1
                buffers.extend(self._native_batch(batch))
            return buffers, calls
        finally:
            if self._profile:
                self._profile.add(read_native_calls=calls, read_native_keys=len(refs),
                                  read_native_ns=perf_counter_ns() - start)

    def _load_read(self, ref):
        profile = self._profile
        (buffer,), _ = self._get_read_buffers((ref,))
        fetched = perf_counter_ns() if profile else 0
        result = self._verified_buffer(ref, buffer)
        if profile:
            profile.add(materializations=1, materialized_bytes=ref.size,
                        read_verified_bytes=ref.size if ref.digest is not None else 0,
                        read_checksum_ns=perf_counter_ns() - fetched)
        return result

    def _load_read_batch(self, refs, *, stats=None):
        profile = self._profile
        start = perf_counter_ns() if stats is not None else 0
        buffers, calls = self._get_read_buffers(refs)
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
            stats["native_calls"] += calls
            stats["native_keys"] += len(refs)
            total = sum(ref.size for ref in refs)
            stats["materialized_bytes"] += total
            stats["verified_bytes"] += sum(ref.size for ref in refs if ref.digest is not None)
        if profile:
            sizes = [ref.size for ref, result in zip(refs, results) if not isinstance(result, BaseException)]
            verified = sum(r.size for r, v in zip(refs, results)
                           if r.digest is not None and not isinstance(v, BaseException))
            profile.add(materializations=len(sizes), materialized_bytes=sum(sizes), read_verified_bytes=verified,
                        read_checksum_ns=perf_counter_ns() - fetched, read_batches=calls, read_batch_reads=len(refs))
        return results

    def _reserve_reads(self, refs):
        return self._reads.reserve(refs)

    _end_read = None

    def acquire_reads(self, refs):
        """Return independent leases in input order. Failure releases the whole caller batch."""
        refs = list(refs)
        if any(type(ref) is PageSlice for ref in refs):
            return self.acquire_sparse_reads((r, ((0, r.size),)) for r in refs)[0]
        return self._acquire_reads(refs, self._load_read_batch)

    def acquire_reads_with_stats(self, refs):
        """Attribute fresh SDK reads to this call, excluding joined reads and concurrent callers."""
        stats = dict(native_calls=0, native_keys=0, materialized_bytes=0, native_ns=0, checksum_ns=0,
                     verified_bytes=0, exact_bytes=0)
        refs = list(refs)
        if any(type(ref) is PageSlice for ref in refs):
            return self.acquire_sparse_reads((r, ((0, r.size),)) for r in refs)
        leases = self._acquire_reads(refs, partial(self._load_read_batch, stats=stats))
        return leases, stats

    def supports_read_intervals(self):
        """Advertise native range support independently of the object format."""
        if self._native_reader is not None:
            return True
        supports = getattr(self._reader, "supports_read_intervals", None)
        return (callable(supports) and supports() is True
                and callable(getattr(self._reader, "read_intervals", None)))

    @property
    def packed_intervals(self):
        return self._native_reader is not None or getattr(self._reader, "packed_intervals", False) is True

    def is_sampled(self, ref):
        ref = _physical(ref)
        return (self.integrity_mode == "sample" and ".m.data3." in ref.key
                and int(ref.key.rsplit(".", 3)[1][:16], 16) % 10000 < self.integrity_sample_bps)

    def requires_full_verification(self, ref):
        ref = _physical(ref)
        return not ref.chunk_bytes and (self.integrity_mode == "strict" or self.is_sampled(ref)
                                        or (".m.data3." not in ref.key and ".m.data4." not in ref.key))

    def sparse_read_granularity(self, ref):
        self._check_ref(ref)
        if self.requires_full_verification(ref) or not self.supports_read_intervals():
            return 0
        chunk = _physical(ref).chunk_bytes or 1
        return chunk if type(ref) is not PageSlice or ref.size % chunk == 0 else 0

    def sparse_read_scratch(self, ranges):
        if len(ranges) < 2:
            return 0
        if not self.packed_intervals:
            return sum(n for _, n in ranges)
        if self._ds_packed and (len(ranges) > _PACKED_PER_KEY or sum(n for _, n in ranges) > _PACKED_BYTES):
            return max(size for _, _, size in _packed_fragments(ranges))
        return 0

    def _read_plan(self, ref, ranges, supported, stats, *, physical=False):
        requested = ranges if physical else _requested_intervals(ref, ranges)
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

    def supports_native_rows(self):
        supports = getattr(self._native_reader, "supports_native_rows", None)
        return (self.integrity_mode == "standard" and self._reads.parallel is None
                and callable(supports) and supports() is True)

    def supports_native_index(self):
        return (self.supports_native_rows()
                and getattr(self._native_reader, "native_row_backend", lambda: None)() is not None)

    def supports_indexed_pairs(self):
        if not self.supports_native_index():
            return False
        backend = self._native_reader.native_row_backend()
        return all(callable(getattr(type(backend), name, None))
                   for name in ("PlanIndexedPairs", "PlanIndexedPairsExact"))

    def new_row_index(self, page_rows):
        if not self.supports_native_index():
            raise RuntimeError("Native row index unavailable")
        domain = self._reads.index_domain(self._native_reader.native_row_backend(),
                                          direct=self.native_read_mode == "client")
        return _RowIndex(self, domain, page_rows)

    @property
    def async_indexed_rows(self):
        return bool(self._reads.async_cpus) and self.native_read_mode == "client"

    def drain_indexed_rows(self):
        if self._reads.async_cpus:
            self._reads.reap()

    def submit_indexed_rows(self, rows, indexes, source, target, bounds, capacity):
        """Snapshot int32 pairs. None declines before I/O. Release consumed leases after device drain."""
        pool = self._reads
        shape = getattr(rows, "shape", ())
        if (not pool.async_cpus or pool.row_domain is None or self.native_read_mode != "client"
                or not self._native_read_trusted or not self.supports_native_index()
                or len(indexes) != 1 or len(shape) != 2 or shape[1] != 2 or not 1 <= shape[0] <= 10000
                or len(source[2]) != 1 or int(source[2][0][2]) <= 0):
            return None
        backend = self._native_reader.native_row_backend()
        if not callable(getattr(type(backend), "SubmitIndexedPairs", None)):
            return None
        size = int(shape[0]) * int(source[2][0][2])
        start = perf_counter_ns() if self._profile else 0
        while True:
            try:
                pool.reserve_plan(size)
                break
            except ReadWindowFull:
                with pool._lock:
                    if not pool._retiring:
                        return None
                pool.reap(incremental=bool(pool._retire_depth))
        job = None
        try:
            layers = [{slot: table._table for slot, table in indexes[0].items()}]
            lanes = pool.readers(backend)
            reserved = perf_counter_ns() if self._profile else 0
            job = backend.SubmitIndexedPairs(lanes, pool.row_domain, rows, layers, source, target,
                                             bounds, capacity, size)
            if job is None:
                return None
            ticket = _IndexedTicket(pool, job, size, self._span_view, self._plan_trace)
            if self._profile:
                self._profile.add(read_index_reserve_ns=reserved - start,
                                  read_index_async_submit_ns=perf_counter_ns() - reserved)
            return ticket
        finally:
            if job is None:
                pool._drop_plan(size, None, None)

    def acquire_indexed_rows(self, rows, indexes, source, target, bounds, capacity, *, prepare_local=None):
        """Snapshot the selected slices and pin their parents until the consumer drains."""
        domain = self._reads.row_domain
        if domain is None or not self.supports_native_index():
            return None
        mode = self.native_read_mode
        if mode not in ("client", "worker") or (mode == "client" and not self._native_read_trusted):
            raise ValueError("untrusted native row read")
        profile = self._profile
        started = perf_counter_ns() if profile else 0
        backend = self._native_reader.native_row_backend()
        layers = [{slot: table._table for slot, table in layer.items()} for layer in indexes]
        shape = getattr(rows, "shape", ())
        pairs = len(shape) == 2 and shape[1] == 2
        fused = getattr(backend, "AcquireIndexedPairs", None) if self._pair_read and pairs else None
        prefetched = None
        if (fused is not None and mode == "client" and len(layers) == 1 and 1 <= shape[0] <= 10000
                and len(source[2]) == 1 and int(source[2][0][2]) > 0):
            size = int(shape[0]) * int(source[2][0][2])
            try:
                self._reads.reserve_plan(size)
            except ReadWindowFull:
                pass
            else:
                allocated = perf_counter_ns() if profile else 0
                try:
                    batch, status, buffer, read_ns = fused(domain, rows, layers, source, target, bounds, capacity, size)
                    if batch is not None:
                        plan = batch.plan
                        if plan.size != size:
                            raise RuntimeError("inconsistent native reservation")
                        prefetched = status, buffer
                finally:
                    if prefetched is None:
                        self._reads._drop_plan(size, None, None)
                if profile:
                    if prefetched is not None:
                        reserved = perf_counter_ns() - read_ns
                        planned = reserved - (allocated - started)
                        profile.add(read_index_fused_calls=1)
                    else:
                        profile.add(read_index_fused_declines=1)
        if prefetched is None:
            plan_rows = backend.PlanIndexedPairs if pairs else backend.PlanIndexedRows
            batch = plan_rows(domain, rows, layers, source, target, bounds, capacity)
            if batch is None:
                if profile:
                    profile.add(read_index_declines=1)
                return None
            admitted = False
            try:
                tails = batch.tails
                if tails and (prepare_local is None or not prepare_local(tails)):
                    return None
                plan = batch.plan
                planned = perf_counter_ns() if profile else 0
                try:
                    admitted = self._reads.reserve_plan(plan.size)
                except ReadWindowFull:
                    if tails or not getattr(plan, "extra_bytes", 0):
                        return None
                    batch.release()
                    batch = None
                    retry = backend.PlanIndexedPairsExact if pairs else backend.PlanIndexedRowsExact
                    batch = retry(domain, rows, layers, source, target, bounds, capacity)
                    if batch is None or batch.tails:
                        return None
                    plan = batch.plan
                    if profile:
                        profile.add(read_index_exact_retries=1)
                    try:
                        admitted = self._reads.reserve_plan(plan.size)
                    except ReadWindowFull:
                        return None
            finally:
                if not admitted and batch is not None:
                    batch.release()
            reserved = perf_counter_ns() if profile else 0

        def load():
            status, buffer = prefetched if prefetched is not None else backend.ReadIndexedRows(mode, batch)
            if status.is_error():
                raise RuntimeError(status.to_string())
            if buffer is None:
                raise RuntimeError("Missing indexed read window")
            view = memoryview(buffer).cast("B").toreadonly()
            if len(view) != plan.size:
                view.release()
                raise ValueError("Incomplete indexed read window")
            return buffer, view

        try:
            lease = self._reads.acquire_plan(plan.size, load, batch.release)
        except BaseException:
            if profile:
                profile.add(**{f"read_native_{mode}_failures": 1})
            raise
        try:
            received = perf_counter_ns() if profile else 0
            lease.spans = memoryview(plan) if self._span_view else plan.spans
            lease.copied = plan.copied
            lease.indexed_count = batch.count
            lease.indexed_pages = batch.pages
            if profile:
                extra = getattr(plan, "extra_bytes", 0)
                phases = plan.phase_ns if self._plan_trace else {}
                profile.add(read_native_calls=1, read_native_keys=batch.keys, read_native_ns=received - reserved,
                            read_native_row_batches=1, read_native_row_keys=batch.keys, read_native_row_pages=batch.pages,
                            read_native_row_intervals=plan.intervals, read_native_row_bytes=plan.size,
                            read_index_batches=1, read_index_keys=batch.keys, read_index_pages=batch.pages,
                            read_index_intervals=plan.intervals, read_index_bytes=plan.size,
                            read_index_unique_bytes=plan.size - extra, read_index_extra_bytes=extra,
                            read_index_saved_intervals=getattr(plan, "saved_intervals", 0), **phases,
                            read_index_scopes=batch.scopes, read_index_misses=batch.count,
                            read_index_plan_ns=planned - started, read_index_reserve_ns=reserved - planned,
                            read_index_native_ns=received - reserved, read_index_result_ns=perf_counter_ns() - received,
                            **{f"read_native_{mode}_calls": 1, f"read_native_{mode}_ranges": plan.intervals,
                               f"read_native_{mode}_bytes": plan.size})
            return lease
        except BaseException:
            lease.release()
            raise

    def select_native_rows(self, rows, page_rows, capacity):
        if not self.supports_native_rows():
            raise RuntimeError("Native row selection unavailable")
        return self._native_reader.select_native_rows(rows, page_rows, capacity)

    def acquire_native_rows(self, selection, pages, source, target, bounds):
        """Pin each (scope, parent) once. A decline is possible only before transport."""
        if not self.supports_native_rows():
            return None
        profile = self._profile
        started = perf_counter_ns() if profile else 0
        pins, parents, slices, admitted = {}, {}, [], False
        checked = {}

        def release():
            while pins:
                scope, parent = pins.popitem()[1]
                scope._end_read(parent)

        try:
            for owner, ref in pages:
                if type(ref) not in (ObjectRef, PageSlice) or ref.size != source[1]:
                    return None
                parent = _physical(ref)
                tag = owner, parent.key
                known = checked.get(tag)
                if known is None:
                    scope = self._check_read_scope(owner)
                    if type(scope) in (_PrivateStore, _GrantedStore):
                        pin = scope, parent.op_id
                        if pin not in pins:
                            scope._enter_op(parent.op_id, writing=False)
                            pins[pin] = scope, parent
                    if parent.chunk_bytes or scope.requires_full_verification(parent):
                        return None
                    key = parents.setdefault(parent.key, len(parents))
                    checked[tag] = scope, key, parent
                else:
                    scope, key, bound = known
                    if bound is not parent and bound != parent:
                        raise ValueError("inconsistent native row parent")
                scope._check_ref(ref)
                slices.append((key, ref.offset if type(ref) is PageSlice else 0))
            keys = tuple(parents)
            scoped = perf_counter_ns() if profile else 0
            plan = self._native_reader.plan_native_rows(selection, keys, slices, source, target, bounds)
            if plan is None:
                return None
            planned = perf_counter_ns() if profile else 0
            try:
                admitted = self._reads.reserve_plan(plan.size)
            except ReadWindowFull:
                return None
        finally:
            if not admitted:
                release()

        mode = self.native_read_mode
        reserved = perf_counter_ns() if profile else 0

        def load():
            buffer = self._native_reader.native_read_rows(mode, keys, plan, trusted=self._native_read_trusted)
            view = buffer.immutable_data().cast("B").toreadonly()
            if len(view) != plan.size:
                view.release()
                raise ValueError("Incomplete native row window")
            return buffer, view

        try:
            lease = self._reads.acquire_plan(plan.size, load, release)
        except BaseException:
            if profile:
                profile.add(**{f"read_native_{mode}_failures": 1})
            raise
        try:
            received = perf_counter_ns() if profile else 0
            lease.spans = plan.spans
            lease.copied = plan.copied
            if profile:
                profile.add(read_native_calls=1, read_native_keys=len(keys), read_native_ns=received - reserved,
                            read_native_row_batches=1, read_native_row_keys=len(keys), read_native_row_pages=len(slices),
                            read_native_row_intervals=plan.intervals, read_native_row_bytes=plan.size,
                            read_row_scope_ns=scoped - started, read_row_plan_ns=planned - scoped,
                            read_row_reserve_ns=reserved - planned, read_row_native_ns=received - reserved,
                            read_row_result_ns=perf_counter_ns() - received,
                            **{f"read_native_{mode}_calls": 1, f"read_native_{mode}_ranges": plan.intervals,
                               f"read_native_{mode}_bytes": plan.size})
            return lease
        except BaseException:
            lease.release()
            raise

    def acquire_scoped_sparse_reads(self, items):
        """Read ordered (store, ref, ranges) triples in one staged session, with one lease per item."""
        return self._acquire_sparse_reads(items, scoped=True)

    @staticmethod
    def _sparse_stats():
        return dict(native_calls=0, native_keys=0, materialized_bytes=0, native_ns=0, checksum_ns=0,
                     verified_bytes=0, exact_bytes=0, sparse_sampled_pages=0, sparse_split_plans=0, sparse_split_bytes=0,
                     sparse_pages=0, sparse_ranges=0, sparse_selected_bytes=0, sparse_fallback_pages=0,
                     sparse_unindexed_pages=0, sparse_backend_missing_pages=0, sparse_aligned_full_pages=0,
                     sparse_copy_bytes=0, sparse_copy_ns=0, sparse_contiguous_bytes=0)

    def _acquire_sparse_reads(self, items, *, scoped, physical=False):
        if not physical:
            items = list(items)
            if any(type(item[1 if scoped else 0]) is PageSlice for item in items):
                return _slice_reads(self, items, scoped)
        scopes = [] if scoped else None
        stats = self._sparse_stats()
        plans = []
        supported = self.supports_read_intervals()
        shared = {}
        for item in items:
            if scoped:
                scope, ref, ranges = item
                scope = self._check_read_scope(scope)
                scopes.append(scope)
            else:
                scope = self
                ref, ranges = item
            if not physical:
                scope._check_ref(ref)
            # Multiple destinations may refer to the same immutable union in this batch.
            key = (scope if scoped else None, ref, id(ranges)) if type(ranges) is tuple and len(ranges) > 1 else None
            cached = shared.get(key)
            if cached is None:
                prior = stats["sparse_selected_bytes"]
                plan = scope._read_plan(ref, ranges, supported, stats, physical=physical)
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
        parallel = self._reads.parallel
        if len(batches) == 1 and (parallel is None or len(plans) == 1):
            return self._read_interval_batch(plans, stats, packed)
        order = None
        if self._packed_reorder and len(batches) > 1:
            original = len(batches)
            batches, order = _packed_rounds(plans, batches, self._packed_singletons)
            if order is not None and self._profile:
                self._profile.add(read_reordered_batches=1, read_reordered_calls_saved=original - len(batches))
        results = parallel.read(self, batches, stats) if parallel is not None else None
        if results is None:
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
        grouped = self._native_groups is not None
        start = perf_counter_ns()
        if grouped:
            mode = self.native_read_mode
            groups = [(p.ref.key, p.ranges) for p in plans]
            try:
                buffers = self._native_groups(mode, groups, trusted=self._native_read_trusted)
                if len(buffers) != len(plans):
                    raise RuntimeError("incomplete native group response")
            except BaseException:
                if self._profile:
                    self._profile.add(**{f"read_native_{mode}_failures": 1})
                raise
            calls, keys = 1, len(plans)
            if self._profile:
                nranges = sum(len(p.ranges) for p in plans)
                self._profile.add(read_native_group_calls=1, read_native_group_keys=keys,
                                  read_native_group_ranges=nranges, **{
                                      f"read_native_{mode}_calls": 1, f"read_native_{mode}_ranges": nranges,
                                      f"read_native_{mode}_bytes": sum(p.size for p in plans)})
            fetched = perf_counter_ns()
        else:
            requests = [(p.ref.key, start, length) for p in plans for start, length in p.ranges]
            nranges = len(requests)
            buffers = (self._native_batch(requests) if self._native_reader is not None
                       else self._reader.read_intervals(requests))
            fetched = perf_counter_ns()
            if packed and not callable(getattr(buffers, "compact_view", None)):
                raise RuntimeError("missing packed interval view")
            calls = getattr(buffers, "native_calls", None if self._ds_packed else 1)
            keys = len(plans) if self._ds_packed else getattr(buffers, "native_keys", nranges)
            max_calls = 1 if self._ds_packed else nranges
            if (len(buffers) != nranges or type(calls) is not int or not 1 <= calls <= max_calls
                    or type(keys) is not int or not calls <= keys <= nranges):
                raise RuntimeError("incomplete interval response or invalid native batch count")
        prior_copy = stats["sparse_copy_ns"]
        results = []
        index = size = count = exact = 0
        for plan in plans:
            try:
                results.append(_compact_read(plan, buffers, index, stats, grouped))
                size += plan.size
                if not plan.ref.chunk_bytes:
                    exact += plan.size
                count += 1
            except Exception as exc:
                results.append(exc.with_traceback(None))
            index += 1 if grouped else len(plan.ranges)
        checked = perf_counter_ns() - fetched - (stats["sparse_copy_ns"] - prior_copy)
        stats["native_calls"] += calls
        stats["native_keys"] += keys
        stats["materialized_bytes"] += size
        stats["native_ns"] += fetched - start
        stats["exact_bytes"] += exact
        stats["verified_bytes"] += size - exact
        stats["checksum_ns"] += checked
        if self._profile:
            if self._packed_singletons and nranges == len(plans):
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
        if type(other) is _Adoption:
            other = other._store
        types = (HiSparseStore, _PrivateStore, _GrantedStore)
        return (type(self) in types and type(other) in types
                and self.rh2d_mode == other.rh2d_mode == "staged"
                and self._native_reader is other._native_reader and self.native_read_mode == other.native_read_mode
                and self._reader is other._reader and self._reads is other._reads)

    def acquire_scoped_reads(self, items):
        """Read ordered (store, ref) pairs together while pinning each source's private lifetime."""
        refs, scopes = [], []
        for scope, ref in items:
            scope = self._check_read_scope(scope)
            scope._check_ref(ref)
            scopes.append(scope)
            refs.append(ref)
        if any(type(ref) is PageSlice for ref in refs):
            return self.acquire_scoped_sparse_reads((s, r, ((0, r.size),)) for s, r in zip(scopes, refs))[0]
        entries, fresh = self._reserve_scoped_reads(scopes, refs)
        return self._reads.acquire_batch(entries, fresh, self._load_read_batch, None, scopes)

    def _check_read_scope(self, scope):
        if not self.shares_read_session(scope):
            raise ValueError("scoped reads require the same staged reader and window")
        return scope._store if type(scope) is _Adoption else scope

    def _reserve_scoped_reads(self, scopes, refs):
        entered = 0
        try:
            for scope, ref in zip(scopes, refs, strict=True):
                if type(scope) in (_PrivateStore, _GrantedStore):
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
        if type(ref) is PageSlice:
            return self.acquire_reads([ref])[0]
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
        if type(ref) is not PageSlice:
            return self._subscribe(ref, executor)
        self._check_ref(ref)
        stats = self._sparse_stats()
        plan = self._read_plan(ref.parent, ((ref.offset, ref.size),), self.supports_read_intervals(), stats)
        begin = plan.ranges[0][0] if isinstance(plan, _SparsePlan) else 0

        def load(item):
            result = self._load_sparse_batch([item], stats=stats)[0]
            if isinstance(result, BaseException):
                raise result
            return result

        def ready(future):
            if not output.set_running_or_notify_cancel():
                if not future.cancelled() and not future.exception():
                    future.result().release()
                return
            try:
                lease = future.result()
                pos = ref.offset - begin
                output.set_result(ReadLease(lease.view[pos:pos + ref.size], lease.release))
            except BaseException as exc:
                output.set_exception(exc)

        self._enter_op(ref.op_id, writing=False)
        output = Future()
        try:
            pending = self._reads.subscribe(plan, load, executor, self._end_read)
        except BaseException:
            self._leave_op(ref.op_id)
            raise
        pending.add_done_callback(ready)
        return output

    def _owner_records(self, *keys):
        trace = self._profile if self._pd_profile else None
        if trace:
            start = perf_counter_ns()
        present = self._present(self._writer, list(keys))
        if trace:
            checked = perf_counter_ns()
        if len(present) != len(keys):
            raise RuntimeError("incomplete handoff lookup")
        found = [key for key, exists in zip(keys, present) if exists]
        values = self._writer.get(found) if found else []
        if len(values) != len(found) or any(v is None for v in values):
            raise RuntimeError("incomplete handoff read; retry")
        if trace:
            fetched = perf_counter_ns()
        records = dict(zip(found, values))
        result = [json.loads(records[key]) if key in records else None for key in keys]
        if trace:
            trace.add(pd_lookup_calls=1, pd_lookup_keys=len(keys), pd_lookup_ns=checked - start,
                      pd_get_calls=int(bool(found)), pd_get_keys=len(found), pd_get_ns=fetched - checked,
                      pd_decode_ns=perf_counter_ns() - fetched)
        return result

    def publish_request(self, ticket, entries, metadata):
        """Transfer exclusive private scopes and reference immutable public pages, root last."""
        return _RequestOffer(self, ticket).publish(entries, metadata)

    def request_status(self, ticket):
        return _RequestOffer(self, ticket).status()

    def cancel_request(self, ticket):
        return _RequestOffer(self, ticket).cancel()

    def finish_request(self, ticket):
        """Retire the producer. Release storage after the decoder has drained."""
        _RequestOffer(self, ticket).finish()

    def request_session(self, ticket):
        """Return the winning decoder nonce, or None if the offer is unclaimed."""
        gate, = self._owner_records(self._key("pd-gate", ticket))
        return gate.get("session") if gate else None

    def recover_request_offline(self, ticket, *, session, dma_fenced):
        """Recover an abandoned logical lease in a quiesced namespace.

        The operator must fence both producers and consumers, drain hardware and retire
        native grants first. This API neither revokes a transport key nor proves DMA idle.
        Return unsealed scopes to the original producer for writer-inventory cleanup.
        """
        if dma_fenced is not True:
            raise BufferError("external isolation and DMA drain must be confirmed")
        return _RequestOffer(self, ticket).recover(session)

    def purge_requests_offline(self, tickets):
        """Only for quiesced namespaces. Permanently retire the tickets and all producer secrets."""
        if isinstance(tickets, (str, bytes)):
            raise TypeError("expected a collection of retired tickets")
        unique = list(dict.fromkeys(tickets))
        width = int(os.getenv("DS_NATIVE_READ_PURGE_BATCH", "1"))
        if not 1 <= width <= 64:
            raise ValueError("expected 1..64 offline tickets per batch")
        for first in range(0, len(unique), width):
            offers = [_RequestOffer(self, t) for t in unique[first:first + width]]
            if len(offers) == 1 or not self._purge_collected(offers):
                for offer in offers:
                    offer.purge()

    def _purge_collected(self, offers):
        # Only completed transfers can share a deletion phase. Keep the recovery marker last.
        records = self._owner_records(*(key for o in offers for key in (o.retired, o.collected)))
        if not all(records):
            return False
        owners = {}
        for offer, retired in zip(offers, records[::2]):
            for scope in offer._sources(retired["sources"]):
                key = _PrivateStore(self, scope)._fence_key
                if owners.setdefault(key, offer.identity) != offer.identity:
                    raise CommitConflict("multiple transfers name the same scope")
        fences = list(owners)
        for i in range(0, len(fences), 500):
            keys = fences[i:i + 500]
            for key, value in zip(keys, self._owner_records(*keys)):
                if value and value.get("ticket") != owners[key]:
                    raise CommitConflict("scope belongs to a different transfer")
        for i in range(0, len(fences), 500):
            self._delete_existing(fences[i:i + 500])
        self._delete_existing([key for o in offers for key in (o.gate, o.end, o.intent, o.released, o.collector)])
        self._delete_existing([o.retired for o in offers])
        self._delete_existing([o.collected for o in offers])
        if self._profile:
            self._profile.add(pd_offline_batches=1, pd_offline_tickets=len(offers))
        return True

    def claim_request(self, ticket, claimant, *, expected_metadata=None):
        offer = _RequestOffer(self, ticket)
        with self._window.lock:
            if self._request_registry is None:
                self._request_registry = _Claims()
            registry = self._request_registry
        with registry.lock:
            claim = registry.claims.get(ticket)
            if claim is None:
                claim = _RequestClaim(offer, claimant, registry)
                registry.claims[ticket] = claim
            if claim.claimant != claimant:
                raise CommitConflict("request belongs to another claimant")
        try:
            return claim._open(expected_metadata)
        except (KeyError, ValueError, CommitConflict):
            if claim._private is None:
                registry.remove(claim)
            raise

    def handoff_status(self, ticket):
        end, gate = self._owner_records(self._key("handoff-end", ticket), self._key("handoff-gate", ticket))
        if end is not None:
            return end["state"]
        if gate is not None:
            return gate["state"]
        exists, = self._present(self._writer, [self._key("handoff-offer", ticket)])
        return "offered" if exists else "missing"

    def claim_handoff(self, ticket, claimant):
        """Claim one snapshot for this live client session. Retry with the same nonce."""
        _identifier(claimant)
        with self._window.lock:
            if self._claim_registry is None:
                self._claim_registry = _Claims()
            registry = self._claim_registry
        with registry.lock:
            claim = registry.claims.get(ticket)
            if claim is None:
                claim = ClaimedHandoff(self, ticket, claimant, registry)
                registry.claims[ticket] = claim
            if claim.claimant != claimant:
                raise CommitConflict("ticket belongs to another claimant")
        try:
            return claim._open()
        except (KeyError, ValueError, CommitConflict):
            if claim.store is None:
                registry.remove(claim)
            raise

    def purge_handoffs_offline(self, tickets):
        """Reclaim retired control records in a quiesced namespace; tickets cannot be reused."""
        for ticket in dict.fromkeys(tickets):
            owner = self._key("handoff-owner", ticket)
            journal = self._key("handoff-gc", ticket)
            reservation, cleanup = self._owner_records(owner, journal)
            if cleanup is None:
                if reservation is None:
                    continue
                scope = _PrivateStore(self, reservation["source"])
                retired, = self._owner_records(scope._retired_key)
                if retired != {"ticket": _identifier(ticket)}:
                    raise BufferError("source has not finished retiring the handoff")
                cleanup = {"retired": scope._retired_key, "fence": scope._fence_key}
                self._checked_record(journal, cleanup)
            self._delete_existing([owner, self._key("handoff-offer", ticket),
                                   self._key("handoff-gate", ticket), self._key("handoff-end", ticket),
                                   cleanup["retired"], cleanup["fence"]])
            self._delete_existing([journal])

    def private_decode_request(self):
        """Use the existing owner-confirmed receipt format only for newly allocated decode tails."""
        return self._private_request(None, True) if self._decode_data_receipts else self.private_request()

    def private_request(self, request_secret=None):
        return self._private_request(request_secret, self._private_data_receipts)

    def _private_request(self, request_secret, use_data_receipt):
        restoring = request_secret is not None
        if not restoring:
            request_secret = ("dr1-" if use_data_receipt else "") + uuid.uuid4().hex
        data_receipt = isinstance(request_secret, str) and bool(_DATA_RECEIPT_SECRET.fullmatch(request_secret))
        if isinstance(request_secret, str) and re.match(r"dr[0-9]+-", request_secret) and not data_receipt:
            raise ValueError("unsupported private request secret version")
        scope = self._key("private-d1" if data_receipt else "private", request_secret)
        private = _PrivateStore(self, scope)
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


class _PrivateStore(HiSparseStore):
    def __init__(self, parent, scope):
        prefix, _, suffix = scope.rpartition(".") if isinstance(scope, str) else ("", "", "")
        data_receipt = prefix == parent._scope + ".private-d1"
        if (not _DIGEST.fullmatch(suffix) or (data_receipt and parent.durable)
                or (not data_receipt and prefix != parent._scope + ".private")):
            raise ValueError("handoff references a different namespace or unsupported private format")
        if parent._private_config is not None:
            self.__dict__.update(parent._private_config)
            self._private_config = parent._private_config
            self._scope = "hs1." + _identifier(scope) + ".m"
            self.native_read_prebind, self.native_read_prebind_bytes = "lazy", 0
            self._cached_read_epoch = 0
            self._journal = self._scope_write_profile = self._live_manifests = None
            self._claim_registry = self._request_registry = self._public_rows = None
        else:
            super().__init__(parent._reader, parent.window_bytes, owner_client=parent._writer,
                             namespace=scope, durable=parent.durable, rh2d_mode=parent.rh2d_mode,
                             device_read_provider=parent._device_read_provider,
                             host_cache_provider=parent._host_cache_provider, expected_owner_id=parent._expected_owner_id,
                             sparse_chunk_bytes=parent.sparse_chunk_bytes,
                             sparse_index_max_bps=parent.sparse_index_max_bps, live_manifest_bytes=0,
                             native_read_mode=parent.native_read_mode, native_read_trusted=parent._native_read_trusted,
                             packed_intervals=parent.packed_intervals, integrity_mode=parent.integrity_mode,
                             integrity_sample_bps=parent.integrity_sample_bps)
        self._window = parent._window
        self._reads = parent._reads
        self._device_gather_fault = parent._device_gather_fault
        self._profile = parent._profile
        self._data_receipt = data_receipt
        self.confirm_created = parent._private_confirm
        identity = os.getenv("HISPARSE_DECODE_IDENTITY", "0")
        if identity not in ("0", "1"):
            raise ValueError("HISPARSE_DECODE_IDENTITY must be 0 or 1")
        self.decode_identity = (identity == "1" and self.confirm_created and self._native_reader is not None
                                and not data_receipt)
        self.extent_pages = parent.extent_pages
        self.request_index_format = parent.request_index_format
        self.extent_batch = (parent._pd_extents if self.confirm_created and self.request_index_format == "compact"
                             and self.extent_pages > 1 else 0)
        self._extents = {}
        self._indexed_scope = self._indexed_parents = None
        self.native_commit_bind = parent.native_commit_bind
        self._write_grants = None
        self._grant_members = {}
        self._native_nx_batch = parent._native_nx_batch
        self._packed_reorder = parent._packed_reorder
        self._native_groups = parent._native_groups
        self._parent = parent
        self._source_scope = scope
        self._sealed_ticket = None
        self._delegated = False
        self._cached_versions = None
        self._retired = False
        self._ops = set()
        self._active = {}
        self._lock = threading.Lock()
        self._closed = False

    @property
    def _fence_key(self):
        return self._key("handoff", "source")

    @property
    def _retired_key(self):
        return self._key("handoff", "retired")

    def _require_mutable(self):
        if self._sealed_ticket is not None:
            raise RuntimeError("source is sealed for a P/D handoff")

    def _index_page(self, table, page_id, ref, valid_mask):
        domain = self._reads.row_domain
        if domain is None or type(ref) not in (ObjectRef, PageSlice):
            return False
        with self._lock:
            if self._closed:
                raise ValueError("private request closed")
            self._require_mutable()
            self._check_ref(ref)
            parent = _physical(ref)
            if parent.chunk_bytes or self.requires_full_verification(parent):
                return False
            if type(self) is _GrantedStore:
                identity = parent.key, ref.size
            else:
                identity = parent.op_id
                if identity not in self._ops or (type(ref) is ObjectRef and parent in self._extents):
                    return False
            grant = self._index_grant(domain, identity, parent, ref.size)
            table.set(page_id, grant, ref.offset if type(ref) is PageSlice else 0, valid_mask)
            return True

    def _index_grant(self, domain, identity, parent, page_bytes):
        if self._indexed_scope is None:
            self._indexed_scope = domain.scope()
            self._indexed_parents = {}
        if identity not in self._indexed_parents:
            grant = self._indexed_scope.parent(parent.key, parent.size, page_bytes)
            self._indexed_parents[identity] = parent, grant
        else:
            entry = self._indexed_parents[identity]
            if entry is None:
                raise BufferError("private row parent is retiring")
            bound, grant = entry
            if bound is not parent and bound != parent:
                raise CommitConflict("different native row parent for one operation")
        return grant

    def _close_row_scope(self):
        if self._indexed_scope is not None:
            if not self._indexed_scope.close():
                raise BufferError("drain indexed reads before releasing the scope")
            self._indexed_scope = self._indexed_parents = None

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
        if isinstance(op_ids, (str, bytes)):
            raise TypeError("supply a collection of operation IDs")
        ops = tuple(dict.fromkeys(op_ids))
        with self._lock:
            self._require_mutable()
            if self._active:
                raise BufferError("private request still has active accesses")
            self._close_row_scope()
            self._closed = True
            self._release_all_grants()
            super().purge_offline(ops)
            self._delete_existing([self._fence_key])

    def _enter_op(self, op_id, *, writing):
        if writing:
            _identifier(op_id)
        with self._lock:
            if self._closed:
                raise ValueError("private request closed")
            self._require_mutable()
            if writing:
                self._ops.add(op_id)
            self._active[op_id] = self._active.get(op_id, 0) + 1

    def _leave_op(self, op_id):
        with self._lock:
            self._active[op_id] -= 1
            if not self._active[op_id]:
                del self._active[op_id]

    def _check_ref(self, ref):
        if type(ref) is ObjectRef and ref.digest is None and not self.decode_identity:
            raise ValueError("terminal decode reads require the enabled standard native path")
        self._check_stored_ref(ref)

    def _check_stored_ref(self, ref):
        if type(ref) is ObjectRef and ref.digest is None:
            prefix = f"{self._key('data4', ref.op_id)}.{ref.size}."
            if (self.durable or self._data_receipt or ref.durable is not False or ref.chunk_bytes
                    or type(ref.size) is not int
                    or ref.size < 1 or not isinstance(ref.key, str) or not ref.key.startswith(prefix)
                    or not _DIGEST.fullmatch(ref.key[len(prefix):])):
                raise ValueError("invalid private decode identity")
            return
        if type(ref) is not PageSlice:
            return super()._check_ref(ref)
        info = self._extents.get(ref.parent)
        slot = ref.offset // ref.size
        if (not info or info[0] != ref.size or not (info[2] >> slot) & 1
                or ref.digest != _page_digest(info[1], slot)):
            raise ValueError("page outside live private extent")

    def commit_extent(self, write, page_bytes):
        if (write.store is not self or write.decode_ref is not None
                or type(page_bytes) is not int or page_bytes <= 0):
            raise ValueError("invalid extent write")
        count, extra = divmod(write.size, page_bytes)
        if extra or not 2 <= count <= self.extent_pages or write.size > _PACKED_BYTES:
            raise ValueError("extent exceeds page or byte limit")
        self._enter_op(write.op_id, writing=True)
        try:
            return self._seal_extent(write, page_bytes, count)
        finally:
            self._leave_op(write.op_id)

    def _seal_extent(self, write, page_bytes, count):
        digests = None
        if self.request_index_format == "hsp3":
            start = perf_counter_ns() if self._profile else 0
            digests = b"".join(hashlib.sha256(write.view[i:i + page_bytes]).digest()
                               for i in range(0, write.size, page_bytes))
            if self._profile:
                self._profile.add(extent_page_hashes=count, extent_page_hash_bytes=write.size,
                                  extent_page_hash_ns=perf_counter_ns() - start)
        with write.view[:] as data:
            try:
                parent = self.commit(write)
            except (OSError, RuntimeError):
                parent = self.query_commit(write.op_id)
                if parent is None or parent.size != write.size or parent.digest != _digest(data):
                    raise
                self.abort(write)
        with self._lock:
            state = (page_bytes, digests, (1 << count) - 1)
            if self._extents.setdefault(parent, state) != state:
                raise CommitConflict("different or partially retired extent")
        if self._profile:
            self._profile.add(extents_written=1, extent_pages_written=count, extent_bytes_written=parent.size,
                              extent_page_hashes=0, extent_page_hash_bytes=0, extent_page_hash_ns=0)
        return tuple(PageSlice(parent, i * page_bytes, page_bytes, _page_digest(digests, i))
                     for i in range(count))

    def put_extent(self, op_id, pages):
        pages = [memoryview(p).cast("B") for p in pages]
        if not 2 <= len(pages) <= self.extent_pages:
            raise ValueError("invalid extent page count")
        size = len(pages[0])
        if not size or len(pages) * size > _PACKED_BYTES or any(len(p) != size for p in pages):
            raise ValueError("expected equal length pages in one extent")
        write = self.begin_write(op_id, len(pages) * size)
        try:
            for i, page in enumerate(pages):
                write.view[i * size:(i + 1) * size] = page
            return self.commit_extent(write, size)
        except BaseException:
            self.abort(write)
            raise


    def put_extents(self, items, page_bytes):
        """Borrow frozen HSP4 parents through synchronous acknowledgement, return slices in input order.

        Do not mutate aliases before return. On partial failure retry identical IDs and bytes, or
        close the private scope. Each parent has its own receipt. Only publish_request exposes the root.
        """
        items = tuple(items)
        if (not 0 < len(items) <= self.extent_batch or type(page_bytes) is not int or page_bytes <= 0):
            raise ValueError("invalid or disabled extent batch")
        pending, counts = {}, []
        for op_id, data in items:
            _identifier(op_id)
            if (op_id in pending or not isinstance(data, memoryview) or not data.readonly
                    or not data.c_contiguous or data.format not in ("B", "b", "c") or data.nbytes > _PACKED_BYTES):
                raise ValueError("expected distinct frozen byte extents")
            count, extra = divmod(data.nbytes, page_bytes)
            if extra or not 2 <= count <= self.extent_pages:
                raise ValueError("invalid extent page count")
            pending[op_id] = data.cast("B")
            counts.append(count)
        size = sum(counts) * page_bytes
        if size > _PACKED_BYTES:
            raise ValueError("extent batch exceeds byte limit")
        with ExitStack() as active:
            self._window.reserve(size)
            active.callback(self._window.release, size)
            for op_id in pending:
                self._enter_op(op_id, writing=True)
                active.callback(self._leave_op, op_id)
            try:
                workers = min(len(items), self._pd_hash_workers) if size >= 2 << 20 else 0
                if workers > 1:
                    parents = self._commit_group(pending, None, hash_workers=workers)
                else:
                    parents = self._commit_group(pending, None)
            except CommitConflict:
                raise
            except (OSError, RuntimeError):
                parents = [self.query_commit(op_id) for op_id in pending]
                if any(ref is None or ref.size != len(data) or ref.digest != _digest(data)
                       for ref, data in zip(parents, pending.values(), strict=True)):
                    raise
            states = {ref: (page_bytes, None, (1 << count) - 1)
                      for ref, count in zip(parents, counts, strict=True)}
            with self._lock:
                if any(self._extents.get(ref, state) != state for ref, state in states.items()):
                    raise CommitConflict("different or partially retired extent")
                self._extents.update(states)
            if self._profile:
                self._profile.add(extents_written=len(parents), extent_pages_written=sum(counts),
                                  extent_bytes_written=size, pd_extent_groups=1, pd_extent_parents=len(parents),
                                  pd_extent_borrowed_bytes=size, write_sealed_borrowed_bytes=size)
            return tuple(PageSlice(parent, i * page_bytes, page_bytes, None)
                         for parent, count in zip(parents, counts, strict=True) for i in range(count))

    def commit_decode_batch(self, leases):
        """Commit independent frozen pages in order. Retry open leases individually after failure."""
        pages = tuple(leases)
        if not pages or len(pages) > 256 or not self.confirm_created or self.durable:
            return NotImplemented
        if self.native_commit_bind and getattr(self._writer, "supports_immutable_groups", False) is not True:
            return NotImplemented
        if any(type(w) is not WriteLease or type(w.store) is not _PrivateStore
               or w.store._parent is not self._parent or w.store._data_receipt != self._data_receipt
               for w in pages):
            return NotImplemented
        if pages[0].store is not self or len({(w.store._scope, w.op_id) for w in pages}) != len(pages):
            raise ValueError("invalid first store or duplicate private write")
        with ExitStack() as holds:
            for w in sorted(pages, key=id):
                holds.enter_context(w._lock)
                if w._state != "open":
                    raise ValueError("expected open decode leases")
            refs = self._seal_pages(pages)
            for w, ref in zip(pages, refs):
                w._receipt = ref
                w._finish("committed")
            return refs

    def _seal_pages(self, pages):
        profile = self._profile
        start = perf_counter_ns() if profile else 0
        samples = Counter() if profile else None
        refs = [w.decode_ref or w.store._payload_ref(w.op_id, w.view) for w in pages]
        hashed = perf_counter_ns() if profile else 0
        records = [_encode({"type": "object", "ref": ref.to_dict()}) for ref in refs]

        def metadata(kind):
            entries = [(w.store._key(kind, w.op_id), record) for w, record in zip(pages, records)]
            self._write_group(entries, None, kind, samples)

        try:
            encoded = perf_counter_ns() if self._seal_timing and profile else 0
            metadata("intent")
            sending = perf_counter_ns() if profile else 0
            groups = None
            if self.native_commit_bind:
                groups = tuple(w.store._reserve_grants([ref]) for w, ref in zip(pages, refs))
            entries = [(ref.key, w.view) for w, ref in zip(pages, refs)]
            paired = NotImplemented
            if self._seal_pairs and not self._data_receipt and self._seal_phase == "all":
                pair = getattr(type(self._writer), "_seal_pairs", None)
                if callable(pair):
                    receipts = [(w.store._key("receipt", w.op_id), rec) for w, rec in zip(pages, records)]
                    frozen = [(key, value.toreadonly()) for key, value in entries]
                    paired = pair(self._writer, frozen, receipts, groups)
            if paired is NotImplemented:
                outcomes = self._confirmed_set(entries, grant_set=groups)
            else:
                if len(paired) != len(entries):
                    raise RuntimeError("incomplete seal pair results")
                outcomes = [(v[0], v[1]) for v in paired]
            sent = perf_counter_ns() if profile else 0
            for w, ref, (created, bound) in zip(pages, refs, outcomes):
                if ref.digest is None and bound and not created:
                    raise RuntimeError("invalid commit-and-bind reply")
                if not (created or bound):
                    w.store._verify_memory_commit([ref], {ref.op_id: w.view})
            received = perf_counter_ns() if profile else 0
            if paired is not NotImplemented:
                retry = [entry for entry, v in zip(receipts, paired) if not v[2]]
                if retry:
                    self._write_group(retry, None, "receipt", samples)
                if profile:
                    samples.update(write_pair_groups=1, write_pair_keys=len(entries),
                                   write_pair_receipts=len(entries) - len(retry), write_pair_retry_keys=len(retry),
                                   write_pair_wall_ns=sent - sending,
                                   write_pair_data_service_ns=sum(v[3] for v in paired),
                                   write_pair_receipt_service_ns=sum(v[4] for v in paired))
            elif not self._data_receipt:
                metadata("receipt")
        except BaseException:
            if profile:
                profile.add(write_failed_groups=1, **samples)
            raise
        if profile:
            if self._seal_timing:
                pages[0]._seal_stages = dict(
                    begin=start, hashed=hashed, encoded=encoded, intents=sending, data=sent,
                    verified=received, done=perf_counter_ns(), paired=paired is not NotImplemented,
                    pairs=samples["write_pair_receipts"], data_service_ns=samples["write_pair_data_service_ns"],
                    receipt_service_ns=samples["write_pair_receipt_service_ns"])
            self._record_created(samples, "data", entries, [created for created, _ in outcomes])
            self._record_write_sizes(samples, refs, records)
            samples.update(write_decode_batch_calls=1, write_decode_batch_pages=len(pages),
                           write_batch_groups=1, write_checksum_ns=hashed - start,
                           write_decode_identity_keys=sum(w.decode_ref is not None for w in pages),
                           write_decode_identity_bytes=sum(w.size for w in pages if w.decode_ref is not None),
                           write_owner_ns=received - sending, write_metadata_ns=sending - hashed + perf_counter_ns() - received,
                           write_native_batch_calls=1, write_data_set_ns=sent - sending if paired is NotImplemented else 0,
                           write_data_set_calls=1, write_data_set_keys=len(pages))
            if groups:
                bound = sum(installed for _, installed in outcomes)
                samples.update(write_commit_bind_keys=bound, write_commit_bind_misses=len(pages) - bound)
            if self._data_receipt:
                samples["write_data_receipts"] = len(pages)
            profile.add(commits=len(pages), committed_bytes=sum(w.size for w in pages), **samples)
            for w in pages:
                if w.store._scope_write_profile is not None:
                    w.store._scope_write_profile.add(write_decode_batch_pages=1, write_decode_batch_bytes=w.size)
        return refs

    def begin_decode_write(self, op_id, payload):
        """Borrow a frozen final decode page. A new lease always gets a distinct identity."""
        if not self.decode_identity:
            return self.begin_sealed_write(op_id, payload)
        nonce = os.urandom(32).hex()
        lease = self.begin_sealed_write(op_id, payload)
        try:
            key = f"{self._key('data4', op_id)}.{lease.size}.{nonce}"
            lease._decode_ref = ObjectRef(key, lease.size, None, False, op_id)
            return lease
        except BaseException:
            self.abort(lease)
            raise

    def begin_sealed_write(self, op_id, payload):
        """Borrow frozen private bytes until commit succeeds or abort releases the lease.

        The caller must drain all writers and forbid writes through any alias until release.
        """
        if self.durable:
            raise ValueError("sealed writes require a non-durable private request")
        if not isinstance(payload, memoryview):
            raise TypeError("sealed payload must be a memoryview")
        if (not payload.readonly or not payload.c_contiguous or not payload.nbytes
                or payload.itemsize != 1 or payload.format not in ("B", "b", "c")):
            raise ValueError("sealed payload must contain nonempty read-only contiguous bytes")
        size = payload.nbytes
        self._enter_op(op_id, writing=True)
        try:
            self._window.reserve(size)
            try:
                lease = WriteLease(self, op_id, size, sealed=payload)
                if self._profile:
                    self._profile.add(write_sealed_borrowed_bytes=size)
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
        self._check_stored_ref(ref)
        if ref.op_id != op_id:
            raise CommitConflict("intent does not match the private operation")
        return ref

    def _confirm_payloads(self, refs):
        owner = self._expected_owner_id
        confirmed = True
        for ref, (size, workers) in zip(refs, self.locations(refs)):
            if size == 0 or not workers:
                confirmed = False
            elif size != ref.size:
                raise CommitConflict("private payload length differs from immutable intent")
            elif owner is not None and owner not in workers:
                raise RuntimeError("private payload is missing from the fixed owner")
        if confirmed:
            memory = [ref for ref in refs if ".m.data3." in ref.key]
            if memory:
                self._verify_memory_commit(memory)
        return confirmed

    def query_commit(self, op_id):
        if not self._data_receipt:
            return super().query_commit(op_id)
        record, = self._owner_records(self._key("intent", op_id))
        if record is None:
            return None
        ref = self._private_intent_ref(op_id, record)
        return ref if self._confirm_payloads([ref]) else None

    def _confirm_handoff(self, refs):
        kind = "intent" if self._data_receipt else "receipt"
        for offset in range(0, len(refs), 1000):
            chunk = refs[offset:offset + 1000]
            keys = [self._key(kind, ref.op_id) for ref in chunk]
            records = self._owner_records(*keys) if self._data_receipt else self._read_records(keys)
            for ref, record in zip(chunk, records):
                if record != {"type": "object", "ref": ref.to_dict()}:
                    raise ValueError("handoff contains an unconfirmed private shard")
            if self._data_receipt and not self._confirm_payloads(chunk):
                raise ValueError("handoff contains an unconfirmed private payload")

    def _reserve_grants(self, refs):
        # Keep the group discoverable after an ambiguous write or a lost reply.
        with self._lock:
            if self._write_grants is None:
                self._write_grants = uuid.uuid4().hex
            group = self._write_grants
            self._grant_members.update((ref.op_id, ref.key) for ref in refs)
            return group

    def _commit_with_grants(self, refs, pending, samples):
        group = self._reserve_grants(refs)
        writer = self._writer
        entries = [(ref.key, pending[ref.op_id]) for ref in refs]
        started = perf_counter_ns() if samples is not None else 0
        batch = len(entries) > 1 and callable(getattr(writer, "set_immutable_batch_and_bind", None))
        created = None
        if self.confirm_created:
            reply = self._confirmed_set(entries, grant_set=group)
            created = [pair[0] for pair in reply]
            flags = [pair[1] for pair in reply]
            if samples is not None:
                self._record_created(samples, "data", entries, created)
            batch = True
        elif batch:
            flags = writer.set_immutable_batch_and_bind(entries, grant_set=group, trusted=True)
        else:
            flags = [writer.set_immutable_and_bind(key, value, grant_set=group, trusted=True)
                     for key, value in entries]
        if (len(flags) != len(refs) or any(type(flag) is not bool for flag in flags)
                or any(ref.digest is None and flags[i] and not (created and created[i])
                       for i, ref in enumerate(refs))):
            raise RuntimeError("invalid commit-and-bind reply")
        if samples is not None:
            samples.update(write_commit_bind_keys=sum(flags), write_commit_bind_misses=len(flags) - sum(flags),
                           write_data_set_ns=perf_counter_ns() - started,
                           write_data_set_calls=1 if batch else len(flags), write_data_set_keys=len(flags))
        return [ref for i, ref in enumerate(refs) if not flags[i] and not (created and created[i])]

    def _release_ops(self, ops):
        targets = [op for op in ops if op in self._grant_members]
        if not targets:
            return
        if len(targets) == len(self._grant_members):
            self._release_all_grants()
            return
        for start in range(0, len(targets), _NATIVE_GET_LIMIT):
            batch = targets[start:start + _NATIVE_GET_LIMIT]
            self._native_reader.release_native_grants(self._write_grants, [self._grant_members[x] for x in batch])
            for op in batch:
                del self._grant_members[op]

    def _release_all_grants(self):
        if self._write_grants is not None:
            self._native_reader.release_native_grants(self._write_grants)
            self._grant_members.clear()
            self._write_grants = None

    def _discard(self, op_id, expected=None):
        if op_id in self._active:
            raise BufferError("private object still has active accesses")
        entry = self._indexed_parents.get(op_id) if self._indexed_parents else None
        if entry is not None:
            bound, grant = entry
            if expected is not None and bound != expected:
                raise CommitConflict("ref does not match the indexed operation")
            if not grant.retire():
                raise BufferError("private object still has indexed reads")
            # A partial DS delete must not allow re-admission before retry.
            self._indexed_parents[op_id] = None
        if self._cached_versions is not None:
            self._cached_versions.pop(op_id, None)
        intent = self._key("intent", op_id)
        record, = self._owner_records(intent)
        if record is not None:
            ref = self._private_intent_ref(op_id, record)
            if expected is not None and ref != expected:
                raise CommitConflict("ref does not match the private operation")
            self._release_ops([op_id])
            self._drop_native_keys([ref.key])
            self._delete_existing(self._payload_keys(op_id, ref.key))
            self._delete_known([intent])
        else:
            self._release_ops([op_id])
        self._ops.discard(op_id)
        if self._indexed_parents:
            self._indexed_parents.pop(op_id, None)

    def discard(self, ref):
        self._check_ref(ref)
        with self._lock:
            self._require_mutable()
            if type(ref) is PageSlice:
                self._check_ref(ref)
                size, digests, mask = self._extents[ref.parent]
                remaining = mask & ~(1 << (ref.offset // size))
                if remaining:
                    entry = self._indexed_parents.get(ref.op_id) if self._indexed_parents else None
                    if entry is not None:
                        entry[1].revoke(ref.offset)
                    self._extents[ref.parent] = size, digests, remaining
                    return
                self._discard(ref.op_id, ref.parent)
                del self._extents[ref.parent]
            elif ref in self._extents:
                raise BufferError("release individual pages or close the private request")
            else:
                self._discard(ref.op_id, ref)

    def _discard_group(self, op_ids):
        intents = [self._key("intent", op_id) for op_id in op_ids]
        records = self._owner_records(*intents)
        targets, live_intents = [], []
        for op_id, intent, record in zip(op_ids, intents, records):
            if record is None:
                continue
            ref = self._private_intent_ref(op_id, record)
            targets.extend(self._payload_keys(op_id, ref.key))
            live_intents.append(intent)
        self._release_ops(op_ids)
        self._drop_native_keys([k for k in targets if ".receipt." not in k])
        # Keep intents available to a retry until every payload and receipt has been removed.
        if targets:
            self._delete_existing(targets)
            self._delete_known(live_intents)
        self._ops.difference_update(op_ids)
        if self._profile:
            self._profile.add(close_batch_groups=1, close_batch_ops=len(op_ids))

    def close(self, *, batch_size=1):
        if type(batch_size) is not int or not 1 <= batch_size <= PrivateRequest.max_close_batch_size:
            raise ValueError("close batch_size must be in [1, 500]")
        with self._lock:
            if self._retired or self._delegated:
                return
            self._require_mutable()
            if self._active:
                raise BufferError("private request still has active accesses")
            self._close_row_scope()
            self._closed = True
            self._release_all_grants()
            ops = tuple(self._ops)
            if batch_size == 1:
                for op_id in ops:
                    self._discard(op_id)
            else:
                if self._cached_versions is not None:
                    self._cached_versions.clear()
                for offset in range(0, len(ops), batch_size):
                    self._discard_group(ops[offset:offset + batch_size])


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

    def put_extent(self, op_id, pages):
        return self.store.put_extent(op_id, pages)

    def put_extents(self, items, page_bytes):
        return self.store.put_extents(items, page_bytes)

    def close(self, *, batch_size=1):
        """Call after handoff and all local and remote consumers have drained."""
        self.store.close(batch_size=batch_size)


    def seal_handoff(self, ticket, shards, metadata):
        """Freeze the source owner and publish an immutable private snapshot."""
        ticket_hash = _identifier(ticket)
        store = self.store
        parent = store._parent
        if not isinstance(metadata, dict) or not isinstance(shards, Mapping):
            raise TypeError("handoff requires JSON metadata and a shard mapping")
        refs = {}
        for role, ref in shards.items():
            _identifier(role)
            store._check_ref(ref)
            if ref.digest is None:
                raise ValueError("terminal decode pages cannot be transferred")
            refs[role] = ref.to_dict()
        record = {"source": store._source_scope, "shards": refs, "metadata": metadata}
        payload = _encode(record)
        reservation = {"source": store._source_scope, "digest": _digest(payload)}
        with store._lock:
            if store._closed or store._sealed_ticket not in (None, ticket_hash):
                raise CommitConflict("source already retired or sealed for a different ticket")
            if store._active:
                raise BufferError("drain source accesses before sealing")
            existing, = parent._owner_records(parent._key("handoff-owner", ticket))
            if existing is not None and existing != reservation:
                raise CommitConflict("ticket already reserved for different snapshot bytes")
            unique = list(dict.fromkeys(shards.values()))
            store._confirm_handoff(unique)
            store._close_row_scope()
            store._release_all_grants()
            store._drop_native_keys([ref.key for ref in unique])
            previous = store._sealed_ticket
            store._sealed_ticket = ticket_hash
            fence = {"state": "sealed", "ticket": ticket_hash, "ops": sorted(store._ops),
                     "offer_digest": reservation["digest"]}
            try:
                store._checked_record(store._fence_key, fence)
            except CommitConflict:
                store._sealed_ticket = previous
                raise
            parent._checked_record(parent._key("handoff-owner", ticket), reservation)
            status = parent.handoff_status(ticket)
            if status in ("acked", "aborted"):
                return
            if status == "cancelled":
                raise CommitConflict("handoff was cancelled")
            key = parent._key("handoff-offer", ticket)
            parent._writer.set_immutable(key, payload, durable=store.durable,
                                         dependencies=sorted({r.key for r in shards.values()}))
            if parent._writer.get([key])[0] != payload:
                raise CommitConflict("handoff snapshot already differs")

    def cancel_handoff(self, ticket):
        """Return false if decode already won the claim/cancel race."""
        with self.store._lock:
            self._check_ticket(ticket)
            parent = self.store._parent
            owner_key = parent._key("handoff-owner", ticket)
            fence, reservation = parent._owner_records(self.store._fence_key, owner_key)
            if reservation is None and fence and fence.get("ticket") == _identifier(ticket):
                reservation = {"source": self.store._source_scope, "digest": fence["offer_digest"]}
                parent._checked_record(owner_key, reservation)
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
            reservation, = parent._owner_records(parent._key("handoff-owner", ticket))
            owns_ticket = reservation is not None and reservation["source"] == store._source_scope
            if reservation is None or (owns_ticket and parent.handoff_status(ticket) not in
                                       ("acked", "aborted", "cancelled")):
                raise BufferError("handoff has no terminal receipt")
            if store._active:
                raise BufferError("source has active readers")
            store._close_row_scope()
            store._closed = True
            if owns_ticket:
                receipt, gate = parent._owner_records(parent._key("handoff-end", ticket),
                                                       parent._key("handoff-gate", ticket))
                if receipt is None and (not gate or gate["state"] != "cancelled"):
                    raise BufferError("missing terminal decision")
                if receipt is not None and receipt["state"] == "acked":
                    store._ops.difference_update(receipt.get("adopted", ()))
                parent._delete_existing([parent._key("handoff-offer", ticket)])
            for op_id in tuple(store._ops):
                store._discard(op_id)
            store._checked_record(store._retired_key, {"ticket": _identifier(ticket)})
            store._delete_existing([store._fence_key])
            store._retired = True


class _Claims:
    def __init__(self):
        self.session_id = uuid.uuid4().hex
        self.lock = threading.Lock()
        self.claims = {}

    def remove(self, claim):
        with self.lock:
            if self.claims.get(claim.ticket) is claim:
                del self.claims[claim.ticket]


class _SnapshotReader:
    def __init__(self, store, refs):
        self._store = store
        self._allowed = refs if isinstance(refs, _SlicePermissions) else frozenset(refs)

    @property
    def native_read_mode(self):
        return self._store.native_read_mode

    def read_mapping_cache(self, factory):
        return self._store.read_mapping_cache(factory)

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
    def __init__(self, parent, ticket, claimant, registry):
        self._parent = parent
        self._registry = registry
        self.ticket = ticket
        self.claimant = claimant
        self._gate = {"state": "claimed", "claimant": _identifier(claimant), "session": registry.session_id}
        self._lock = threading.Lock()
        self._verdict = None
        self._adoption = None
        self.store = None

    def adopt(self):
        with self._lock:
            if self._verdict:
                raise CommitConflict("handoff already concluded")
            if self._adoption is None:
                private = {self._source._source_scope: list(self.shards.values())}
                self._adoption = _Adoption(self._parent, self.ticket, self.shards, private)
            return self._adoption

    def _open(self):
        with self._lock:
            if self.store is not None:
                return self
            p = self._parent
            offer, end, reservation = p._owner_records(
                p._key("handoff-offer", self.ticket), p._key("handoff-end", self.ticket),
                p._key("handoff-owner", self.ticket))
            if end is not None:
                raise CommitConflict("handoff already concluded")
            if offer is None:
                raise KeyError("handoff has no live offer")
            source = offer["source"]
            self._source = _PrivateStore(p, source)
            if reservation != {"source": source, "digest": _digest(_encode(offer))}:
                raise CommitConflict("handoff offer differs from the owner's reservation")
            shards = {role: ObjectRef.from_dict(record) for role, record in offer["shards"].items()}
            for ref in shards.values():
                if ref.digest is None:
                    raise ValueError("terminal decode pages cannot be transferred")
                self._source._check_ref(ref)
            if not isinstance(offer["metadata"], dict):
                raise ValueError("invalid handoff metadata")
            p._checked_record(p._key("handoff-gate", self.ticket), self._gate)
            self.shards = MappingProxyType(shards)
            self.metadata = offer["metadata"]
            self.store = _SnapshotReader(self._source, shards.values())
            return self

    def _finish(self, verdict):
        with self._lock:
            if self._verdict not in (None, verdict):
                raise CommitConflict("receiver already selected another handoff outcome")
            with self._source._lock:
                if self._source._active:
                    raise BufferError("drain snapshot DMA and release read leases before acknowledging")
                self._source._close_row_scope()
                self._source._closed = True
            receipt = {"state": verdict, "claimant": self._gate["claimant"]}
            if self._adoption is not None:
                if verdict == "aborted":
                    self._adoption._resolve(False)
                else:
                    receipt["adopted"] = sorted({ref.op_id for ref in self.shards.values()})
            self._verdict = verdict
            self._parent._checked_record(self._parent._key("handoff-end", self.ticket), receipt)
            if self._adoption is not None and verdict == "acked":
                self._adoption._resolve(True)
            self._registry.remove(self)

    def ack(self):
        self._finish("acked")

    def abort(self):
        self._finish("aborted")


class _GrantedStore(_PrivateStore):
    """Only refs named in the admitted page index are readable."""

    def __init__(self, parent, ticket, refs):
        super().__init__(parent, parent._key("private", ticket))
        self._allowed = refs if isinstance(refs, _SlicePermissions) else frozenset(refs)

    def _check_ref(self, ref):
        if ref not in self._allowed:
            raise ValueError("shard outside transferred snapshot")

    def _enter_op(self, op_id, *, writing):
        if writing:
            raise ValueError("read-only snapshot")
        super()._enter_op(op_id, writing=False)

    def cached_read_version(self, ref):
        self._check_ref(ref)
        with self._lock:
            if self._closed:
                raise ValueError("transferred snapshot closed")
            return self._cached_read_epoch, self


class _Adoption(_SnapshotReader):
    """D acquires independent logical references before P can detach."""

    def __init__(self, parent, ticket, shards, private, *, request=False):
        self._request = _RequestOffer(parent, ticket) if request else None
        self._legacy_offer = None if request else parent._key("handoff-offer", ticket)
        self._shards = shards
        self._grant_set = self._prepared_keys = None
        self._prepare_failed = False
        self._private = private
        self._holds = []
        self._guard = threading.Lock()
        self._state = "prepared"
        self._parent = parent
        table = shards if isinstance(shards, _SliceTable) else None
        store = _GrantedStore(parent, ticket, table.allowed if table else shards.values())
        super().__init__(store, store._allowed)
        physical = table.physical if table else shards.values()
        keys = list(dict.fromkeys(ref.key for ref in physical))
        try:
            if self._request:
                started = perf_counter_ns() if parent._profile else 0
                self._holds.append(parent._hold_keys(ticket, {}, [self._request.root]))
                parent._validate_retained(ticket, [self._request.root, *keys])
                if parent._profile:
                    parent._profile.add(pd_logical_holds=1, pd_lease_objects=len(keys),
                                        pd_lease_acquire_ns=perf_counter_ns() - started)
            else:
                for start in range(0, len(keys), 500):
                    batch = keys[start:start + 500]
                    self._holds.append(parent._hold_keys(ticket, {}, batch))
                    parent._validate_retained(ticket, batch)
        except BaseException:
            self._drop_holds()
            raise

    def reader(self, role):
        if role not in self._shards:
            raise KeyError(role)
        return self

    def shares_read_session(self, other):
        return self._store.shares_read_session(other)

    def supports_native_rows(self):
        return self._store.supports_native_rows()

    def supports_native_index(self):
        return self._store.supports_native_index()

    def supports_indexed_pairs(self):
        return self._store.supports_indexed_pairs()

    def new_row_index(self, page_rows):
        return self._store.new_row_index(page_rows)

    def submit_indexed_rows(self, *args, **kwargs):
        return self._store.submit_indexed_rows(*args, **kwargs)

    @property
    def async_indexed_rows(self):
        return self._store.async_indexed_rows

    def drain_indexed_rows(self):
        self._store.drain_indexed_rows()

    def acquire_indexed_rows(self, *args, **kwargs):
        return self._store.acquire_indexed_rows(*args, **kwargs)

    def select_native_rows(self, rows, page_rows, capacity):
        return self._store.select_native_rows(rows, page_rows, capacity)

    def acquire_native_rows(self, selection, pages, source, target, bounds):
        return self._store.acquire_native_rows(selection, pages, source, target, bounds)

    def acquire_scoped_reads(self, items):
        return self._store.acquire_scoped_reads(items)

    def acquire_scoped_sparse_reads(self, items):
        return self._store.acquire_scoped_sparse_reads(items)

    def prepare_native_reads(self, roles=None):
        """Reserve source grants in priority order. A strict set must fit before ACK."""
        p = self._parent
        if p.native_read_prebind == "lazy":
            return 0
        with self._guard:
            if self._state != "prepared" or self._prepare_failed:
                raise RuntimeError("prepare grants before ACK or abort the failed claim")
            if isinstance(self._shards, _SliceTable):
                refs = (self._shards.physical if roles is None else
                        dict.fromkeys(self._shards.parent_for(r) for r in roles))
            else:
                refs = dict.fromkeys(self._shards[r] for r in (self._shards if roles is None else roles))
            keys, size = [], 0
            limit = p.native_read_prebind_bytes
            for ref in refs:
                if limit and size + ref.size > limit:
                    if p.native_read_prebind == "all":
                        raise BufferError("request exceeds physical read budget")
                    continue
                keys.append(ref.key)
                size += ref.size
            if self._prepared_keys is not None:
                if self._prepared_keys != keys:
                    raise ValueError("cannot change a prepared grant set")
                return len(keys)
            if keys:
                started = perf_counter_ns() if p._profile else 0
                group = self._grant_set = uuid.uuid4().hex
                try:
                    for start in range(0, len(keys), _NATIVE_GET_LIMIT):
                        p._native_reader.prepare_native_reads(
                            p.native_read_mode, group, keys[start:start + _NATIVE_GET_LIMIT],
                            trusted=p._native_read_trusted)
                except BaseException:
                    self._prepare_failed = True
                    self._release_group()
                    raise
                if p._profile:
                    p._profile.add(read_prebind_keys=len(keys), read_prebind_bytes=size,
                                   read_prebind_ns=perf_counter_ns() - started)
            self._prepared_keys = keys
            return len(keys)

    def _release_group(self):
        if self._grant_set is not None:
            self._parent._native_reader.release_native_grants(self._grant_set)
            self._grant_set = None

    def _check_prepared(self):
        with self._guard:
            if self._prepare_failed or (self._parent.native_read_prebind == "all" and self._prepared_keys is None):
                raise BufferError("physical grants not ready for ACK")
            if self._state == "prepared":
                self._state = "confirming"

    def _drop_holds(self):
        while self._holds:
            self._holds[-1].release()
            self._holds.pop()

    def _resolve(self, accepted):
        with self._guard:
            if self._state == "closed":
                return
            if accepted:
                self._state = "owned"
            else:
                self._drain()
                self._drop_holds()
                self._state = "closed"

    def _drain(self):
        with self._store._lock:
            if self._store._active:
                raise BufferError("drain adopted reads and cache guards first")
            self._store._close_row_scope()
            self._store._closed = True
        self._release_group()
        self._parent._drop_native_keys([r.key for refs in self._private.values() for r in refs])

    def close(self):
        with self._guard:
            if self._state == "closed":
                return
            if self._state != "owned":
                raise BufferError("acknowledge or abort the claim before release")
            self._drain()
            self._drop_holds()
            if self._request:
                self._request.record(self._request.released, {"drained": True})
                self._request.collect("decoder")
            else:
                self._parent._delete_existing([self._legacy_offer])
                _retire_objects(self._parent, self._private)
            self._state = "closed"


def _retire_objects(parent, private):
    payloads, intents = [], []
    for source, refs in private.items():
        scope = _PrivateStore(parent, source)
        for ref in set(refs):
            scope._check_ref(ref)
            payloads.extend(scope._payload_keys(ref.op_id, ref.key))
            intents.append(scope._key("intent", ref.op_id))
    for keys in (payloads, intents):
        for start in range(0, len(keys), 500):
            parent._delete_existing(keys[start:start + 500])


def _checked_group(parent, entries):
    for start in range(0, len(entries), 256):
        group = entries[start:start + 256]
        if parent._pd_confirm:
            outcomes = parent._confirmed_set(group, phase="metadata")
            pending = [entry for entry, (created, _) in zip(group, outcomes) if not created]
            if parent._profile:
                parent._profile.add(pd_control_created=len(group) - len(pending),
                                    pd_control_reconciled=len(pending))
            if not pending:
                continue
            group = pending
        elif getattr(parent._writer, "supports_immutable_batch", False) is True:
            parent._writer.set_immutable_batch(group, durable=parent.durable)
        else:
            for key, data in group:
                parent._writer.set_immutable(key, data, durable=parent.durable)
        actual = list(parent._writer.get([key for key, _ in group]))
        if parent._pd_confirm and (len(actual) != len(group) or any(data is None for data in actual)):
            raise RuntimeError("incomplete control record read; retry")
        if actual != [data for _, data in group]:
            raise CommitConflict("request metadata changed or incomplete")


class _RequestIndex:
    """Portable logical index. Source scopes and object keys are reconstructed locally."""

    _header = struct.Struct(">4sIII")
    _source = struct.Struct(">B32s")
    _entry = struct.Struct(">IBQQII32s")
    _kinds = ("data", "data2", "data3")

    @classmethod
    def encode(cls, roles, metadata):
        meta = _encode(metadata)
        sources = sorted({src for src, _ in roles.values() if src is not None})
        out = bytearray(cls._header.pack(b"HSP2", len(meta), len(sources), len(roles)))
        out.extend(meta)
        ids = {None: 0}
        for i, src in enumerate(sources, 1):
            ids[src] = i
            out.extend(cls._source.pack(int(".private-d1." in src), bytes.fromhex(src.rsplit(".", 1)[1])))
        for role in sorted(roles):
            source, ref = roles[role]
            name, op = role.encode(), ref.op_id.encode()
            kind = 1 if ref.chunk_bytes else 2 if ".m.data3." in ref.key else 0
            out.extend(cls._entry.pack(ids[source], kind, ref.size, ref.chunk_bytes, len(name), len(op),
                                       bytes.fromhex(ref.digest)))
            out.extend(name)
            out.extend(op)
            out.extend(ref.chunk_digests)
        return out

    @classmethod
    def decode(cls, parent, payload):
        if not payload.startswith(b"HSP2"):
            record = json.loads(payload)
            if record["format"] != 1 or not isinstance(record["metadata"], dict) or not record["roles"]:
                raise ValueError("unsupported request format")
            return record["metadata"], ((role, src, ObjectRef.from_dict(data))
                                        for role, (src, data) in record["roles"].items())

        pos = 0

        def take(size):
            nonlocal pos
            if size > len(payload) - pos:
                raise ValueError("truncated request index")
            pos += size
            return payload[pos - size:pos]

        _, length, scopes, count = cls._header.unpack(take(cls._header.size))
        metadata = json.loads(take(length))
        if not isinstance(metadata, dict) or not count or scopes > count:
            raise ValueError("invalid request header")
        sources = [(None, parent._scope)]
        for _ in range(scopes):
            receipt, digest = cls._source.unpack(take(cls._source.size))
            if receipt > 1 or (receipt and parent.durable):
                raise ValueError("invalid private scope")
            source = parent._scope + (".private-d1." if receipt else ".private.") + digest.hex()
            prefix = "hs1." + _identifier(source) + (".p" if parent.durable else ".m")
            sources.append((source, prefix))

        def entries():
            for _ in range(count):
                i, kind, size, chunk, names, ops, digest = cls._entry.unpack(take(cls._entry.size))
                if i > scopes or kind >= len(cls._kinds) or bool(chunk) != (kind == 1):
                    raise ValueError("invalid page entry")
                role, op = take(names).decode(), take(ops).decode()
                source, prefix = sources[i]
                n = (size + chunk - 1) // chunk if chunk else 0
                if n > _MAX_CHUNKS:
                    raise ValueError("invalid checksum table")
                table = take(n * _DIGEST_BYTES)
                digest = digest.hex()
                identity = _chunk_identity(size, digest, chunk, table) if chunk else digest
                key = f"{prefix}.{cls._kinds[kind]}.{_identifier(op)}.{size}.{identity}"
                yield role, source, ObjectRef(key, size, digest, parent.durable, op, chunk, table)
            if pos != len(payload):
                raise ValueError("trailing request index data")

        return metadata, entries()



class _RequestOffer:
    """Expose the immutable page index only after every role and source fence is confirmed."""

    _PART_BYTES = 1 << 20

    def __init__(self, parent, ticket):
        if type(parent) is not HiSparseStore:
            raise ValueError("request handoff requires the root store")
        self.parent = parent
        self.ticket = ticket
        self.identity = _identifier(ticket)
        self.root = parent._key("pd-root", ticket)
        self.intent = parent._key("pd-reservation", ticket)
        self.gate = parent._key("pd-gate", ticket)
        self.end = parent._key("pd-end", ticket)
        self.retired = parent._key("pd-retired", ticket)
        self.live = parent._key("pd-live", ticket)
        self.released = parent._key("pd-released", ticket)
        self.collector = parent._key("pd-collector", ticket)
        self.collected = parent._key("pd-collected", ticket)

    def _part(self, number):
        return self.parent._key("pd-index", f"{self.identity}/{number}")

    def record(self, key, value):
        if self.parent._pd_confirm:
            _checked_group(self.parent, [(key, _encode(value))])
        else:
            self.parent._checked_record(key, value)

    @staticmethod
    def _state(end, gate, root):
        if end:
            return end["state"]
        if gate:
            return gate["state"]
        return "offered" if root else "missing"

    def status(self):
        return self._state(*self.parent._owner_records(self.end, self.gate, self.root))

    def _inventory(self, *, claim):
        # The reads are not a transaction. The exclusive gate and the live dependency remain mandatory.
        p = self.parent
        if p._pd_batch:
            end, gate, root, reservation = p._owner_records(self.end, self.gate, self.root, self.intent)
            status = self._state(end, gate, root)
            if p._profile:
                p._profile.add(pd_inventory_batches=1)
        else:
            status = self.status()
        terminal = status in ("cancelled", "acked", "aborted")
        if claim and terminal:
            raise CommitConflict("request no longer claimable")
        if not claim and not terminal:
            raise BufferError("request is still live")
        if not p._pd_batch:
            root, reservation = p._owner_records(self.root, self.intent)
        return status, root, reservation

    def publish(self, entries, metadata):
        if not isinstance(metadata, dict) or not isinstance(entries, Mapping) or not entries:
            raise ValueError("expected a request description and named pages")
        p = self.parent
        runs = None
        page_count = len(entries)
        if any(type(ref) is PageSlice for _, ref in entries.values()):
            if p.request_index_format == "json" or p.rh2d_mode != "staged":
                raise ValueError("extent publication requires compact staged mode")
            logical = entries
            entries, runs = _SliceTable.pack(entries)
        scopes, roles, checks, included = {}, {}, {}, {}
        for role, (store, ref) in entries.items():
            _identifier(role)
            if store is not p and (type(store) is not _PrivateStore or store._parent is not p):
                raise ValueError("request page belongs to a different writer")
            store._check_ref(ref)
            if ref.digest is None:
                raise ValueError("terminal decode pages cannot be transferred")
            source = None if store is p else store._source_scope
            if source is not None:
                if scopes.setdefault(source, store) is not store:
                    raise ValueError("ambiguous source handle")
                included.setdefault(source, set()).add(ref.op_id)
                kind = "intent" if store._data_receipt else "receipt"
                checks[store._key(kind, ref.op_id)] = {"type": "object", "ref": ref.to_dict()}
            roles[role] = source, ref
        if p.request_index_format != "json":
            payload = _RequestIndex.encode(roles, metadata)
            if runs:
                payload = _SliceTable.wrap(payload, runs)
        else:
            records = {r: [s, ref.to_dict()] for r, (s, ref) in roles.items()}
            payload = _encode({"format": 1, "roles": records, "metadata": metadata})
        keys_by_ref = sorted({ref.key for _, ref in entries.values()})
        part_count = (len(keys_by_ref) + _NATIVE_GET_LIMIT - 1) // _NATIVE_GET_LIMIT
        stride = min(self._PART_BYTES, (len(payload) + part_count - 1) // part_count)
        parts = [(self._part(i // stride), bytes(payload[i:i + stride]))
                 for i in range(0, len(payload), stride)]
        if len(keys_by_ref) > _NATIVE_GET_LIMIT * len(parts) or len(parts) > _NATIVE_GET_LIMIT:
            raise ValueError("request exceeds the supported dependency fanout")
        if p._profile:
            legacy = payload.startswith(b"HSP3")
            digests = page_count - sum(not role.startswith("\0") for role in roles) if legacy else 0
            p._profile.add(pd_index_objects=len(roles), pd_index_bytes=len(payload), pd_logical_pages=page_count,
                           pd_index_parts=len(parts), pd_index_page_digest_bytes=digests * _DIGEST_BYTES,
                           pd_hsp3_indexes=int(legacy), pd_hsp4_indexes=int(payload.startswith(b"HSP4")))
        inventory = b"".join(_RequestIndex._source.pack(int(".private-d1." in name),
                                                       bytes.fromhex(name.rsplit(".", 1)[1]))
                             for name in sorted(scopes))
        root = {"digest": _digest(payload), "parts": len(parts), "sources": base64.b64encode(inventory).decode()}
        with ExitStack() as locks:
            fences = []
            for source, store in sorted(scopes.items()):
                locks.enter_context(store._lock)
                if store._active:
                    raise BufferError("drain private page readers and writers before publication")
                if store._closed or store._sealed_ticket not in (None, self.identity):
                    raise CommitConflict("private page already transferred")
                fence = {"state": "sealed", "ticket": self.identity, "request": root["digest"],
                         "ops": sorted(store._ops | included[source]), "extra": sorted(store._ops - included[source])}
                fences.append((store._fence_key, _encode(fence)))
            if runs:
                for store, ref in logical.values():
                    if type(ref) is PageSlice:
                        store._check_ref(ref)
            for store in scopes.values():
                store._close_row_scope()
            self.record(self.intent, root)
            status = self.status()
            if status in ("cancelled", "aborted", "acked"):
                raise CommitConflict("request already terminated")
            if status in ("offered", "claimed"):
                return self
            keys = list(checks)
            for i in range(0, len(keys), 500):
                batch = keys[i:i + 500]
                if p._owner_records(*batch) != [checks[key] for key in batch]:
                    raise CommitConflict("unconfirmed request page")
            p._validate_retained(self.ticket, keys_by_ref)
            for store in scopes.values():
                store._release_all_grants()
            p._drop_native_keys([ref.key for source, ref in roles.values() if source is not None])
            for store in scopes.values():
                store._sealed_ticket = self.identity
                store._delegated = True
            _checked_group(p, fences)
            for i, (key, data) in enumerate(parts):
                start = i * _NATIVE_GET_LIMIT
                p._writer.set_immutable(key, data, durable=p.durable,
                                        dependencies=keys_by_ref[start:start + _NATIVE_GET_LIMIT])
                if p._writer.get([key])[0] != data:
                    raise CommitConflict("different request index")
            p._writer.set_immutable(self.root, _encode(root), durable=p.durable,
                                    dependencies=[key for key, _ in parts])
            if p._writer.get([self.root])[0] != _encode(root):
                raise CommitConflict("different request root")
        return self

    def load(self, *, claim=False):
        p = self.parent
        if claim:
            _, root, reservation = self._inventory(claim=True)
        else:
            root, reservation = p._owner_records(self.root, self.intent)
        if root is None:
            raise KeyError("request was not published or has retired")
        if root != reservation or type(root["parts"]) is not int or not 0 < root["parts"] <= _NATIVE_GET_LIMIT:
            raise CommitConflict("invalid request root")
        pieces = []
        for i in range(0, root["parts"], 32):
            keys = [self._part(j) for j in range(i, min(i + 32, root["parts"]))]
            values = p._writer.get(keys)
            if len(values) != len(keys) or any(v is None for v in values):
                raise RuntimeError("incomplete request page index")
            pieces.extend(values)
        payload = b"".join(pieces)
        if _digest(payload) != root["digest"]:
            raise CommitConflict("request page index digest differs")
        payload, runs = _SliceTable.unpack(payload)
        if runs is not None and p.rh2d_mode != "staged":
            raise ValueError("extent reads require staged mode")
        metadata, entries = _RequestIndex.decode(p, payload)
        private, shards = {}, {}
        for role, source, ref in entries:
            if not isinstance(role, str) or not role or role in shards:
                raise ValueError("duplicate or invalid role")
            if source is None:
                p._check_ref(ref)
            else:
                private.setdefault(source, []).append(ref)
            shards[role] = ref
        for source, refs in private.items():
            scope = _PrivateStore(p, source)
            for ref in refs:
                if ref.digest is None:
                    raise ValueError("terminal decode pages cannot be transferred")
                scope._check_ref(ref)
        if runs is not None:
            shards = _SliceTable(shards, runs, private, bitmap=p._pd_bitmap, fast_index=p._pd_index)
        return metadata, shards, private

    def cancel(self):
        if self.status() == "missing":
            raise KeyError("no published request")
        try:
            self.record(self.gate, {"state": "cancelled"})
        except CommitConflict:
            return False
        return True

    def pin(self, gate):
        # Keep the graph reachable if DS drops the client's GRef on disconnect.
        p = self.parent
        p._writer.set_immutable(self.live, _encode(gate), durable=p.durable, dependencies=[self.root])
        actual, lease = p._owner_records(self.gate, self.live)
        if actual != gate or lease != gate:
            raise CommitConflict("request lease belongs to another session")

    def _sources(self, inventory):
        if isinstance(inventory, list):  # Retired snapshots written before request-level holds.
            return inventory
        raw = base64.b64decode(inventory, validate=True)
        names = []
        for receipt, token in _RequestIndex._source.iter_unpack(raw):
            if receipt > 1 or (receipt and self.parent.durable):
                raise CommitConflict("invalid private source inventory")
            names.append(self.parent._scope + (".private-d1." if receipt else ".private.") + token.hex())
        return names

    def _scopes(self, sources, digest, *, partial=False):
        p = self.parent
        for i in range(0, len(sources), 500):
            scopes = [_PrivateStore(p, name) for name in sources[i:i + 500]]
            fences = p._owner_records(*(store._fence_key for store in scopes))
            for store, fence in zip(scopes, fences):
                if partial and (not fence or fence.get("ticket") != self.identity):
                    continue
                if (not fence or fence.get("ticket") != self.identity or fence.get("state") != "sealed"
                        or (digest and fence.get("request") != digest)):
                    raise CommitConflict("wrong private scope fence")
                yield store, fence

    def finish(self, *, offline=False):
        p = self.parent
        retired, = p._owner_records(self.retired)
        if not retired:
            status, root, reservation = self._inventory(claim=False)
            if not reservation or (root != reservation and not (offline and not root and status == "cancelled")):
                raise CommitConflict("missing or inconsistent retirement inventory")
            sources = reservation.get("sources")
            if sources is None:
                _, _, private = self.load()
                sources = sorted(private)
            digest = reservation["digest"]
            sealed = []
            for store, fence in self._scopes(self._sources(sources), digest, partial=not root):
                if not root:
                    sealed.append(store._source_scope)
                extra = fence.get("extra", ())
                for i in range(0, len(extra), 500):
                    store._discard_group(extra[i:i + 500])
            retired = {"parts": reservation["parts"], "sources": sources if root else sealed,
                       "adopted": status == "acked", "digest": digest}
            self.record(self.retired, retired)
        self.collect("producer", offline=offline)

    def _unlink(self, keys):
        # Remote masters apply decrements asynchronously. Never infer an unlink from elapsed time.
        for attempt in range(4):
            try:
                self.parent._delete_existing(keys)
                return
            except RuntimeError as error:
                partial = len(keys) > 1 and str(error) == "partial object cleanup"
                if attempt == 3 or (not partial and "Object global reference count not 0" not in str(error)):
                    raise
                if self.parent._profile:
                    self.parent._profile.add(pd_unlink_retries=1)
                sleep(0.001 * (4 ** attempt))

    def collect(self, role, *, offline=False):
        p = self.parent
        retired, drained, done = p._owner_records(self.retired, self.released, self.collected)
        if done or not retired or (retired["adopted"] and drained != {"drained": True}):
            return
        if not offline:
            try:
                self.record(self.collector, {"role": role})
            except CommitConflict:
                return
        # DS can collect descendants itself, or reject deletion until the last parent disappears.
        self._unlink([self.live])
        self._unlink([self.root])
        for i in range(0, retired["parts"], 500):
            self._unlink([self._part(j) for j in range(i, min(i + 500, retired["parts"]))])
        pending = []
        for scope, fence in self._scopes(self._sources(retired["sources"]), retired.get("digest")):
            for op in fence["ops"]:
                pending.append((scope, op))
                if len(pending) == 500:
                    self._retire_batch(pending)
                    pending.clear()
        if pending:
            self._retire_batch(pending)
        self.record(self.collected, {"done": True})

    def _retire_batch(self, batch):
        p = self.parent
        keys = [scope._key("intent", op) for scope, op in batch]
        records = p._owner_records(*keys)
        payloads, intents = [], []
        for (scope, op), key, record in zip(batch, keys, records):
            if record is not None:
                ref = scope._private_intent_ref(op, record)
                payloads.extend(scope._payload_keys(op, ref.key))
                intents.append(key)
        if payloads:
            self._unlink(payloads)
            p._delete_known(intents)

    def recover(self, session):
        p = self.parent
        gate, end, reservation = p._owner_records(self.gate, self.end, self.intent)
        if not reservation:
            raise KeyError("no request reservation")
        if session != (gate.get("session") if gate else None):
            raise CommitConflict("stale decoder session")
        if session and p._request_registry and p._request_registry.session_id == session:
            raise BufferError("use the live claimant to retry or isolate it before offline recovery")
        if not gate:
            self.record(self.gate, {"state": "cancelled"})
        elif gate["state"] == "claimed":
            if not session:
                raise CommitConflict("missing decoder session")
            if not end:
                self.record(self.end, dict(gate, state="aborted"))
            elif end == dict(gate, state="acked"):
                self.record(self.released, {"drained": True})
            elif end != dict(gate, state="aborted"):
                raise CommitConflict("wrong terminal session")
        self.finish(offline=True)
        if "sources" not in reservation:
            return ()
        retired, = p._owner_records(self.retired)
        if reservation["sources"] == retired["sources"]:
            return ()
        return tuple(sorted(set(self._sources(reservation["sources"])) - set(self._sources(retired["sources"]))))

    def purge(self):
        p = self.parent
        retired, drained, done, reservation = p._owner_records(self.retired, self.released, self.collected, self.intent)
        if not retired and not reservation:
            if done:
                p._delete_existing([self.collected])
            return
        if not done and (not retired or (retired["adopted"] and drained != {"drained": True})):
            raise BufferError("both producer retirement and decoder release must be confirmed")
        self.collect("offline", offline=True)
        sources = self._sources(retired["sources"])
        for i in range(0, len(sources), 500):
            keys = [_PrivateStore(p, name)._fence_key for name in sources[i:i + 500]]
            values = p._owner_records(*keys)
            if any(value and value.get("ticket") != self.identity for value in values):
                raise CommitConflict("scope belongs to a different transfer")
            p._delete_existing(keys)
        p._delete_existing([self.gate, self.end, self.intent, self.released, self.collector])
        p._delete_existing([self.retired])
        p._delete_existing([self.collected])


class _RequestClaim:
    def __init__(self, offer, claimant, registry):
        self._offer, self._registry = offer, registry
        self.ticket, self.claimant = offer.ticket, claimant
        self._lock = threading.Lock()
        self._verdict = self._adoption = self._private = None
        self._gate = {"state": "claimed", "claimant": _identifier(claimant), "session": registry.session_id}

    def _open(self, expected_metadata):
        with self._lock:
            if self._verdict:
                raise CommitConflict("request claim concluded")
            if self._private is None:
                metadata, shards, private = self._offer.load(claim=True)
                if expected_metadata is not None and metadata != expected_metadata:
                    raise ValueError("HiSparse P/D prompt, generation or layout mismatch")
                self._offer.record(self._offer.gate, self._gate)
                self._private = private
                self.metadata = metadata
                self.shards = shards if isinstance(shards, _SliceTable) else MappingProxyType(shards)
            elif expected_metadata is not None and self.metadata != expected_metadata:
                raise ValueError("HiSparse P/D prompt, generation or layout mismatch")
            return self

    def adopt(self):
        with self._lock:
            if self._verdict:
                raise CommitConflict("claim already concluded")
            if self._adoption is None:
                self._offer.pin(self._gate)
                self._adoption = _Adoption(self._offer.parent, self.ticket, self.shards,
                                           self._private, request=True)
            return self._adoption

    def _finish(self, verdict):
        with self._lock:
            if self._verdict not in (None, verdict):
                raise CommitConflict("different request outcome")
            if verdict == "acked":
                if self._adoption is None:
                    raise ValueError("adopt before acknowledging")
                self._adoption._check_prepared()
            if verdict == "aborted" and self._adoption:
                self._adoption._resolve(False)
            self._verdict = verdict
            self._offer.record(self._offer.end, dict(self._gate, state=verdict))
            if verdict == "acked":
                self._adoption._resolve(True)
            self._registry.remove(self)

    def ack(self):
        self._finish("acked")

    def abort(self):
        self._finish("aborted")
