# Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
# Licensed under the Apache License, Version 2.0.

"""Immutable HiSparse pages and bounded host access over an authenticated KVClient."""

import hashlib
import json
import logging
import os
import re
import stat
import tempfile
import threading
import uuid
from collections import Counter
from collections.abc import Mapping
from concurrent.futures import CancelledError, Future
from dataclasses import asdict, dataclass, field
from pathlib import Path
from time import perf_counter_ns
from types import MappingProxyType


_STAGED_ID = re.compile(r"prefix-shard/([0-9a-f]{64}/[0-9a-f]{32})/[0-9a-f]{64}")
_logger = logging.getLogger(__name__)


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


@dataclass(frozen=True)
class ObjectRef:
    key: str
    size: int
    digest: str
    durable: bool
    op_id: str

    def to_dict(self):
        return asdict(self)

    @classmethod
    def from_dict(cls, record):
        return cls(**record)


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
                raise BufferError("HiSparse window exhausted")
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


@dataclass
class _Fetch:
    ready: Future = field(default_factory=Future)
    users: int = 0
    buffer: object = None
    view: memoryview = None


def _collect_leases(tickets):
    """Wait for every ticket; on failure release all leases obtained so far."""
    leases = []
    failure = None
    for ticket in tickets:
        try:
            leases.append(ticket.result())
        except BaseException as exc:
            if failure is None:
                failure = exc
    if failure is not None:
        for lease in leases:
            lease.release()
        raise failure
    return leases


class _ReadPool:
    def __init__(self, window):
        self._window = window
        self._pending = {}
        self._lock = threading.Lock()

    def subscribe(self, ref, load, executor, on_release):
        with self._lock:
            group = self._pending.get(ref)
            first = group is None
            if first:
                self._window.reserve(ref.size)
                group = self._pending[ref] = _Fetch()
            group.users += 1

        def drop():
            with self._lock:
                group.users -= 1
                if not group.users:
                    del self._pending[ref]
                    group.ready = None
                    if group.view is not None:
                        group.view.release()
                        group.view = None
                        group.buffer = None
                    self._window.release(ref.size)
            if on_release is not None:
                on_release()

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

    def subscribe_batch(self, refs, load_batch, executor=None, on_release=None):
        """Subscribe several references that share one batched load call.

        Returns one ticket per input ref, in input order. Duplicate refs share a
        single fetch group. A per-ref failure only fails that ref's ticket.
        on_release(ref) runs once per released ticket, matching subscribe().
        """
        entries = []
        with self._lock:
            # Validate and reserve the whole batch atomically so a mid-loop
            # failure can never leave reserved-but-unfetched groups behind.
            total = 0
            fresh = []
            for ref in refs:
                if ref in self._pending or ref in fresh:
                    continue
                size = ref.size
                if type(size) is not int or size <= 0:
                    raise ValueError("empty or invalid KV object")
                fresh.append(ref)
                total += size
            if total:
                self._window.reserve(total)
            try:
                for ref in refs:
                    group = self._pending.get(ref)
                    first = group is None
                    if first:
                        group = self._pending[ref] = _Fetch()
                    group.users += 1
                    entries.append((ref, group, first))
            except BaseException:
                for ref, group, _ in entries:
                    group.users -= 1
                    if not group.users:
                        del self._pending[ref]
                        group.ready = None
                if total:
                    self._window.release(total)
                raise

        tickets = []
        for ref, group, first in entries:
            def drop(ref=ref, group=group):
                with self._lock:
                    group.users -= 1
                    if not group.users:
                        del self._pending[ref]
                        group.ready = None
                        if group.view is not None:
                            group.view.release()
                            group.view = None
                            group.buffer = None
                        self._window.release(ref.size)
                if on_release is not None:
                    on_release(ref)

            ticket = Future()

            def deliver(ready, ticket=ticket, group=group, drop=drop):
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

            group.ready.add_done_callback(deliver)
            tickets.append(ticket)

        todo = [(ref, group) for ref, group, first in entries if first]
        if todo:

            def fetch():
                try:
                    loaded, failures = load_batch([ref for ref, _ in todo])
                except BaseException as exc:
                    for _, group in todo:
                        group.ready.set_exception(exc)
                    return
                for ref, group in todo:
                    failure = failures.get(ref)
                    if failure is not None:
                        group.ready.set_exception(failure)
                        continue
                    buffer, view = loaded[ref]
                    group.buffer = buffer
                    group.view = view
                    group.ready.set_result(None)

            if executor is None:
                fetch()
            else:
                try:
                    job = executor.submit(fetch)
                except BaseException as exc:
                    for _, group in todo:
                        group.ready.set_exception(exc)
                else:
                    def cancelled(future):
                        if future.cancelled():
                            for _, group in todo:
                                group.ready.set_exception(CancelledError())
                    job.add_done_callback(cancelled)
        return tickets


class WriteLease:
    def __init__(self, store, op_id, size):
        self.store = store
        self.op_id = op_id
        self.size = size
        self.view = memoryview(bytearray(size))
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


class LogicalRef(Mapping):
    """Request ownership of immutable shards, independent of physical read leases."""

    def __init__(self, client, shards, keys):
        self._client = client
        self._shards = shards
        self._keys = keys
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

    def __init__(self, client, window_bytes, *, owner_client=None, namespace="hisparse", durable=False, profile=False,
                 candidate_journal_dir=None):
        self._reader = client
        self._writer = client if owner_client is None else owner_client
        self._window = _Window(window_bytes)
        self._profile = _Profile() if profile else None
        self._reads = _ReadPool(self._window)
        if type(durable) is not bool:
            raise TypeError("durable must be bool")
        self.durable = durable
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

    def profile_snapshot(self):
        return self._profile.snapshot() if self._profile is not None else {}

    def _key(self, kind, identifier):
        return self._scope + "." + kind + "." + _identifier(identifier)

    def _checked_record(self, key, record):
        data = _encode(record)
        self._writer.set_immutable(key, data, durable=self.durable)
        actual = self._writer.get([key])[0]
        if actual is None:
            raise RuntimeError("immutable record disappeared after write")
        if actual != data:
            raise CommitConflict(f"immutable record conflict: {key}")

    def _ref(self, op_id, digest, size):
        key = f"{self._key('data', op_id)}.{size}.{digest}"
        return ObjectRef(key, size, digest, self.durable, op_id)

    def _check_ref(self, ref):
        if (not isinstance(ref, ObjectRef) or type(ref.size) is not int or ref.size <= 0
                or type(ref.durable) is not bool or not isinstance(ref.digest, str) or len(ref.digest) != 64
                or any(c not in "0123456789abcdef" for c in ref.digest)):
            raise ValueError("invalid HiSparse object reference")
        if self._ref(ref.op_id, ref.digest, ref.size) != ref:
            raise ValueError("object reference outside store scope or confirmation policy")

    def _present(self, client, keys):
        if not keys:
            return []
        return [size > 0 for size in client.query_object_sizes(keys)]

    def _read_records(self, keys):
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
            if hits:
                values = self._reader.get(hits)
                if len(values) != len(hits):
                    raise RuntimeError("incomplete object response")
                for key, value in zip(hits, values):
                    if value is None:
                        raise RuntimeError("object disappeared during resolution")
                    records[key] = json.loads(value)
        return [records.get(key) for key in keys]

    def _delete_existing(self, keys):
        present = self._present(self._writer, keys)
        if len(present) != len(keys):
            raise RuntimeError("incomplete cleanup lookup")
        found = [key for key, ok in zip(keys, present) if ok]
        if found and self._writer.delete(found):
            raise RuntimeError("partial object cleanup")

    def purge_offline(self, op_ids):
        """Delete an entire quiesced namespace given its complete writer operation inventory."""
        if isinstance(op_ids, (str, bytes)):
            raise TypeError("supply a collection of operation IDs")
        ops = list(dict.fromkeys(op_ids))
        for kind in ("manifest", "object"):
            for start in range(0, len(ops), 1000):
                batch = ops[start:start + 1000]
                intents = [self._key("intent", op_id) for op_id in batch]
                records = self._read_records(intents)
                for op_id, intent, record in zip(batch, intents, records):
                    if record is None or record["type"] != kind:
                        continue
                    if kind == "manifest":
                        target = self._key("manifest", record["page"])
                    else:
                        ref = ObjectRef.from_dict(record["ref"])
                        self._check_ref(ref)
                        target = ref.key
                    self._delete_existing([target, self._key("receipt", op_id)])
                    self._delete_existing([intent])

    def begin_write(self, op_id, size):
        _identifier(op_id)
        self._window.reserve(size)
        try:
            return WriteLease(self, op_id, size)
        except BaseException:
            self._window.release(size)
            raise

    def _commit_bytes(self, op_id, data):
        profile = self._profile
        start = perf_counter_ns() if profile else 0
        ref = self._ref(op_id, _digest(data), data.nbytes)
        hashed = perf_counter_ns() if profile else 0
        record = {"type": "object", "ref": ref.to_dict()}
        self._checked_record(self._key("intent", op_id), record)
        sending = perf_counter_ns() if profile else 0
        self._writer.set_immutable(ref.key, data, durable=self.durable)
        received = perf_counter_ns() if profile else 0
        self._checked_record(self._key("receipt", op_id), record)
        if profile:
            metadata_ns = (sending - hashed) + (perf_counter_ns() - received)
            profile.add(commits=1, committed_bytes=ref.size, write_checksum_ns=hashed - start,
                        write_owner_ns=received - sending, write_metadata_ns=metadata_ns)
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

    def resolve(self, page_keys):
        if isinstance(page_keys, (str, bytes)):
            raise TypeError("supply a collection of page keys")
        page_keys = list(page_keys)
        records = self._read_records([self._key("manifest", name) for name in page_keys])
        result = []
        for page, record in zip(page_keys, records):
            if record is not None and record.get("page") != page:
                raise ValueError("misaddressed page manifest")
            result.append(None if record is None else self._manifest_refs(record))
        return result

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
        if shards is None:
            raise PrefixUnavailableError(page_key)
        keys = list(dict.fromkeys(ref.key for ref in shards.values()))
        failed = set(self._reader.increase_refs(keys))
        held = LogicalRef(self._reader, shards, [key for key in keys if key not in failed])
        if failed:
            held.release()
            if failed < set(keys):
                raise PrefixUnavailableError(page_key)
            raise RuntimeError("incomplete logical reference acquisition")
        try:
            exists = self._present(self._reader, keys)
            if len(exists) != len(keys):
                raise RuntimeError("incomplete directory response")
            if not all(exists):
                raise PrefixUnavailableError(page_key)
        except BaseException:
            held.release()
            raise
        return held

    def _load_read(self, ref):
        profile = self._profile
        start = perf_counter_ns() if profile else 0
        buffer, = self._reader.get_read_only_buffers([ref.key])
        if buffer is None:
            raise KeyError(ref.key)
        view = buffer.immutable_data().cast("B").toreadonly()
        fetched = perf_counter_ns() if profile else 0
        try:
            if view.nbytes != ref.size or _digest(view) != ref.digest:
                raise ValueError("KV content length or checksum mismatch")
            if profile:
                profile.add(materializations=1, materialized_bytes=ref.size, read_native_ns=fetched - start,
                            read_checksum_ns=perf_counter_ns() - fetched)
            return buffer, view
        except BaseException:
            view.release()
            raise

    def _load_read_batch(self, refs):
        """One native read for all refs; per-ref failures are reported, not raised."""
        profile = self._profile
        start = perf_counter_ns() if profile else 0
        buffers = self._reader.get_read_only_buffers([ref.key for ref in refs])
        if len(buffers) != len(refs):
            raise RuntimeError("incomplete batch read response")
        fetched = perf_counter_ns() if profile else 0
        loaded = {}
        failures = {}
        checksum_ns = 0
        for ref, buffer in zip(refs, buffers):
            if buffer is None:
                failures[ref] = KeyError(ref.key)
                continue
            view = buffer.immutable_data().cast("B").toreadonly()
            if profile:
                checksum_started = perf_counter_ns()
            try:
                if view.nbytes != ref.size or _digest(view) != ref.digest:
                    raise ValueError("KV content length or checksum mismatch")
            except BaseException as exc:
                view.release()
                failures[ref] = exc
                continue
            finally:
                if profile:
                    checksum_ns += perf_counter_ns() - checksum_started
            loaded[ref] = (buffer, view)
        if profile:
            profile.add(materializations=len(loaded),
                        materialized_bytes=sum(ref.size for ref in loaded),
                        read_native_ns=fetched - start, read_checksum_ns=checksum_ns,
                        read_batches=1, read_batch_reads=len(refs))
        return loaded, failures

    def acquire_reads(self, refs):
        """Acquire several references with one shared native read call.

        Returns one ReadLease per input ref, in input order. A missing or
        corrupt object fails only its own lease, matching acquire_read.
        """
        refs = list(refs)
        for ref in refs:
            self._check_ref(ref)
        return self._subscribe_batch(refs)

    def _subscribe_batch(self, refs):
        tickets = self._reads.subscribe_batch(refs, self._load_read_batch)
        return _collect_leases(tickets)

    def _subscribe(self, ref, executor, on_release=None):
        self._check_ref(ref)
        return self._reads.subscribe(ref, self._load_read, executor, on_release)

    def _subscribe(self, ref, executor, on_release=None):
        self._check_ref(ref)
        return self._reads.subscribe(ref, self._load_read, executor, on_release)

    def acquire_read(self, ref):
        return self._subscribe(ref, None).result()

    def prefetch(self, ref, *, executor):
        """Reserve now and fetch on the supplied executor. The ticket yields a ReadLease."""
        return self._subscribe(ref, executor)

    def _owner_records(self, *keys):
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

    def private_request(self, request_secret=None):
        restoring = request_secret is not None
        if not restoring:
            request_secret = uuid.uuid4().hex
        scope = self._key("private", request_secret)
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
        super().__init__(parent._reader, parent.window_bytes, owner_client=parent._writer,
                         namespace=scope, durable=parent.durable)
        self._window = parent._window
        self._reads = parent._reads
        self._profile = parent._profile
        self._parent = parent
        self._source_scope = scope
        self._sealed_ticket = None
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

    def purge_offline(self, op_ids):
        with self._lock:
            self._require_mutable()
            super().purge_offline(op_ids)
            self._delete_existing([self._fence_key])

    def _enter_op(self, op_id, *, writing):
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

    def _subscribe(self, ref, executor, on_release=None):
        self._check_ref(ref)
        self._enter_op(ref.op_id, writing=False)
        try:
            return super()._subscribe(ref, executor, lambda: self._leave_op(ref.op_id))
        except BaseException:
            self._leave_op(ref.op_id)
            raise

    def _subscribe_batch(self, refs):
        for ref in refs:
            self._enter_op(ref.op_id, writing=False)
        try:
            tickets = self._reads.subscribe_batch(
                refs, self._load_read_batch, on_release=lambda ref: self._leave_op(ref.op_id)
            )
        except BaseException:
            for ref in refs:
                self._leave_op(ref.op_id)
            raise
        return _collect_leases(tickets)

    def publish_manifest(self, page_key, shards, *, op_id, required_roles=None):
        raise ValueError("request-private shards cannot be published")

    def prefix_candidate(self, page_key, *, roles=None, attempt_id=None):
        raise ValueError("request-private shards cannot be published")

    def _discard(self, op_id, expected=None):
        if op_id in self._active:
            raise BufferError("private object still has active accesses")
        intent = self._key("intent", op_id)
        record, = self._read_records([intent])
        if record is not None:
            ref = ObjectRef.from_dict(record["ref"])
            self._check_ref(ref)
            if expected is not None and ref != expected:
                raise CommitConflict("ref does not match the private operation")
            self._delete_existing([ref.key, self._key("receipt", op_id)])
            self._delete_existing([intent])
        self._ops.discard(op_id)

    def discard(self, ref):
        self._check_ref(ref)
        with self._lock:
            self._require_mutable()
            self._discard(ref.op_id, ref)

    def close(self):
        with self._lock:
            if self._retired:
                return
            self._require_mutable()
            if self._active:
                raise BufferError("private request still has active accesses")
            self._closed = True
            for op_id in tuple(self._ops):
                self._discard(op_id)


class PrivateRequest:
    def __init__(self, store, secret):
        self.store = store
        self.secret = secret

    def put(self, op_id, data):
        return self.store.put(op_id, data)

    def discard(self, ref):
        self.store.discard(ref)

    def close(self):
        """Call after handoff and all local and remote consumers have drained."""
        self.store.close()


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
            receipts = store._read_records([store._key("receipt", ref.op_id) for ref in unique])
            for ref, receipt in zip(unique, receipts):
                if receipt != {"type": "object", "ref": ref.to_dict()}:
                    raise ValueError("handoff contains an unconfirmed private shard")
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
            store._closed = True
            if owns_ticket:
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
        self._allowed = frozenset(refs)

    def acquire_read(self, ref):
        if ref not in self._allowed:
            raise ValueError("shard outside claimed snapshot")
        return self._store.acquire_read(ref)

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
        self.store = None

    def _open(self):
        with self._lock:
            if self.store is not None:
                return self
            p = self._parent
            offer, end = p._owner_records(p._key("handoff-offer", self.ticket), p._key("handoff-end", self.ticket))
            if end is not None:
                raise CommitConflict("handoff already concluded")
            if offer is None:
                raise KeyError("handoff has no live offer")
            source = offer["source"]
            if not source.startswith(p._scope + ".private."):
                raise ValueError("handoff references a different namespace")
            self._source = _PrivateStore(p, source)
            shards = {role: ObjectRef.from_dict(record) for role, record in offer["shards"].items()}
            for ref in shards.values():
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
                self._source._closed = True
            self._verdict = verdict
            self._parent._checked_record(self._parent._key("handoff-end", self.ticket),
                                         {"state": verdict, "claimant": self._gate["claimant"]})
            self._registry.remove(self)

    def ack(self):
        self._finish("acked")

    def abort(self):
        self._finish("aborted")
