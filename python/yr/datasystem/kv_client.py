# Copyright (c) Huawei Technologies Co., Ltd. 2022. All rights reserved.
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

"""
State cache client python interface.
"""
from __future__ import absolute_import
import os
import re
import struct
from collections import namedtuple
from enum import Enum
from threading import Lock
from typing import List

from yr.datasystem.lib import libds_client_py as ds
from yr.datasystem.object_client import WriteMode, CacheType
from yr.datasystem.util import Validator as validator
from yr.datasystem.service_discovery import ServiceDiscovery

DEFAULT_FAST_TRANSPORT_MEM_SIZE = 256 * 1024 * 1024
MAX_FAST_TRANSPORT_MEM_SIZE = 2 * 1024 * 1024 * 1024


ReadParam = namedtuple(
    "ReadParam",
    ["key", "offset", "size"]
)
"""
Declare the attribute of each value to be read when using 'read' interface.

Args:
    key(str): Key of the value to be read.
    offset(int): Read the value and skip the offset length.
    size(int): Size of the value to be read.
"""


class ExistenceOpt(Enum):
    """
    Features: Wrapping the ExistenceOpt.
    """

    NONE = ds.ExistenceOpt.NONE
    NX = ds.ExistenceOpt.NX


class SetParam:
    """
    The set property of key
    """

    def __init__(self) -> None:
        self.write_mode = WriteMode.NONE_L2_CACHE
        self.ttl_second = 0
        self.existence = ExistenceOpt.NONE
        self.cache_type = CacheType.MEMEORY

    # Defines the reliability of object
    write_mode: WriteMode
    # Time-To-Live,unit is second
    ttl_second: int
    # Determines if setting is allowed when the key already exists.
    existence: ExistenceOpt
    # Decide where to store data
    cache_type: CacheType


class ReadOnlyBuffer:
    """
    Features: Wrapping a state value, i.e., a read only buffer.
    """

    def __init__(self, state_val_buffer: ds.StateValueBuffer):
        self._state_val_buffer = state_val_buffer

    def immutable_data(self, with_latch=False, timeout_sec=60) -> memoryview:
        """ Get an immutable data memory view.
        Args:
            with_latch(bool): Whether acquiring the latch before buffer getting.
            timeout_sec(int): The try-lock timeout_sec, the default value is 60 seconds.

        Returns:
            The immutable memory view of the buffer.

        Raises:
            TypeError: Raise a type error if the input parameter is invalid.
            RuntimeError: Raise a runtime error if acquire read latch fails.
        """
        args = [["with_latch", with_latch, bool], ["timeout_sec", timeout_sec, int]]
        validator.check_args_types(args)
        validator.check_param_range("timeout_sec", timeout_sec, 1, validator.INT32_MAX_SIZE)
        self._check_buffer()
        mem_view_buffer = self._state_val_buffer.ImmutableData(with_latch, timeout_sec)
        if mem_view_buffer is None:
            raise RuntimeError(r"The memory view buffer is none, we fail in rlatch")
        return memoryview(mem_view_buffer)

    def rlatch(self, timeout_sec=60):
        """ Acquire the read-lock to protect the buffer from concurrent writes.

        Args:
            timeout_sec(int): The try-lock timeout_sec, the default value is 60 seconds.

        Raises:
            TypeError: Raise a type error if the input parameter is invalid.
            RuntimeError: Raise a runtime error if acquire read latch fails.
        """
        args = [["timeout_sec", timeout_sec, int]]
        validator.check_args_types(args)
        validator.check_param_range("timeout_sec", timeout_sec, 1, validator.INT32_MAX_SIZE)
        self._check_buffer()
        latch_status = self._state_val_buffer.RLatch(timeout_sec)
        if latch_status.is_error():
            raise RuntimeError(latch_status.to_string())

    def unrlatch(self):
        """ Release the read-lock.

        Raises:
            RuntimeError: Raise a runtime error if release read latch fails.
        """
        self._check_buffer()
        unlatch_status = self._state_val_buffer.UnRLatch()
        if unlatch_status.is_error():
            raise RuntimeError(unlatch_status.to_string())

    def _check_buffer(self):
        """ Check to make sure that self._buffer is not None.

        Raises:
            RuntimeError: Raise a runtime error if self._buffer is None
        """
        if self._state_val_buffer is None:
            raise RuntimeError(r"The buffer is None, please create it first.")
        if not isinstance(self._state_val_buffer, ds.StateValueBuffer):
            raise TypeError(r"The state value buffer is incorrect.")


class _IntervalBuffers(list):
    native_calls = 0


class _IntervalSlice(ReadOnlyBuffer):
    def __init__(self, buffer, start, size):
        super().__init__(buffer)
        self.start = start
        self.end = start + size

    def immutable_data(self, with_latch=False, timeout_sec=60):
        view = super().immutable_data(with_latch, timeout_sec)
        return view.cast("B")[self.start:self.end].toreadonly()


class _PackedIntervalBuffers(_IntervalBuffers):
    def compact_view(self, start, count):
        """Expose a complete group in ascending source order without copying."""
        if (type(start) is not int or type(count) is not int or start < 0
                or count <= 0 or start + count > len(self)):
            raise ValueError("Invalid compact interval span")
        first = self[start]
        if count == 1 and not isinstance(first, _IntervalSlice):
            return first.immutable_data().cast("B").toreadonly()
        owner = first._state_val_buffer
        end = 0
        for index in range(start, start + count):
            part = self[index]
            if not isinstance(part, _IntervalSlice) or part._state_val_buffer is not owner or part.start != end:
                raise ValueError("Compact view requires one ordered interval group")
            end = part.end
        if end != owner.GetSize():
            raise ValueError("Compact view requires the complete interval group")
        return ReadOnlyBuffer(owner).immutable_data().cast("B").toreadonly()


_PACKED_MEMORY_KEY = re.compile(r"hs1\.[0-9a-f]{64}\.m\.data[23]\.[0-9a-f]{64}\.([1-9][0-9]{0,19})\.[0-9a-f]{64}")


_DIRECT_BATCH_SIZE = 1024
_DIRECT_SEGMENT = struct.Struct("!16sIIQQII")
_DIRECT_UUID = re.compile(r"[0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12}")
_DIRECT_SESSION = re.compile(r"[0-9a-f]{32}")
_DIRECT_READ_ONLY = 0x41
_DIRECT_RESERVED_TOKEN = 0xACFE


def _direct_keys(keys, rails, session):
    if type(rails) is not int or not 1 <= rails <= 4:
        raise ValueError("Direct READ requires 1 to 4 rails")
    if type(session) is not str or not _DIRECT_SESSION.fullmatch(session):
        raise ValueError("Direct READ requires a 32-character lowercase hexadecimal session")
    selected = {}
    for key in keys:
        match = _PACKED_MEMORY_KEY.fullmatch(key) if isinstance(key, str) else None
        if not match or int(match.group(1)) >= 1 << 64 or key in selected:
            raise ValueError("Direct READ requires distinct data2/data3 memory keys")
        selected[key] = int(match.group(1))
    if not selected:
        raise ValueError("Empty direct READ batch")
    return selected


def _direct_port(port, index, size, page_size):
    if not isinstance(port, dict) or type(port.get("index")) is not int or port["index"] != index:
        raise RuntimeError("Invalid direct READ rail index")
    jetty = port.get("jetty_id")
    auth = port.get("jetty_token")
    wire = port.get("segment")
    if (type(jetty) is not int or not 0 < jetty < 1 << 32 or type(auth) is not int or not 0 < auth < 1 << 32
            or auth == _DIRECT_RESERVED_TOKEN or type(wire) is not bytes or len(wire) != _DIRECT_SEGMENT.size):
        raise RuntimeError("Invalid direct READ endpoint")
    eid, uasid, _, va, length, attributes, token = _DIRECT_SEGMENT.unpack(wire)
    rounded = ((size + page_size - 1) // page_size) * page_size
    if (not any(eid) or not va or va % page_size or length != rounded or va + length >= 1 << 64
            or attributes != _DIRECT_READ_ONLY or token in (0, _DIRECT_RESERVED_TOKEN)):
        raise RuntimeError("Direct READ requires an isolated, read-only segment covering exactly the rounded payload")
    return {"index": index, "eid": eid, "uasid": uasid, "jetty_id": jetty, "jetty_token": auth, "segment": wire}


def _direct_grant(raw, key, size, rails, page_size):
    if not isinstance(raw, dict) or raw.get("key") != key or type(raw.get("size")) is not int or raw["size"] != size:
        raise RuntimeError("Direct READ object identity or size mismatch")
    owner, epoch, token = raw.get("owner"), raw.get("epoch"), raw.get("token")
    partition = raw.get("read_partition", False)
    prepared = raw.get("preregistered", False)
    if type(partition) is not bool or type(prepared) is not bool or (prepared and not partition):
        raise RuntimeError("Invalid direct READ memory source")
    version, ports = raw.get("version"), raw.get("rails")
    if (type(owner) is not str or not 0 < len(owner) <= 256
            or type(epoch) is not str or not _DIRECT_UUID.fullmatch(epoch)
            or type(token) is not str or not _DIRECT_UUID.fullmatch(token)
            or type(version) is not int or not 0 < version < 1 << 64
            or not isinstance(ports, list) or len(ports) != rails):
        raise RuntimeError("Invalid direct READ owner, generation, token or rail count")
    result = [_direct_port(port, i, size, page_size) for i, port in enumerate(ports)]
    if len({(port["eid"], port["uasid"]) for port in result}) != rails:
        raise RuntimeError("Duplicate direct READ rail")
    if len({port["segment"][24:40] for port in result}) != 1:
        raise RuntimeError("Inconsistent direct READ extent across rails")
    return {"key": key, "owner": owner, "epoch": epoch, "token": token, "version": version, "size": size,
            "rails": result, "read_partition": partition, "preregistered": prepared}


def _read_packed_intervals(client, groups, *, worker_read=False):
    batch = []
    total = 0
    for key, ranges in groups.items():
        match = _PACKED_MEMORY_KEY.fullmatch(key)
        if not match or len(ranges) > 256:
            raise ValueError("Packed reads require data2 or data3 memory keys and at most 256 intervals per key")
        length = int(match.group(1))
        end = 0
        ranges.sort()
        for offset, size, _ in ranges:
            if offset < end or offset + size > length or length >= 1 << 64:
                raise ValueError("Packed intervals overlap or exceed the recorded object size")
            end = offset + size
            total += size
            batch.append((key, offset, size))
    if len(batch) > 10000 or total > 64 * 1024 * 1024:
        raise ValueError("Packed Get exceeds 10000 intervals or 64 MiB")
    status, buffers = client.ReadWorkerIntervals(batch) if worker_read else client.ReadPackedIntervals(batch)
    if status.is_error():
        raise RuntimeError(status.to_string())
    if len(buffers) != len(groups):
        raise RuntimeError("Unexpected packed interval result count")
    result = _PackedIntervalBuffers([None] * len(batch))
    result.native_calls = 1
    result.worker_read = worker_read
    for ranges, buffer in zip(groups.values(), buffers):
        cursor = 0
        for _, size, index in ranges:
            result[index] = _IntervalSlice(buffer, cursor, size)
            cursor += size
        if buffer is None or buffer.GetSize() != cursor:
            raise RuntimeError("Missing object or incomplete packed interval read")
    return result


class _ImmutableGroups:
    _REJECTED = "The MSet with NX existence option is not supported in distributed master mode"

    def __init__(self):
        self.mode = os.getenv("DATASYSTEM_IMMUTABLE_GROUP_MODE", "auto")
        self.workers = int(os.getenv("DATASYSTEM_IMMUTABLE_BATCH_WORKERS", "1"))
        if self.mode not in ("auto", "native", "batch") or self.workers not in (1, 2, 4):
            raise ValueError("invalid immutable group mode or batch worker count")
        self._lock = Lock()
        self._batch = self.mode == "batch"
        self._pool = None
        self._pid = os.getpid()
        self._counts = dict(group_calls=0, group_keys=0, batch_calls=0, batch_keys=0, rejections=0)

    def snapshot(self):
        if self._pid != os.getpid():
            raise RuntimeError("create a new immutable writer after fork")
        with self._lock:
            return dict(self._counts, mode=self.mode, workers=self.workers,
                        effective="batch" if self._batch else "native")

    @classmethod
    def _unsupported(cls, status):
        if not status.is_error():
            return False
        message = status.get_msg()
        if not isinstance(message, str):
            return False
        if message == cls._REJECTED:
            return True
        lines = message.splitlines()
        return (len(lines) >= 3 and lines[0].endswith(cls._REJECTED) and lines[1].startswith("Line of code : ")
                and lines[2] == "File         : worker_oc_service_multi_publish_impl.cpp")

    def publish(self, client, keys, buffers, mode, endpoint):
        if self._pid != os.getpid():
            raise RuntimeError("create a new immutable writer after fork")
        with self._lock:
            native = not self._batch
            if native:
                self._counts["group_calls"] += 1
                self._counts["group_keys"] += len(keys)
        if native:
            statuses = client.SetImmutableGroup(keys, buffers, mode, *endpoint)
            if (self.mode != "auto" or len(statuses) != len(keys)
                    or not all(self._unsupported(s) for s in statuses)
                    or not callable(getattr(client, "SetImmutableBatch", None))):
                return statuses
            with self._lock:
                self._batch = True
                self._counts["rejections"] += 1
        submit = getattr(client, "SetImmutableBatch", None)
        if not callable(submit):
            raise NotImplementedError("fixed-owner independent NX requires SetImmutableBatch")
        if self.workers == 1 or len(keys) == 1:
            return self._submit(submit, keys, buffers, mode, endpoint)
        return self._parallel(submit, keys, buffers, mode, endpoint)

    def _submit(self, submit, keys, buffers, mode, endpoint):
        with self._lock:
            self._counts["batch_calls"] += 1
            self._counts["batch_keys"] += len(keys)
        results = submit(keys, buffers, mode, *endpoint)
        if len(results) != len(keys):
            raise RuntimeError("incomplete immutable batch response")
        return results

    def _parallel(self, submit, keys, buffers, mode, endpoint):
        from concurrent.futures import ThreadPoolExecutor, wait

        with self._lock:
            if self._pool is None:
                self._pool = ThreadPoolExecutor(self.workers, thread_name_prefix="ds-immutable")
            pool = self._pool
        step = (len(keys) + self.workers - 1) // self.workers
        tasks = []
        try:
            for start in range(0, len(keys), step):
                part = slice(start, start + step)
                tasks.append(pool.submit(self._submit, submit, keys[part], buffers[part], mode, endpoint))
            return [result for task in tasks for result in task.result()]
        finally:
            # A sealed view may alias a write window. Never return it while any submit can read it.
            wait(tasks)


class KVClient:
    """
    Features: Data system State Cache Client management for python.
    """

    def __init__(
        self,
        host: str = "",
        port: int = 0,
        connect_timeout_ms=9000,
        token: str = '',
        client_public_key: str = "",
        client_private_key: str = "",
        server_public_key: str = "",
        access_key="",
        secret_key="",
        tenant_id="",
        enable_cross_node_connection=False,
        req_timeout_ms=0,
        enable_exclusive_connection=False,
        fast_transport_mem_size=DEFAULT_FAST_TRANSPORT_MEM_SIZE,
        service_discovery=None
    ):
        """Constructor of the KVClient class

        Args:
            host(str): The host of the worker. If the host is not filled in, we will initialize it from the environment
                       variable, and the initialization of other parameters (such as port, token, etc) is also similar.
            port(int): The port of the worker.
            connect_timeout_ms(int): The timeout interval for the connection between the client and worker.
            token(str): A string used for authentication.
            client_public_key(str): The client's public key, for curve authentication.
            client_private_key(str): The client's private key, for curve authentication.
            server_public_key(str): The worker server's public key, for curve authentication.
            access_key(str): The access key used by AK/SK authorize.
            secret_key(str): The secret key for AK/SK authorize.
            tenant_id(str): The tenant ID.
            enable_cross_node_connection(bool): Indicates whether the client can connect to the standby node.
            req_timeout_ms(int): The timeout of request, when req_timeout_ms<=0, req_timeout_ms is the same
            with connect_timeout_ms.
            enable_exclusive_connection(bool): Experimental feature: improves IPC performance between client and
            datasystem_worker. A single datasystem_worker supports a maximum of 128 client connections with 
            `enable_exclusive_connection` enabled. If the number of concurrent connections exceeds this threshold,
            the system will throw a request exception.
            fast_transport_mem_size(int): The memory pool size in bytes used by client fast transport. Default is
            256MB. The valid range is [1, 2GB].
            service_discovery(ServiceDiscovery): The service discovery instance for discovering available workers.
                If provided, the client will use service discovery to find worker addresses instead of
                using the provided host and port.

        Raises:
            RuntimeError: Raise a runtime error if the client fails to connect to the worker.
            TypeError: Raise a type error if the input parameter is invalid.
        """
        args = [
            ["connect_timeout_ms", connect_timeout_ms, int],
            ["client_public_key", client_public_key, str],
            ["client_private_key", client_private_key, str],
            ["server_public_key", server_public_key, str],
            ["access_key", access_key, str],
            ["secret_key", secret_key, str],
            ["tenant_id", tenant_id, str],
            ["enable_cross_node_connection", enable_cross_node_connection, bool],
            ["enable_exclusive_connection", enable_exclusive_connection, bool],
            ["fast_transport_mem_size", fast_transport_mem_size, int]
        ]

        if service_discovery is not None:
            args.insert(0, ["service_discovery", service_discovery, ServiceDiscovery])
            if host or port:
                import warnings
                warnings.warn("host and port are ignored when service_discovery is provided")
        else:
            args.insert(0, ["host", host, str])
            args.insert(1, ["port", port, int])

        validator.check_args_types(args)
        validator.check_param_range("connect_timeout_ms", connect_timeout_ms, 0, validator.INT32_MAX_SIZE)
        validator.check_param_range(
            "fast_transport_mem_size", fast_transport_mem_size, 1, MAX_FAST_TRANSPORT_MEM_SIZE
        )

        if service_discovery is not None:
            _, host, port, _ = service_discovery.select_worker()
        else:
            host_provided = bool(host)
            port_provided = port > 0
            if host_provided != port_provided:
                raise RuntimeError("host and port must be provided together, or use service_discovery")

        self._client = ds.KVClient(
            host,
            port,
            connect_timeout_ms,
            token,
            client_public_key,
            client_private_key,
            server_public_key,
            access_key,
            secret_key,
            tenant_id,
            enable_cross_node_connection,
            req_timeout_ms,
            enable_exclusive_connection,
            fast_transport_mem_size
        )

        self._endpoint = (host, port) if service_discovery is None and host else None
        self._tenant = tenant_id

    def init(self):
        """ Init a client to connect to a worker.

        Raises:
            RuntimeError: Raise a runtime error if the client fails to connect to the worker.
        """
        status = self._client.Init()
        if status.is_error():
            raise RuntimeError(status.to_string())

    def set(self, key, val, write_mode=WriteMode.NONE_L2_CACHE, ttl_second=0):
        """ Invoke worker client to set the value of a key.

        Args:
            key(str): The key of string data.
            val(memoryview, bytes, bytearray, str): The data to be set.
            write_mode(WriteMode): controls whether data is written to the L2 cache to enhance data reliability.
                The options are as follows:
                    WriteMode.NONE_L2_CACHE:
                        Indicates that objects are only written to the cache.
                    WriteMode.WRITE_THROUGH_L2_CACHE:
                        Indicates that objects are synchronously written to both the cache and the L2 storage.
                        This mode ensures high data reliability but may affect performance due to 
                        the synchronous write operation.
                    WriteMode.WRITE_BACK_L2_CACHE:
                        Indicates that objects are initially written to the cache, and an asynchronous task is 
                        triggered to write the data to the L2 storage.
                        This improves performance but may lead to data loss if the worker fails before the data is 
                        persisted to the L2 storage.
                    WriteMode.NONE_L2_CACHE_EVICT:
                        Indicates that objects are only cached and are evictable when the cache capacity is 
                        insufficient. Data reliability is not required, and the data will not be written to 
                        the L2 storage upon eviction.
                    WriteMode.WRITE_BACK_L2_CACHE_EVICT:
                        Indicates that objects are cached and are evictable when the cache capacity is insufficient.
                        The data is asynchronously written to the L2 storage to improve reliability, 
                        but the object may be evicted from the cache before the write completes if the cache is full.
            ttl_second(uint32): controls the expire time of the data:
                If the value is greater than 0, the data will be deleted automatically after expired.
                If set to 0, the data need to be manually deleted.
        Raises:
            RuntimeError: Raise a runtime error if fails to set the value of the key.
            TypeError: Raise a type error if the input parameter is invalid.
        """
        args = [
            ["key", key, str],
            ["val", val, memoryview, bytes, bytearray, str],
            [
                "write_mode", write_mode, type(WriteMode.NONE_L2_CACHE), type(WriteMode.WRITE_BACK_L2_CACHE),
                type(WriteMode.WRITE_THROUGH_L2_CACHE), type(WriteMode.NONE_L2_CACHE_EVICT),
                type(WriteMode.WRITE_BACK_L2_CACHE_EVICT),
            ],
            ["ttl_second", ttl_second, int]
        ]
        validator.check_args_types(args)

        if isinstance(val, str):
            val = str.encode(val)
        status = self._client.Set(key, val, write_mode.value, ttl_second)
        if status.is_error():
            raise RuntimeError(status.to_string())

    def set_immutable(self, key, val, *, durable=False, dependencies=()):
        """Insert a contiguous byte buffer if the key is absent, preserving an existing value."""
        validator.check_args_types([["key", key, str], ["durable", durable, bool]])
        view = memoryview(val).cast("B")
        mode = WriteMode.WRITE_THROUGH_L2_CACHE if durable else WriteMode.NONE_L2_CACHE
        if self._endpoint is None:
            raise ValueError("immutable writes require an explicit worker host and port")
        if isinstance(dependencies, (str, bytes)):
            raise TypeError("dependencies must be a collection of keys")
        status = self._client.SetImmutable(key, view, mode.value, *self._endpoint, set(dependencies))
        if status.is_error():
            raise RuntimeError(status.to_string())

    @property
    def supports_immutable_batch(self):
        return self._endpoint is not None and callable(getattr(self._client, "SetImmutableBatch", None))

    def set_immutable_batch(self, entries, *, durable=False):
        """Submit 1–256 independent fixed-owner NX writes, checking every native status.

        Existing values are preserved. The group is not atomic. Verify record contents
        separately and reconcile an uncertain response before reusing an operation.
        """
        self._set_immutable_values(entries, durable=durable, group=False)

    @property
    def supports_immutable_group(self):
        return self._endpoint is not None and callable(getattr(self._client, "SetImmutableGroup", None))

    def _immutable_groups(self):
        state = self.__dict__.get("_group_state")
        if state is None:
            state = self.__dict__.setdefault("_group_state", _ImmutableGroups())
        return state

    def immutable_group_stats(self):
        """Return per-client submission counts, not a wire RPC count."""
        return self._immutable_groups().snapshot()

    def set_immutable_group(self, entries, *, durable=False):
        """Publish independent fixed-owner NX values. Verify each key, including after partial failure."""
        self._set_immutable_values(entries, durable=durable, group=True)

    def _set_immutable_values(self, entries, *, durable, group, frozen=False):
        if type(durable) is not bool:
            raise TypeError("durable must be bool")
        if group:
            if durable:
                raise ValueError("immutable groups only support volatile writes")
            if not self.supports_immutable_group:
                raise NotImplementedError("fixed-owner immutable groups require the new client binding")
        else:
            if not self.supports_immutable_batch:
                raise NotImplementedError("fixed-owner immutable batches require the new client binding")
        keys, buffers = [], []
        for key, value in entries:
            if not isinstance(key, str) or not key or len(keys) >= 256:
                raise ValueError("invalid immutable key or batch larger than 256")
            if frozen:
                if (not isinstance(value, memoryview) or not value.readonly or value.ndim != 1
                        or value.format != "B" or not value.c_contiguous):
                    raise ValueError("sealed immutable batches require read-only bytes")
                view = value
            else:
                view = memoryview(value).cast("B")
            if not view.nbytes:
                raise ValueError("empty immutable object")
            keys.append(key)
            buffers.append(view if frozen or isinstance(view.obj, bytes) else memoryview(bytes(view)))
        if not keys or len(set(keys)) != len(keys):
            raise ValueError("expected a nonempty batch of distinct keys")
        mode = WriteMode.WRITE_THROUGH_L2_CACHE if durable else WriteMode.NONE_L2_CACHE
        if group:
            statuses = self._immutable_groups().publish(self._client, keys, buffers, mode.value, self._endpoint)
        else:
            statuses = self._client.SetImmutableBatch(keys, buffers, mode.value, *self._endpoint)
        if len(statuses) != len(keys):
            raise RuntimeError("incomplete immutable batch response")
        failures = [idx for idx, status in enumerate(statuses) if status.is_error()]
        if failures:
            raise RuntimeError(f"immutable batch failed at indices {failures}: {statuses[failures[0]].to_string()}")

    def _change_refs(self, keys, increase):
        status, failed = self._client.ChangeReferences(keys, increase)
        if status.is_error() and not failed:
            raise RuntimeError(status.to_string())
        return failed

    def increase_refs(self, keys):
        """Acquire logical references under this registered client. Return failed keys."""
        return self._change_refs(keys, True)

    def decrease_refs(self, keys):
        """Release this client's logical references. Return failed keys."""
        return self._change_refs(keys, False)

    def query_object_sizes(self, keys):
        """Return master-recorded sizes under this tenant, including objects backed only by L2."""
        validator.check_args_types([["keys", keys, list]])
        status, sizes = self._client.QueryObjectSizes(keys)
        if status.is_error():
            raise RuntimeError(status.to_string())
        return sizes

    def get_object_locations(self, keys):
        """Return ordered (size, worker IDs) from the metadata directory."""
        validator.check_args_types([["keys", keys, list]])
        status, locations = self._client.GetObjectLocations(self._tenant, keys)
        if status.is_error():
            raise RuntimeError(status.to_string())
        return locations

    def set_value(self, val, write_mode=WriteMode.NONE_L2_CACHE, ttl_second=0):
        """Invoke worker client to set the value of a key.

        Args:
            val(memoryview, bytes, bytearray, str): The data to be set.
            write_mode(WriteMode): controls whether data is written to the L2 cache to enhance data reliability.
            ttl_second(uint32): controls the expire time of the data:
                If the value is greater than 0, the data will be deleted automatically after expired.
                If set to 0, the data need to be manually deleted.

        Returns:
            key: The key of object. If set failed, it will return empty string.

        Raises:
            RuntimeError: Raise a runtime error if fails to set the value of the key.
            TypeError: Raise a type error if the input parameter is invalid.
        """
        args = [
            ["val", val, memoryview, bytes, bytearray, str],
            [
                "write_mode", write_mode, type(WriteMode.NONE_L2_CACHE), type(WriteMode.WRITE_THROUGH_L2_CACHE),
                type(WriteMode.WRITE_BACK_L2_CACHE), type(WriteMode.NONE_L2_CACHE_EVICT),
                type(WriteMode.WRITE_BACK_L2_CACHE_EVICT)
            ],
            ["ttl_second", ttl_second, int]
        ]
        validator.check_args_types(args)
        if isinstance(val, str):
            val = str.encode(val)
        key = self._client.SetValue(val, write_mode.value, ttl_second)
        return key

    def mcreate(self, keys, sizes, write_mode=WriteMode.NONE_L2_CACHE, ttl_second=0):
        """Batch create shared-memory Buffers in datasystem.

           The returned Buffers can be filled directly with data; subsequently call mset_buffer()
           to cache it. This interface avoids the need for temporary memory and reduces
           one extra memory copy. The max keys size < 2000.

        Args:
            keys(str): The keys of objects.
            sizes(uint32): The sizes to create.
            write_mode(WriteMode): controls whether data is written to the L2 cache to enhance data reliability.
            ttl_second(uint32): controls the expire time of the data:
                If the value is greater than 0, the data will be deleted automatically after expired.
                If set to 0, the data need to be manually deleted.

        Returns:
            buffer_array: Return the buffer for the object to set.

        Raises:
            RuntimeError: Raise a runtime error if all the keys set fail.
            TypeError: Raise a type error if the input parameter is invalid.
        """
        args = [
            ["keys", keys, list],
            ["sizes", sizes, list],
            ["write_mode", write_mode, type(WriteMode.NONE_L2_CACHE), type(WriteMode.WRITE_THROUGH_L2_CACHE),
             type(WriteMode.WRITE_BACK_L2_CACHE), type(WriteMode.NONE_L2_CACHE_EVICT),
             type(WriteMode.WRITE_BACK_L2_CACHE_EVICT)],
            ["ttl_second", ttl_second, int]
        ]
        validator.check_args_types(args)

        status, buffer_array = self._client.MCreate(keys, sizes, write_mode.value, ttl_second)
        if status.is_error():
            raise RuntimeError(status.to_string())
        return buffer_array

    def mset_buffer(self, buffers):
        """Batch setter for multiple buffers.

           This interface is used together with mcreate to cache a batch of shared-memory Buffers into the
           datasystem. The max keys size < 2000.

        Args:
            buffers(StateValueBuffer):  A list of buffer objects previously returned by `mcreate`,
            each containing data ready to be stored.
            
        Raises:
            RuntimeError: Raise a runtime error if one of the keys set fail.
            TypeError: Raise a type error if the input parameter is invalid.
        """
        args = [["buffers", buffers, list]]
        validator.check_args_types(args)

        status = self._client.MSetBuffer(buffers)

        if status.is_error():
            raise RuntimeError(status.to_string())

    def get_buffers(self, keys: list, timeout_ms=0):
        """ Retrieve multiple objects as read-only buffers.

        Args:
            keys(str): The key list of string type.
            ttl_second(uint32): controls the expire time of the data:
                If the value is greater than 0, the data will be deleted automatically after expired.
                If set to 0, the data need to be manually deleted.
        
        Raises:
            RuntimeError: Raise a runtime error if fails to get the value of all keys.
            TypeError: Raise a type error if the input parameter is invalid.
        """
        args = [
            ["keys", keys, list],
            ["timeout_ms", timeout_ms, int]
        ]
        validator.check_args_types(args)

        status, buffer_array = self._client.MGetBuffer(keys, timeout_ms)
        if status.is_error():
            raise RuntimeError(status.to_string())

        return buffer_array

    def mset(self, keys, vals, write_mode=WriteMode.NONE_L2_CACHE, ttl_second=0, existence_opt=ExistenceOpt.NONE):
        """Multi-key set interface, it can batch set keys and return failed keys. The max keys size < 2000 and
           the max value for key to set < 500 * 1024.

        Args:
            keys(str): The keys of objects.
            vals(memoryview, bytes, bytearray, str): The vals to set.
            write_mode(WriteMode): controls whether data is written to the L2 cache to enhance data reliability.
            ttl_second(uint32): controls the expire time of the data:
                If the value is greater than 0, the data will be deleted automatically after expired.
                If set to 0, the data need to be manually deleted.
            existence_opt(ExistenceOpt): Controlling the behavior of Set keys.
                The options are as follows:
                ExistenceOpt.NONE: Set the key without checking whether the key exists.
                ExistenceOpt.NX(Not support): Only set the key if it does not already exist.

        Returns:
            failedKeys: Return the keys that failed to set.

        Raises:
            RuntimeError: Raise a runtime error if all the keys set fail.
            TypeError: Raise a type error if the input parameter is invalid.
        """
        args = [
            ["keys", keys, list],
            ["vals", vals, list],
            ["write_mode", write_mode, type(WriteMode.NONE_L2_CACHE), type(WriteMode.WRITE_THROUGH_L2_CACHE),
             type(WriteMode.WRITE_BACK_L2_CACHE), type(WriteMode.NONE_L2_CACHE_EVICT),
             type(WriteMode.WRITE_BACK_L2_CACHE_EVICT)],
            ["ttl_second", ttl_second, int],
            ["existence_opt", existence_opt, type(ExistenceOpt.NONE), type(ExistenceOpt.NX)]
        ]
        validator.check_args_types(args)
        vals = [val.encode() if isinstance(val, str) else val for val in vals]

        status, failed_keys = self._client.MSet(keys, vals, write_mode.value, ttl_second, existence_opt.value)
        if status.is_error():
            raise RuntimeError(status.to_string())
        return failed_keys

    def msettx(self, keys, vals, write_mode=WriteMode.NONE_L2_CACHE, ttl_second=0, existence_opt=ExistenceOpt.NONE):
        """Deprecated transactional multi-key set interface.

        This deprecated API is kept only for SDK compatibility and always raises RuntimeError.

        Args:
            keys(str): The keys of objects.
            vals(memoryview, bytes, bytearray, str): The vals to set.
            write_mode(WriteMode): controls whether data is written to the L2 cache to enhance data reliability.
            ttl_second(uint32): controls the expire time of the data.
            existence_opt(ExistenceOpt): Controlling the behavior of Set keys.

        Raises:
            RuntimeError: Always raised because this is a deprecated API.
            TypeError: Raise a type error if the input parameter is invalid.
        """
        args = [
            ["keys", keys, list],
            ["vals", vals, list],
            ["write_mode", write_mode, type(WriteMode.NONE_L2_CACHE), type(WriteMode.WRITE_THROUGH_L2_CACHE),
             type(WriteMode.WRITE_BACK_L2_CACHE), type(WriteMode.NONE_L2_CACHE_EVICT),
             type(WriteMode.WRITE_BACK_L2_CACHE_EVICT)],
            ["ttl_second", ttl_second, int],
            ["existence_opt", existence_opt, type(ExistenceOpt.NONE), type(ExistenceOpt.NX)]
        ]
        validator.check_args_types(args)
        vals = [val.encode() if isinstance(val, str) else val for val in vals]

        status = self._client.MSetTx(keys, vals, write_mode.value, ttl_second, existence_opt.value)
        if status.is_error():
            raise RuntimeError(status.to_string())

    def supports_read_intervals(self) -> bool:
        """Check local binding support. All workers must also support partial transfers."""
        return callable(getattr(self._client, "ReadIntervals", None))

    def supports_packed_intervals(self) -> bool:
        """Check the binding and client route. The workers confirm v1 on each packed request."""
        return self.supports_read_intervals() and callable(getattr(self._client, "ReadPackedIntervals", None))

    def supports_exact_packed_intervals(self) -> bool:
        """Check local data3 support. Each packed request still needs updated workers."""
        return self.supports_packed_intervals()

    @property
    def packed_intervals(self) -> bool:
        return getattr(self, "_packed_intervals", False)

    @property
    def packed_singletons(self) -> bool:
        return getattr(self, "_packed_singletons", False)

    def set_packed_intervals(self, enabled: bool, *, singletons: bool = False):
        """Select packed reads before sharing this client with readers. Disabled by default."""
        if type(enabled) is not bool or type(singletons) is not bool:
            raise TypeError("Expected boolean packed interval settings")
        if singletons and not enabled:
            raise ValueError("Single-range packed reads require packed intervals")
        if enabled and not self.supports_packed_intervals():
            raise RuntimeError("Packed reads require a compatible native client and local worker route")
        self._packed_intervals = enabled
        self._packed_singletons = singletons

    def supports_direct_reads(self) -> bool:
        """Check the local binding only. Each Worker must explicitly confirm the requested operation."""
        return self.supports_read_intervals() and all(
            callable(getattr(self._client, name, None)) for name in ("PrepareDirectReads", "ReleaseDirectReads"))

    def prepare_direct_reads(self, keys, rails, session):
        """Obtain ordered, read-only URMA grants. Use one fresh session per lifetime.

        The segment may include isolated page padding. Read only offsets in [0, grant["size"]).
        The caller owns cleanup for every attempted key, including after an ambiguous failure.
        """
        if not self.supports_direct_reads():
            raise RuntimeError("Direct READ requires a matching native SDK and local worker route")
        sizes = _direct_keys(keys, rails, session)
        ordered = list(sizes)
        page_size = os.sysconf("SC_PAGE_SIZE")
        if page_size <= 0:
            raise RuntimeError("Unknown system page size")
        grants, tokens, epochs = [], set(), {}
        for first in range(0, len(ordered), _DIRECT_BATCH_SIZE):
            batch = ordered[first:first + _DIRECT_BATCH_SIZE]
            status, rows = self._client.PrepareDirectReads(batch, rails, session)
            if status.is_error():
                raise RuntimeError(status.to_string())
            if not isinstance(rows, list) or len(rows) != len(batch):
                raise RuntimeError("Incomplete direct READ batch")
            for key, row in zip(batch, rows):
                grant = _direct_grant(row, key, sizes[key], rails, page_size)
                owner, epoch, token = grant["owner"], grant["epoch"], grant["token"]
                if token in tokens or epochs.setdefault(owner, epoch) != epoch:
                    raise RuntimeError("Duplicate direct READ token or mixed owner generations")
                tokens.add(token)
                grants.append(grant)
        return grants

    def release_direct_reads(self, keys, session, *, rails=1):
        """After draining DMA and unimporting segments, retire exactly this session. Retry with the same arguments."""
        if not self.supports_direct_reads():
            raise RuntimeError("Direct READ unavailable")
        ordered = list(_direct_keys(keys, rails, session))
        for first in range(0, len(ordered), _DIRECT_BATCH_SIZE):
            status = self._client.ReleaseDirectReads(ordered[first:first + _DIRECT_BATCH_SIZE], rails, session)
            if status.is_error():
                raise RuntimeError(status.to_string())

    def supports_worker_read(self) -> bool:
        """Check the local binding. Both workers must separately enable and acknowledge READ."""
        return self.supports_read_intervals() and all(
            callable(getattr(self._client, name, None)) for name in ("ReadWorkerIntervals", "ReleaseWorkerIntervals"))

    def read_worker_intervals(self, intervals) -> List[ReadOnlyBuffer]:
        """Force native worker READ, including singleton keys. Retire attempted keys even on errors."""
        if not self.supports_worker_read():
            raise RuntimeError("Worker READ requires a matching native SDK and local worker route")
        return self._intervals(intervals, worker_read=True)

    def prepare_worker_intervals(self, keys):
        """Acquire physical pins without moving payloads. Retire all attempted keys after use."""
        if not callable(getattr(self._client, "PrepareWorkerIntervals", None)):
            raise RuntimeError("Worker READ preauthorization unavailable")
        self._control_worker_intervals(keys, self._client.PrepareWorkerIntervals)

    def release_worker_intervals(self, keys):
        """Retire the calling client's worker pins. Returned local buffers remain independently valid."""
        self._control_worker_intervals(keys, getattr(self._client, "ReleaseWorkerIntervals", None))

    def _control_worker_intervals(self, keys, operation):
        if not self.supports_worker_read():
            raise RuntimeError("Worker READ unavailable")
        keys = list(dict.fromkeys(keys))
        if any(not isinstance(k, str) or not _PACKED_MEMORY_KEY.fullmatch(k) for k in keys):
            raise ValueError("Expected data2 or data3 memory keys")
        for first in range(0, len(keys), 10000):
            status = operation(keys[first:first + 10000])
            if status.is_error():
                raise RuntimeError(status.to_string())

    def read_intervals(self, intervals) -> List[ReadOnlyBuffer]:
        """Read exact (key, offset, size) byte ranges in order from immutable objects.

        By default repeated keys use independent calls. With set_packed_intervals(True),
        a batch containing a repeated key requires disjoint hs1 memory data2 or data3
        intervals (256/key, 10000 total, 64 MiB). All-singleton batches use regular Get unless singletons=True.
        Packed calls fail on unsupported workers and never retry via the legacy API.
        The result exposes native_calls, excluding internal retries and RPC splits.
        A missing object or truncated interval fails the whole operation.
        """
        return self._intervals(intervals, worker_read=False)

    def _intervals(self, intervals, *, worker_read):
        if not self.supports_read_intervals():
            raise RuntimeError("Interval reads require a compatible native client and local worker route")
        packed = worker_read or self.packed_intervals
        rounds = []
        occurrences = {}
        groups = {}
        for index, (key, offset, size) in enumerate(intervals):
            if not isinstance(key, str) or not key:
                raise ValueError("Expected a non-empty string key")
            if type(offset) is not int or type(size) is not int or offset < 0 or size <= 0 or offset + size >= 1 << 64:
                raise ValueError("Invalid interval offset or size")
            if packed:
                groups.setdefault(key, []).append((offset, size, index))
                continue
            number = occurrences.get(key, 0)
            occurrences[key] = number + 1
            if number == len(rounds):
                rounds.append([])
            rounds[number].append((index, (key, offset, size)))

        if packed:
            if groups and (worker_read or self.packed_singletons or any(len(group) > 1 for group in groups.values())):
                return _read_packed_intervals(self._client, groups, worker_read=worker_read)
            rounds = [[(index, (key, offset, size)) for key, ((offset, size, index),) in groups.items()]]
            result = _PackedIntervalBuffers([None] * len(groups))
        else:
            result = _IntervalBuffers([None] * sum(map(len, rounds)))
        batch_limit = 10000
        for items in rounds:
            for start in range(0, len(items), batch_limit):
                batch = items[start:start + batch_limit]
                status, buffers = self._client.ReadIntervals([entry for _, entry in batch])
                result.native_calls += 1
                if status.is_error():
                    raise RuntimeError(status.to_string())
                if len(buffers) != len(batch):
                    raise RuntimeError("Unexpected interval read result count")
                for (index, (_, _, size)), buffer in zip(batch, buffers):
                    if buffer is None or buffer.GetSize() != size:
                        raise RuntimeError("Missing object or incomplete interval read")
                    result[index] = ReadOnlyBuffer(buffer)
        return result

    def get_read_only_buffers(self, keys: list = None, timeout_ms=0) -> List[ReadOnlyBuffer]:
        """ Get the values of all given keys.

        Args:
            keys(list): The key list of string type.
            timeout_ms(int): TimeoutMs of waiting for the result return if object not ready.
                A positive integer number required. 0 means no waiting time allowed.
        Returns:
            values(list): The value list of keys. If the key is not found, it will raise RuntimeError.

        Raises:
            RuntimeError: Raise a runtime error if fails to get the value of all keys.
            TypeError: Raise a type error if the input parameter is invalid.
        """
        args = [["keys", keys, list], ["timeout_ms", timeout_ms, int]]
        validator.check_args_types(args)
        validator.check_param_range("timeout_ms", timeout_ms, 0, validator.INT32_MAX_SIZE)
        status, buffer_array = self._client.GetReadOnlyBuffers(keys, timeout_ms)  # returned value is bytes type
        if status.is_error():
            raise RuntimeError(status.to_string())

        buffer_list = []
        for buffer in buffer_array:
            buf = None
            if buffer is not None:
                buf = ReadOnlyBuffer(buffer)
            buffer_list.append(buf)

        return buffer_list

    def get(self, keys: list = None, convert_to_str: bool = False, sub_timeout_ms=0):
        """ Get the values of all given keys.

        Args:
            keys(list): The key list of string type.
            convert_to_str(bool): True: convert the return value to string, False: return bytes directly.
            sub_timeout_ms(int): TimeoutMs of waiting for the result return if object not ready.
                A positive integer number required. 0 means no waiting time allowed.
        Returns:
            values(list): The value list of keys. If the key is not found, it will raise RuntimeError.

        Raises:
            RuntimeError: Raise a runtime error if fails to get the value of all keys.
            TypeError: Raise a type error if the input parameter is invalid.
        """
        args = [["keys", keys, list], ["sub_timeout_ms", sub_timeout_ms, int]]
        validator.check_args_types(args)
        if keys is None:
            raise RuntimeError(r"The input of keys list should not be empty")
        validator.check_param_range("sub_timeout_ms", sub_timeout_ms, 0, validator.INT32_MAX_SIZE)
        status, values = self._client.Get(keys, sub_timeout_ms)  # returned value is bytes type
        if status.is_error():
            raise RuntimeError(status.to_string())
        if convert_to_str is False:
            return values
        ret_vals = []
        for val in values:
            ret_vals.append(val.decode() if val is not None else None)
        return ret_vals

    def read(self, read_params) -> List[ReadOnlyBuffer]:
        """Some data in an object can be read based on the specified key and parameters.
           In some scenarios, read amplification can be avoided.

        Args:
            read_params(list): List of namedtuple ReadParam.

        Returns:
            read_only_buffer_list(list): Return List[ReadOnlyBuffer]. If the key is not found,
                                         it will raise RuntimeError.

        Raises:
            RuntimeError: Raise a runtime error if fails to get the value of one key.
            TypeError: Raise a type error if the input parameter is invalid.
        """
        args = [["read_params", read_params, list]]
        validator.check_args_types(args)
        if read_params is None:
            raise RuntimeError(r"The input of read_param list should not be empty")
        cpp_read_params = []
        for read_param in read_params:
            cpp_read_params.append(ds.ReadParam.build(read_param.key, read_param.offset, read_param.size))

        status, buffer_array = self._client.ReadSpecifyOffsetData(cpp_read_params)
        if status.is_error():
            raise RuntimeError(status.to_string())

        read_only_buffer_list = []
        for buffer in buffer_array:
            buf = None
            if buffer is not None:
                buf = ReadOnlyBuffer(buffer)
            read_only_buffer_list.append(buf)

        return read_only_buffer_list

    def delete(self, keys: list = None):
        """ Delete the values of all given keys.

        Args:
            keys(list): The data list of string type.

        Returns:
            failed_keys(list): The failed delete keys.

        Raises:
            RuntimeError: Raise a runtime error if fails to delete the value of all keys.
            TypeError: Raise a type error if the input parameter is invalid.
        """
        args = [["keys", keys, list]]
        validator.check_args_types(args)
        if keys is None:
            raise RuntimeError(r"The input of keys list should not be empty")
        status, failed_keys = self._client.Del(keys)
        if status.is_error():
            raise RuntimeError(status.to_string())
        return failed_keys

    def generate_key(self, prefix: str = ''):
        """ Generate a unique key for SET.

        Args:
            prefix(str): The key prefix. If prefix is empty, a random UUID key is returned;
                if prefix is non-empty, prefix is returned as-is.

        Returns:
            key(string): The unique key, if the key fails to be generated, an empty string is returned.

        Examples:
            >>> from yr.datasystem.kv_client import KVClient
            >>> client = KVClient('127.0.0.1', 18482)
            >>> client.init()
            >>> client.generate_key()
            '0a595240-5506-4c7c-b1f7-7abfb1eb4add'
            >>> client.generate_key('my_key')
            'my_key'
        """
        args = [["prefix", prefix, str]]
        validator.check_args_types(args)
        status, key = self._client.generate_key(prefix)
        if status.is_error():
            raise RuntimeError(status.to_string())
        return key

    def exist(self, keys) -> list:
        """
        Check the existence of the given keys in the data system.

        Args:
            keys(list): The data list of string type. Constraint: The number of keys cannot exceed 10,000.

        Returns:
            exists(list): The existence of the corresponding key.

        Raises:
            RuntimeError: Raise a runtime error if all keys do not exist.
            TypeError: Raise a type error if the input parameter is invalid.

        Examples:
            >>> from yr.datasystem.kv_client import KVClient
            >>> client = KVClient('127.0.0.1', 18482)
            >>> keys = [self.random_str() for _ in range(3)]
            >>> val = self.random_str(20)
            >>> client.set(keys[0], val)
            >>> client.set(keys[2], val)
            >>> client.exist(keys)
            [True, False, True]
        """
        args = [["keys", keys, list]]
        validator.check_args_types(args)
        status, exists = self._client.exist(keys)
        if status.is_error():
            raise RuntimeError(status.to_string())
        return exists

    def expire(self, keys, ttl_second) -> list:
        """
        Set the expiration time for key list (in seconds).

        Args:
            keys(list): The data list of string type. Constraint: The number of keys cannot exceed 10,000.
            ttl_second(uint32): TTL in seconds. If the value is greater than 0, the data will be deleted automatically
                after expired. If set to 0, the data need to be manually deleted.

        Returns:
            failed_keys(list): The keys that setting expiration time failed.

        Raises:
            RuntimeError: Raise a runtime error if all keys expiring failed.
            TypeError: Raise a type error if the input parameter is invalid.

        Examples:
            >>> from yr.datasystem.kv_client import KVClient
            >>> client = KVClient('127.0.0.1', 18482)
            >>> keys = [self.random_str() for _ in range(3)]
            >>> val = self.random_str(20)
            >>> ttl_second = 6000
            >>> client.set(keys[0], val)
            >>> client.set(keys[2], val)
            >>> client.expire(keys, ttl_second)
        """
        args = [["keys", keys, list], ["ttl_second", ttl_second, int]]
        validator.check_args_types(args)
        status, failed_keys = self._client.expire(keys, ttl_second)
        if status.is_error():
            raise RuntimeError(status.to_string())
        return failed_keys

    def health_check(self) -> "Status":
        """
        Check the health status of the worker service.

        Returns:
            Status: health status of the datasystem worker.
        
        Examples:
            >>> from yr.datasystem.kv_client import KVClient
            >>> client = KVClient('127.0.0.1', 18482)
            >>> client.init()
            >>> client.health_check().is_ok()
            True
        """
        return self._client.HealthCheck()
