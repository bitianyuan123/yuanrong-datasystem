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
from enum import Enum
from typing import List
import warnings

from yr.datasystem.lib import libds_client_py as ds
from yr.datasystem.object_client import WriteMode, ClientTransportProtocol, validate_transport_protocols
from yr.datasystem.util import Validator as validator
from yr.datasystem.service_discovery import CoordinatorServiceDiscovery

DEFAULT_FAST_TRANSPORT_MEM_SIZE = 256 * 1024 * 1024
MAX_FAST_TRANSPORT_MEM_SIZE = 2 * 1024 * 1024 * 1024


class ExistenceOpt(Enum):
    """
    Features: Wrapping the ExistenceOpt.
    """

    NONE = ds.ExistenceOpt.NONE
    NX = ds.ExistenceOpt.NX


class DataPlacementPolicy(Enum):
    """
    Features: Wrapping the DataPlacementPolicy for Set/MSet placement when local cache is disabled.

    ===================================  ==================================================================
    Definition                            Description
    ===================================  ==================================================================
    `DataPlacementPolicy.PREFERRED_SAME_NODE`  Prefer placing Set/MSet payloads on the same node as the bound worker.
    `DataPlacementPolicy.REQUIRED_SAME_NODE`   Require placing Set/MSet payloads on the same node as the bound worker.
    `DataPlacementPolicy.PREFERRED_META_OWNER` Route Set/MSet payloads to the metadata owner directly.
    ===================================  ==================================================================
    """

    PREFERRED_SAME_NODE = ds.DataPlacementPolicy.PREFERRED_SAME_NODE
    REQUIRED_SAME_NODE = ds.DataPlacementPolicy.REQUIRED_SAME_NODE
    PREFERRED_META_OWNER = ds.DataPlacementPolicy.PREFERRED_META_OWNER


class SetParam:
    """
    The set property of key
    """

    def __init__(self) -> None:
        self.write_mode = WriteMode.NONE_L2_CACHE
        self.ttl_second = 0
        self.existence = ExistenceOpt.NONE

    # Defines the reliability of object
    write_mode: WriteMode
    # Time-To-Live,unit is second
    ttl_second: int
    # Determines if setting is allowed when the key already exists.
    existence: ExistenceOpt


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


class _NativeGroupBuffer(ReadOnlyBuffer):
    def _check_buffer(self):
        if not isinstance(self._state_val_buffer, getattr(ds, "NativeReadPage", ())):
            super()._check_buffer()


class _IntervalSlice(_NativeGroupBuffer):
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
        return ReadOnlyBuffer.immutable_data(first).cast("B").toreadonly()


_PACKED_MEMORY_KEY = re.compile(r"hs1\.[0-9a-f]{64}\.m\.data[234]\.[0-9a-f]{64}\.([1-9][0-9]{0,19})\.[0-9a-f]{64}")


def _read_packed_intervals(client, groups, native_mode=None):
    batch = []
    total = 0
    for key, ranges in groups.items():
        match = _PACKED_MEMORY_KEY.fullmatch(key)
        if not match or len(ranges) > 256:
            raise ValueError("Packed reads require data2, data3 or data4 keys and at most 256 intervals per key")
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
    if native_mode is None:
        status, buffers = client.ReadPackedIntervals(batch)
    else:
        status, buffers = client.ReadNativeIntervals(native_mode, batch)
    if status.is_error():
        raise RuntimeError(status.to_string())
    if len(buffers) != len(groups):
        raise RuntimeError("Unexpected packed interval result count")
    result = _PackedIntervalBuffers([None] * len(batch))
    result.native_calls = 1
    for ranges, buffer in zip(groups.values(), buffers):
        cursor = 0
        for _, size, index in ranges:
            result[index] = _IntervalSlice(buffer, cursor, size)
            cursor += size
        if buffer is None or buffer.GetSize() != cursor:
            raise RuntimeError("Missing object or incomplete packed interval read")
    return result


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
        req_timeout_ms=0,
        fast_transport_mem_size=DEFAULT_FAST_TRANSPORT_MEM_SIZE,
        service_discovery=None,
        enable_local_cache=True,
        data_placement_policy=DataPlacementPolicy.PREFERRED_SAME_NODE,
        transport_protocols=None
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
            req_timeout_ms(int): The timeout of request, when req_timeout_ms<=0, req_timeout_ms is the same
            with connect_timeout_ms.
            fast_transport_mem_size(int): The memory pool size in bytes used by client fast transport. Default is
            256MB. The valid range is [1, 2GB].
            service_discovery(CoordinatorServiceDiscovery): The service discovery instance for
            discovering available workers. If provided, the native client will use service discovery to find worker
            addresses instead of using the provided host and port. Call service_discovery.init() before creating
            KVClient.
            enable_local_cache(bool): Indicates whether to enable the local client cache. Default is True. When False,
            Get/MGet query metadata owners through the transport layer instead of using the bound worker path.
            data_placement_policy(DataPlacementPolicy): Set/MSet data placement policy. Only takes effect when
            enable_local_cache is False. Default is DataPlacementPolicy.PREFERRED_SAME_NODE, matching the C++
            ConnectOptions default. Independent of enable_local_cache: callers may set
            DataPlacementPolicy.PREFERRED_META_OWNER to route Set/MSet to the metadata owner.
            transport_protocols(list): The allowed network data protocols for host traffic in priority order.
            Each element must be a ClientTransportProtocol value, the list has at most 2 entries, and duplicate
            protocols are rejected. None or an empty list selects AUTO: [TCP] in an SDK built without URMA,
            [URMA, TCP] in a URMA-enabled SDK. Same-host SHM keeps priority over both. Example:
            [ClientTransportProtocol.TCP, ClientTransportProtocol.URMA] prefers TCP and allows URMA as fallback.
            Default is None (AUTO).

        Raises:
            RuntimeError: Raise a runtime error if the client fails to connect to the worker.
            TypeError: Raise a type error if the input parameter is invalid.
            ValueError: Raise a value error if the transport protocol list shape is invalid.
        """
        args = [
            ["connect_timeout_ms", connect_timeout_ms, int],
            ["client_public_key", client_public_key, str],
            ["client_private_key", client_private_key, str],
            ["server_public_key", server_public_key, str],
            ["access_key", access_key, str],
            ["secret_key", secret_key, str],
            ["tenant_id", tenant_id, str],
            ["fast_transport_mem_size", fast_transport_mem_size, int],
            ["enable_local_cache", enable_local_cache, bool],
            ["data_placement_policy", data_placement_policy, type(DataPlacementPolicy.PREFERRED_SAME_NODE)],
        ]

        if service_discovery is not None:
            args.insert(0, ["service_discovery", service_discovery, CoordinatorServiceDiscovery])
            if host or port:
                warnings.warn("host and port are ignored when service_discovery is provided", stacklevel=2)
        else:
            args.insert(0, ["host", host, str])
            args.insert(1, ["port", port, int])

        validator.check_args_types(args)
        validator.check_param_range("connect_timeout_ms", connect_timeout_ms, 0, validator.INT32_MAX_SIZE)
        validator.check_param_range(
            "fast_transport_mem_size", fast_transport_mem_size, 1, MAX_FAST_TRANSPORT_MEM_SIZE
        )
        transport_protocol_values = self._validate_transport_protocols(transport_protocols)

        if service_discovery is None:
            host_provided = bool(host)
            port_provided = port > 0
            if host_provided != port_provided:
                raise RuntimeError("host and port must be provided together, or use service_discovery")
        elif not service_discovery.initialized:
            raise RuntimeError("service_discovery is not initialized, call init() before creating KVClient")

        # Positional order matches the pybind KVClient constructors: the
        # service_discovery (std::shared_ptr<IServiceDiscovery>) slot sits
        # before enable_local_cache/data_placement_policy in the with-discovery
        # overload. Build the list with the matching tail order so positional
        # dispatch picks the correct overload.
        client_args = [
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
            req_timeout_ms,
            fast_transport_mem_size,
        ]
        if service_discovery is not None:
            client_args.append(service_discovery.native_discovery)
        self._interval_reads_enabled = enable_local_cache
        client_args.append(enable_local_cache)
        client_args.append(data_placement_policy.value)
        client_args.append(transport_protocol_values)
        self._client = ds.KVClient(*client_args)
        self._endpoint = (host, port) if service_discovery is None and host else None
        self._tenant = tenant_id

    @staticmethod
    def _validate_transport_protocols(transport_protocols):
        return validate_transport_protocols(transport_protocols)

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

    @property
    def supports_commit_and_bind(self):
        return self._endpoint is not None and callable(getattr(self._client, "SetImmutableBatchAndBind", None))

    def set_immutable_and_bind(self, key, value, *, grant_set, trusted, durable=False, dependencies=()):
        """Return True only when the server verified the data3 payload and installed the grant."""
        if tuple(dependencies):
            raise ValueError("commit-and-bind does not accept dependent objects")
        return self.set_immutable_batch_and_bind([(key, value)], grant_set=grant_set, trusted=trusted,
                                                 durable=durable)[0]

    def set_immutable_batch_and_bind(self, entries, *, grant_set, trusted, durable=False):
        """Publish independent NX objects. False requires ordinary content verification.

        A failed call can have committed some objects. Reconcile writes and release
        grant_set even when the transport did not confirm the entire batch.
        """
        if trusted is not True or durable is not False:
            raise ValueError("commit-and-bind requires explicit trust and in-memory objects")
        self._check_grant_name(grant_set)
        if not self.supports_commit_and_bind:
            raise NotImplementedError("commit-and-bind requires a fixed owner and matching native bindings")
        keys, buffers = self._immutable_entries(entries)
        replies = self._client.SetImmutableBatchAndBind(keys, buffers, *self._endpoint, grant_set)
        if len(replies) != len(keys):
            raise RuntimeError("incomplete commit-and-bind response")
        installed = []
        for index, (status, bound) in enumerate(replies):
            if status.is_error():
                raise RuntimeError(f"immutable write failed at index {index}: {status.to_string()}")
            if type(bound) is not bool:
                raise RuntimeError("invalid commit-and-bind response")
            installed.append(bound)
        return installed

    @property
    def supports_immutable_confirmed(self):
        return self._endpoint is not None and callable(getattr(self._client, "SetImmutableBatchConfirmed", None))

    @property
    def supports_immutable_groups(self):
        return self.supports_immutable_confirmed and callable(getattr(self._client, "SetImmutableBatchConfirmedGroups", None))

    def prepare_native_seals(self):
        """Build pinned lanes from the caller's allowed CPUs before entering a seal worker."""
        self._parallel_seals(None)

    def _parallel_seals(self, keys):
        config = getattr(self, "_seal_config", None)
        if config is None:
            writers = int(os.getenv("DS_NATIVE_SEAL_WRITERS", "0"))
            minimum = int(os.getenv("DS_NATIVE_SEAL_MIN_KEYS", "4"))
            chunk = int(os.getenv("DS_NATIVE_SEAL_CHUNK", "1"))
            if not 0 <= writers <= 16 or not 2 <= minimum <= 256 or not 1 <= chunk <= 256:
                raise ValueError("invalid seal writers, minimum batch size or chunk")
            config = self._seal_config = (writers, minimum, chunk)
        writers, minimum, chunk = config
        if not writers or (keys is not None and len(keys) < minimum):
            return None
        if not hasattr(self, "_seal_pool"):
            configured = os.getenv("DS_NATIVE_SEAL_CPUS")
            cpus = [int(c) for c in configured.split(",")] if configured else [-1] * writers
            if configured and (len(cpus) < writers or min(cpus) < 0 or len(set(cpus)) != len(cpus)):
                raise ValueError("insufficient or duplicate native seal CPU budget")
            cpus = cpus[:writers]
            if not hasattr(ds, "_SealWriters") or not hasattr(self._client, "SetImmutableBatchConfirmedParallel"):
                raise NotImplementedError("native seal writers require matching bindings")
            self.__dict__.setdefault("_seal_pool", ds._SealWriters(cpus, chunk))
        return self._seal_pool

    def native_seal_stats(self):
        """Return cumulative native writer activity for this KVClient."""
        return self._seal_pool.stats() if hasattr(self, "_seal_pool") else {}

    def _seal_pairs(self, entries, receipts, groups):
        """Private decode only. The caller already confirmed every intent on this owner."""
        keys, buffers = self._immutable_entries(entries, frozen=True)
        names, records = self._immutable_entries(receipts, frozen=True)
        if not self.supports_immutable_confirmed or not hasattr(self._client, "SetImmutableSealPairs"):
            return NotImplemented
        if len(names) != len(keys) or set(keys).intersection(names):
            raise ValueError("expected one distinct receipt per object")
        if groups is not None:
            if not isinstance(groups, tuple) or len(groups) != len(keys):
                raise ValueError("expected one grant group per object")
            for group in groups:
                self._check_grant_name(group)
        writers = self._parallel_seals(keys)
        if writers is None:
            return NotImplemented
        replies = self._client.SetImmutableSealPairs(
            keys, buffers, names, records, *self._endpoint, groups or ("",) * len(keys), writers,
            os.getenv("DS_NATIVE_SEAL_PROFILE") == "1")
        if len(replies) != len(keys):
            raise RuntimeError("incomplete immutable seal response")
        results = []
        for index, (status, created, bound, confirmed, data_ns, receipt_ns) in enumerate(replies):
            if status.is_error():
                raise RuntimeError(f"seal write failed at index {index}: {status.to_string()}")
            if (any(type(v) is not bool for v in (created, bound, confirmed)) or (bound and groups is None)
                    or (confirmed and not created)):
                raise RuntimeError("invalid immutable seal outcome")
            results.append((created, bound, confirmed, data_ns, receipt_ns))
        return results

    def set_immutable_batch_confirmed(self, entries, *, durable=False, grant_set=None, trusted=False,
                                      frozen=False, parallel=True):
        """Return (created, installed) per independent NX write, in input order.

        Only a confirmed new publication sets created. Existing keys, retries and
        older servers require reconciliation unless a verified grant was installed.
        A tuple of grant names binds each key to its own request lifetime.
        A failure can leave a partially committed batch and outstanding grants.
        With frozen=True, callers must prohibit all alias writes until this call
        finishes. The read-only buffer exports keep the storage alive across RPCs.
        Set parallel=False to keep a phase off the native writer lanes.
        """
        if any(type(flag) is not bool for flag in (durable, frozen, trusted, parallel)):
            raise TypeError("durable, frozen, trusted and parallel must be bool")
        if grant_set is not None:
            if not trusted or durable:
                raise ValueError("commit-and-bind requires explicit trust and in-memory objects")
            if isinstance(grant_set, tuple):
                if not self.supports_immutable_groups:
                    raise NotImplementedError("per-key grants require matching native bindings")
                for group in grant_set:
                    self._check_grant_name(group)
            else:
                self._check_grant_name(grant_set)
        if not self.supports_immutable_confirmed:
            raise NotImplementedError("creation outcomes require a fixed owner and matching native bindings")
        keys, buffers = self._immutable_entries(entries, frozen=frozen)
        mode = WriteMode.WRITE_THROUGH_L2_CACHE if durable else WriteMode.NONE_L2_CACHE
        if isinstance(grant_set, tuple) and len(grant_set) != len(keys):
            raise ValueError("one grant group per immutable key is required")
        writers = self._parallel_seals(keys) if parallel and frozen and not durable and len(keys) > 1 else None
        if writers is not None:
            groups = grant_set if isinstance(grant_set, tuple) else (grant_set or "",) * len(keys)
            replies = self._client.SetImmutableBatchConfirmedParallel(
                keys, buffers, mode.value, *self._endpoint, groups, writers)
        elif isinstance(grant_set, tuple):
            replies = self._client.SetImmutableBatchConfirmedGroups(keys, buffers, mode.value, *self._endpoint, grant_set)
        else:
            replies = self._client.SetImmutableBatchConfirmed(keys, buffers, mode.value, *self._endpoint, grant_set or "")
        if len(replies) != len(keys):
            raise RuntimeError("incomplete immutable creation response")
        results = []
        for index, reply in enumerate(replies):
            if not isinstance(reply, tuple) or len(reply) != 3:
                raise RuntimeError("invalid immutable creation response")
            status, created, installed = reply
            if status.is_error():
                raise RuntimeError(f"immutable write failed at index {index}: {status.to_string()}")
            if type(created) is not bool or type(installed) is not bool or (installed and grant_set is None):
                raise RuntimeError("invalid immutable creation response")
            results.append((created, installed))
        return results

    @staticmethod
    def _immutable_entries(entries, *, frozen=False):
        keys, buffers = [], []
        for key, value in entries:
            if not isinstance(key, str) or not key or len(keys) >= 256:
                raise ValueError("invalid immutable key or batch larger than 256")
            view = memoryview(value).cast("B")
            if not view.nbytes:
                raise ValueError("empty immutable object")
            keys.append(key)
            if frozen and not view.readonly:
                raise ValueError("frozen immutable writes require read-only buffers")
            buffers.append(view if frozen or isinstance(view.obj, bytes) else memoryview(bytes(view)))
        if not keys or len(set(keys)) != len(keys):
            raise ValueError("expected a nonempty batch of distinct keys")
        return keys, buffers

    def set_immutable_batch(self, entries, *, durable=False):
        """Submit 1–256 independent fixed-owner NX writes, checking every native status.

        Existing values are preserved. The group is not atomic. Verify record contents
        separately and reconcile an uncertain response before reusing an operation.
        """
        if not self.supports_immutable_batch:
            raise NotImplementedError("fixed-owner immutable batches require the new client binding")
        if type(durable) is not bool:
            raise TypeError("durable must be bool")
        keys, buffers = self._immutable_entries(entries)
        mode = WriteMode.WRITE_THROUGH_L2_CACHE if durable else WriteMode.NONE_L2_CACHE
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

    def append(self, key, val, write_mode=WriteMode.NONE_L2_CACHE, ttl_second=0, is_update_ttl=False,
               initial_capacity_bytes=0, max_total_size_bytes=0):
        """ Append a binary suffix to a key.

        The key can be a new key or a key created by Append. Append does not support the local cache mode;
        it requires a routed client (enable_local_cache=False).

        Args:
            key(str): The key of string data.
            val(memoryview, bytes, bytearray, str): The nonempty bytes to append.
            write_mode(WriteMode): controls whether data is written to the L2 cache to enhance data reliability.
                Append only supports the following options:
                    WriteMode.NONE_L2_CACHE:
                        Indicates that objects are only written to the cache. This is the default.
                    WriteMode.NONE_L2_CACHE_EVICT:
                        Indicates that objects are only cached and are evictable when the cache capacity is
                        insufficient. The data will not be written to the L2 storage upon eviction.
            ttl_second(uint32): controls the expire time of the data:
                If the value is greater than 0, the data will be deleted automatically after expired.
                If set to 0, the data need to be manually deleted.
            is_update_ttl(bool): Whether to refresh an existing key's TTL using ttl_second when appending.
                If False, the existing expiration time is preserved.
            initial_capacity_bytes(uint32): Initial allocation size in bytes for a new key.
                If set to 0, the default allocation strategy is used. This value must not exceed
                max_total_size_bytes when the latter is nonzero.
            max_total_size_bytes(uint64): Maximum committed size in bytes, bound at key creation.
                If the appended suffix would exceed this limit, the call fails. Existing keys keep
                their bound limit. If set to 0, no explicit limit is applied.

        Raises:
            RuntimeError: Raise a runtime error if fails to append the value to the key.
                For example, the key or val is empty, the local cache mode is enabled, or the suffix
                would exceed max_total_size_bytes.
            TypeError: Raise a type error if the input parameter is invalid.
            ValueError: Raise a value error if the write_mode is not supported by Append.
        """
        args = [
            ["key", key, str],
            ["val", val, memoryview, bytes, bytearray, str],
            ["write_mode", write_mode, WriteMode],
            ["ttl_second", ttl_second, int],
            ["is_update_ttl", is_update_ttl, bool],
            ["initial_capacity_bytes", initial_capacity_bytes, int],
            ["max_total_size_bytes", max_total_size_bytes, int]
        ]
        validator.check_args_types(args)
        if write_mode not in (WriteMode.NONE_L2_CACHE, WriteMode.NONE_L2_CACHE_EVICT):
            raise ValueError("append only supports WriteMode.NONE_L2_CACHE or WriteMode.NONE_L2_CACHE_EVICT")

        if isinstance(val, str):
            val = str.encode(val)
        status = self._client.Append(key, val, write_mode.value, ttl_second, is_update_ttl,
                                     initial_capacity_bytes, max_total_size_bytes)
        if status.is_error():
            raise RuntimeError(status.to_string())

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

    def get_buffers(self, keys: list):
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
        args = [["keys", keys, list]]
        validator.check_args_types(args)

        status, buffer_array = self._client.MGetBuffer(keys)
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
                ExistenceOpt.NX: Only set the key if it does not already exist.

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

    def supports_native_reads(self) -> bool:
        """Local ABI only. The target workers must also authorize the requested route."""
        return all(callable(getattr(self._client, name, None)) for name in
                   ("ReadNativeIntervals", "NativeReadStats", "ReleaseNativeReads"))

    def supports_native_read_groups(self) -> bool:
        """Check whether this binding accepts pre-grouped immutable interval plans."""
        return self.supports_native_reads() and callable(getattr(self._client, "ReadNativeGroups", None))

    def _check_native_mode(self, mode, trusted):
        if mode not in ("worker", "client") or type(trusted) is not bool:
            raise ValueError("Expected native read mode worker or client and a boolean trust setting")
        if mode == "client" and not trusted:
            raise ValueError("Client READ requires explicit trust")
        if not self.supports_native_reads():
            raise RuntimeError("Native READ is unavailable in these bindings")

    def supports_native_rows(self) -> bool:
        return self.supports_native_reads() and all(callable(getattr(self._client, name, None)) for name in
                                                    ("SelectNativeRows", "PlanNativeRows", "ReadNativeRows"))

    def native_row_backend(self):
        """Return the matching local row-index ABI, never a substitute transport."""
        if self.supports_native_rows() and all(callable(getattr(self._client, name, None)) for name in
                                               ("NewRowDomain", "PlanIndexedRows", "ReadIndexedRows")):
            return self._client
        return None

    def select_native_rows(self, rows, page_rows, capacity):
        """Snapshot a contiguous int64 [slot, logical row, destination row] array."""
        return self._client.SelectNativeRows(rows, page_rows, capacity)

    def plan_native_rows(self, selection, keys, slices, source, target, bounds):
        lengths = []
        if not keys or len(set(keys)) != len(keys):
            raise ValueError("Expected unique native row parents")
        for key in keys:
            match = _PACKED_MEMORY_KEY.fullmatch(key) if type(key) is str else None
            if not match or int(match.group(1)) >= 1 << 64:
                raise ValueError("Invalid native row parent")
            lengths.append(int(match.group(1)))
        return self._client.PlanNativeRows(selection, lengths, slices, source, target, bounds, keys)

    def native_read_rows(self, mode, keys, plan, *, trusted=False):
        """Execute an authorized row plan as one compact native window."""
        self._check_native_mode(mode, trusted)
        status, buffer = self._client.ReadNativeRows(mode, keys, plan)
        if status.is_error():
            raise RuntimeError(status.to_string())
        if buffer is None:
            raise RuntimeError("Missing native row window")
        return _NativeGroupBuffer(buffer)

    def native_read_groups(self, mode: str, groups, *, trusted=False) -> List[ReadOnlyBuffer]:
        """Read ordered (key, tuple of (offset, length)) groups. Each key owns one compact view."""
        self._check_native_mode(mode, trusted)
        read = getattr(self._client, "ReadNativeGroups", None)
        if not callable(read):
            raise RuntimeError("Grouped native READ is unavailable in these bindings")
        seen = set()
        batch = []
        count = 0
        for key, ranges in groups:
            match = _PACKED_MEMORY_KEY.fullmatch(key) if type(key) is str else None
            if not match or key in seen or type(ranges) is not tuple or not 0 < len(ranges) <= 256:
                raise ValueError("Expected unique native object keys with 1 to 256 ordered intervals")
            length = int(match.group(1))
            count += len(ranges)
            if length >= 1 << 64 or count > 10000:
                raise ValueError("Invalid native object size or too many read intervals")
            seen.add(key)
            batch.append((key, length, ranges))
        if not batch:
            return []
        status, buffers = read(mode, batch)
        if status.is_error():
            raise RuntimeError(status.to_string())
        if len(buffers) != len(batch) or any(buffer is None for buffer in buffers):
            raise RuntimeError("Missing native interval group")
        return [_NativeGroupBuffer(buffer) for buffer in buffers]

    def native_read_intervals(self, mode: str, intervals, *, trusted=False) -> List[ReadOnlyBuffer]:
        """Require a native worker or trusted client READ. Never retry using ordinary Get."""
        self._check_native_mode(mode, trusted)
        groups = {}
        for index, (key, offset, size) in enumerate(intervals):
            if (not isinstance(key, str) or type(offset) is not int or type(size) is not int
                    or offset < 0 or size <= 0 or index >= 10000):
                raise ValueError("Invalid native read interval or batch size")
            groups.setdefault(key, []).append((offset, size, index))
        if not groups:
            return _PackedIntervalBuffers()
        return _read_packed_intervals(self._client, groups, mode)

    def supports_native_grants(self) -> bool:
        """Local ABI check. Use the same control protocol on both workers."""
        return all(callable(getattr(self._client, name, None)) for name in (
            "PrepareNativeReads", "ReleaseNativeGrants", "ReleaseNativeKeys"
        ))

    @staticmethod
    def _check_grant_name(grant_set):
        if not isinstance(grant_set, str) or not grant_set.isascii() or not 0 < len(grant_set) <= 128:
            raise ValueError("expected a grant set with 1 to 128 ASCII characters")

    @staticmethod
    def _grant_keys(keys):
        if isinstance(keys, (str, bytes)):
            raise TypeError("expected a sequence of object keys")
        unique = {}
        for key in keys:
            if not isinstance(key, str) or not key:
                raise ValueError("invalid grant key")
            unique[key] = None
        return list(unique)

    def prepare_native_reads(self, mode, grant_set, keys, *, trusted=False):
        """Bind without payloads. On failure release the same group before abort."""
        if mode not in ("worker", "client") or type(trusted) is not bool or trusted != (mode == "client"):
            raise ValueError("explicit trust is required only for direct client binding")
        self._check_grant_name(grant_set)
        if not self.supports_native_grants():
            raise RuntimeError("native grant bindings are unavailable")
        unique = self._grant_keys(keys)
        for start in range(0, len(unique), 10000):
            rc = self._client.PrepareNativeReads(mode, grant_set, unique[start:start + 10000])
            if rc.is_error():
                raise RuntimeError(rc.to_string())

    def release_native_grants(self, grant_set, keys=None):
        """After consumer drain, retire selected keys. None or an empty list retires the group."""
        self._check_grant_name(grant_set)
        if not self.supports_native_grants():
            raise RuntimeError("native grant bindings are unavailable")
        rc = self._client.ReleaseNativeGrants(grant_set, [] if keys is None else self._grant_keys(keys))
        if rc.is_error():
            raise RuntimeError(rc.to_string())

    def release_native_keys(self, keys):
        """Trim lazy keys. Older extensions only support session-wide release."""
        if not self.supports_native_grants():
            return
        unique = self._grant_keys(keys)
        for start in range(0, len(unique), 10000):
            rc = self._client.ReleaseNativeKeys(unique[start:start + 10000])
            if rc.is_error():
                raise RuntimeError(rc.to_string())

    def native_read_recovery_ticket(self, *, anchor_key: str = "") -> bytes:
        """Keep private and refresh after session rotation. An extent key reserves the session before BIND."""
        if not isinstance(anchor_key, str):
            raise TypeError("Expected an immutable anchor key")
        if anchor_key:
            match = _PACKED_MEMORY_KEY.fullmatch(anchor_key)
            if not match or int(match.group(1)) >= 1 << 64:
                raise ValueError("Expected a data2, data3 or data4 memory key")
        ticket = self._client.NativeReadRecoveryTicket(anchor_key)
        if not ticket:
            raise RuntimeError("No direct READ registration to recover")
        return ticket

    def recover_native_reads(self, ticket: bytes, *, dma_fenced: bool):
        """Release a disconnected direct session on the original worker after external device fencing.

        This affects every request on that session. A lost heartbeat or an expired timer is insufficient.
        Only use a trusted maintenance client in the same tenant with offline recovery explicitly enabled.
        """
        if dma_fenced is not True or not isinstance(ticket, bytes) or not ticket:
            raise ValueError("Expected an externally fenced native READ session and its private ticket")
        status = self._client.RecoverNativeReads(ticket)
        if status.is_error():
            raise RuntimeError(status.to_string())

    def native_read_stats(self):
        """Snapshot the cumulative device and transport counters for this endpoint."""
        return dict(self._client.NativeReadStats())

    def release_native_reads(self):
        """Drain and release the native read session. A later batch may reopen it."""
        status = self._client.ReleaseNativeReads()
        if status.is_error():
            raise RuntimeError(status.to_string())

    def supports_read_intervals(self) -> bool:
        """Check local binding support. All workers must also support partial transfers."""
        return self._interval_reads_enabled and callable(getattr(self._client, "ReadIntervals", None))

    def supports_packed_intervals(self) -> bool:
        """Check the binding and client route. The workers confirm v1 on each packed request."""
        return self.supports_read_intervals() and callable(getattr(self._client, "ReadPackedIntervals", None))

    def supports_exact_packed_intervals(self) -> bool:
        """Check local exact interval support. Each packed request still needs updated workers."""
        return self.supports_packed_intervals()

    @property
    def packed_intervals(self) -> bool:
        return getattr(self, "_packed_intervals", False)

    def set_packed_intervals(self, enabled: bool):
        """Select packed reads before sharing this client with readers. Disabled by default."""
        if type(enabled) is not bool:
            raise TypeError("Expected a boolean packed interval setting")
        if enabled and not self.supports_packed_intervals():
            raise RuntimeError("Packed reads require a compatible native client and local worker route")
        self._packed_intervals = enabled

    def read_intervals(self, intervals) -> List[ReadOnlyBuffer]:
        """Read exact (key, offset, size) byte ranges in order from immutable objects.

        By default repeated keys use independent calls. With set_packed_intervals(True),
        a batch containing a repeated key requires disjoint hs1 memory data2, data3 or data4
        intervals (256/key, 10000 total, 64 MiB). All-singleton batches use regular Get.
        Packed calls fail on unsupported workers and never retry via the legacy API.
        The result exposes native_calls, excluding internal retries and RPC splits.
        A missing object or truncated interval fails the whole operation.
        """
        if not self.supports_read_intervals():
            raise RuntimeError("Interval reads require a compatible native client and local worker route")
        packed = self.packed_intervals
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
            if any(len(group) > 1 for group in groups.values()):
                return _read_packed_intervals(self._client, groups)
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

    def get_read_only_buffers(self, keys: list = None) -> List[ReadOnlyBuffer]:
        """ Get the values of all given keys.

        Args:
            keys(list): The key list of string type.
        Returns:
            values(list): The value list of keys. If the key is not found, it will raise RuntimeError.

        Raises:
            RuntimeError: Raise a runtime error if fails to get the value of all keys.
            TypeError: Raise a type error if the input parameter is invalid.
        """
        args = [["keys", keys, list]]
        validator.check_args_types(args)
        status, buffer_array = self._client.GetReadOnlyBuffers(keys)  # returned value is bytes type
        if status.is_error():
            raise RuntimeError(status.to_string())

        buffer_list = []
        for buffer in buffer_array:
            buf = None
            if buffer is not None:
                buf = ReadOnlyBuffer(buffer)
            buffer_list.append(buf)

        return buffer_list

    def get(self, keys: list = None, convert_to_str: bool = False):
        """ Get the values of all given keys.

        Args:
            keys(list): The key list of string type.
            convert_to_str(bool): True: convert the return value to string, False: return bytes directly.
        Returns:
            values(list): The value list of keys. If the key is not found, it will raise RuntimeError.

        Raises:
            RuntimeError: Raise a runtime error if fails to get the value of all keys.
            TypeError: Raise a type error if the input parameter is invalid.
        """
        args = [["keys", keys, list]]
        validator.check_args_types(args)
        if keys is None:
            raise RuntimeError(r"The input of keys list should not be empty")
        status, values = self._client.Get(keys)  # returned value is bytes type
        if status.is_error():
            raise RuntimeError(status.to_string())
        if convert_to_str is False:
            return values
        ret_vals = []
        for val in values:
            ret_vals.append(val.decode() if val is not None else None)
        return ret_vals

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
