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
State cache client python interface Test.
"""
from __future__ import absolute_import
import os
import random
import json
import time
import unittest
from unittest.mock import Mock, patch
import pickle
import ctypes
import struct

from yr.datasystem.object_client import WriteMode, ObjectClient
from yr.datasystem.kv_client import KVClient, ExistenceOpt, ReadParam
from yr.datasystem.hisparse import CommitConflict, HiSparseStore
from yr.datasystem.util import Context
from yr.datasystem.lib import libds_client_py as ds

is_torch_exist = True
try:
    import torch
except ImportError:
    is_torch_exist = False

HEADER_FMT = "<I"
HEADER_SIZE = struct.calcsize(HEADER_FMT)
ENTRY_FMT = "<II"
ENTRY_SIZE = struct.calcsize(ENTRY_FMT)


def serialize(obj):
    buffers = []
    meta = pickle.dumps(obj, buffer_callback=buffers.append, protocol=pickle.HIGHEST_PROTOCOL)
    return [memoryview(meta), *[memoryview(b) for b in buffers]]


def deserialize(items):
    meta = items[0]
    buffers = [memoryview(b) for b in items[1:]]
    return pickle.loads(meta, buffers=buffers)


def calc_packed_size(items):
    return HEADER_SIZE + len(items) * ENTRY_SIZE + sum(len(bytes(item)) for item in items)


def pack_into(target, items):
    mv = memoryview(target)
    header_data = struct.pack(HEADER_FMT, len(items))
    mv[:len(header_data)] = header_data

    entry_offset = HEADER_SIZE
    payload_offset = HEADER_SIZE + len(items) * ENTRY_SIZE

    for item in items:
        entry_data = struct.pack(ENTRY_FMT, payload_offset, item.nbytes)

        mv[entry_offset:entry_offset + ENTRY_SIZE] = entry_data
        mv[payload_offset:payload_offset + item.nbytes] = item.cast('B')

        entry_offset += ENTRY_SIZE
        payload_offset += item.nbytes


def unpack_from(source):
    mv = memoryview(source)
    item_count = struct.unpack_from(HEADER_FMT, mv, 0)[0]
    offsets = []
    for i in range(item_count):
        offset, length = struct.unpack_from(ENTRY_FMT, mv, HEADER_SIZE + i * ENTRY_SIZE)
        offsets.append((offset, length))
    return [mv[offset:offset + length] for offset, length in offsets]


class TestReadIntervalBatches(unittest.TestCase):
    def setUp(self):
        self.client = KVClient.__new__(KVClient)
        self.client._interval_reads_enabled = True
        self.client._client = Mock()
        self.status = Mock()
        self.status.is_error.return_value = False

    @patch.dict(os.environ, DATASYSTEM_IMMUTABLE_GROUP_MODE="native")
    def test_immutable_group_status_binding_and_frozen_payload(self):
        self.client._endpoint = ("owner", 1234)
        submit = self.client._client.SetImmutableGroup
        submit.return_value = [self.status, self.status]
        raw = bytearray(b"abc")
        items = [("k", memoryview(raw).toreadonly()), ("j", memoryview(b"def"))]
        self.client.set_immutable_group(items)
        args = submit.call_args.args
        self.assertEqual(args[0], ["k", "j"])
        self.assertIsNot(args[1][0].obj, raw)
        self.assertEqual(args[2:], (WriteMode.NONE_L2_CACHE.value, "owner", 1234))
        self.client._set_immutable_values(items, group=True, frozen=True, durable=False)
        self.assertIs(submit.call_args.args[1][0].obj, raw)
        with self.assertRaises(ValueError):
            self.client._set_immutable_values([("k", memoryview(raw))], group=True, frozen=True, durable=False)
        for bad in ([], [items[0]] * 2, [("x", b"")], [(str(i), b"a") for i in range(257)]):
            with self.assertRaises(ValueError):
                self.client.set_immutable_group(bad)
        with self.assertRaises(ValueError):
            self.client.set_immutable_group(items, durable=True)
        self.assertEqual(submit.call_count, 2)
        submit.return_value = [self.status]
        with self.assertRaisesRegex(RuntimeError, "incomplete"):
            self.client.set_immutable_group(items)
        failure = Mock()
        failure.is_error.return_value = True
        submit.return_value = [self.status, failure]
        with self.assertRaisesRegex(RuntimeError, r"indices \[1\]"):
            self.client.set_immutable_group(items)
        self.client._endpoint = None
        self.assertFalse(self.client.supports_immutable_group)
        with self.assertRaises(NotImplementedError):
            self.client.set_immutable_group(items)

    def _nx_items(self):
        self.client._endpoint = ("owner", 1234)
        failure = Mock()
        failure.is_error.return_value = True
        failure.get_msg.return_value = (
            "Thread ID 1 Runtime error. The MSet with NX existence option is not supported in distributed master mode"
            "\nLine of code : 113\nFile         : worker_oc_service_multi_publish_impl.cpp\ntraceId      : test"
        )
        self.client._client.SetImmutableGroup.return_value = [failure] * 4
        self.client._client.SetImmutableBatch.return_value = [self.status] * 4
        return [(f"key{i}", bytes([i])) for i in range(4)]

    @patch.dict(os.environ, DATASYSTEM_IMMUTABLE_GROUP_MODE="auto", DATASYSTEM_IMMUTABLE_BATCH_WORKERS="1")
    def test_independent_nx_caches_precise_distributed_rejection(self):
        items = self._nx_items()
        native = self.client._client.SetImmutableGroup
        batch = self.client._client.SetImmutableBatch
        self.client.set_immutable_group(items)
        self.client.set_immutable_group(items)
        self.assertEqual(native.call_count, 1)
        self.assertEqual(batch.call_count, 2)
        self.assertEqual(native.call_args, batch.call_args)
        self.assertIs(native.call_args.args[1], batch.call_args_list[0].args[1])
        self.assertEqual(self.client.immutable_group_stats(), {
            "mode": "auto", "workers": 1, "effective": "batch",
            "group_calls": 1, "group_keys": 4, "batch_calls": 2, "batch_keys": 8, "rejections": 1,
        })

    @patch.dict(os.environ, DATASYSTEM_IMMUTABLE_GROUP_MODE="auto")
    def test_independent_nx_never_replays_ambiguous_or_mixed_outcome(self):
        items = self._nx_items()
        submit = self.client._client.SetImmutableGroup
        rejected = submit.return_value[0]
        uncertain = Mock()
        uncertain.is_error.return_value = True
        uncertain.get_msg.return_value = "timeout after send"
        for statuses in ([rejected] * 3, [self.status, rejected, rejected, rejected],
                         [rejected, uncertain, rejected, rejected], [uncertain] * 4):
            submit.return_value = statuses
            with self.assertRaises(RuntimeError):
                self.client.set_immutable_group(items)
        submit.side_effect = TimeoutError("reply lost")
        with self.assertRaises(TimeoutError):
            self.client.set_immutable_group(items)
        self.assertEqual(self.client.immutable_group_stats()["effective"], "native")
        self.client._client.SetImmutableBatch.assert_not_called()

    @patch.dict(os.environ, DATASYSTEM_IMMUTABLE_GROUP_MODE="native")
    def test_independent_nx_native_exposes_rejection(self):
        items = self._nx_items()
        with self.assertRaisesRegex(RuntimeError, "immutable batch failed"):
            self.client.set_immutable_group(items)
        self.client._client.SetImmutableBatch.assert_not_called()

    @patch.dict(os.environ, DATASYSTEM_IMMUTABLE_GROUP_MODE="batch", DATASYSTEM_IMMUTABLE_BATCH_WORKERS="2")
    def test_independent_nx_order_and_last_chunk_failure(self):
        from threading import Barrier

        items = self._nx_items()
        arrive = Barrier(2)
        failure = Mock()
        failure.is_error.return_value = True

        def part(keys, values, mode, host, port):
            self.assertEqual((mode, host, port), (WriteMode.NONE_L2_CACHE.value, "owner", 1234))
            self.assertEqual(len(keys), len(values))
            arrive.wait(5)
            return [failure if key == "key3" else self.status for key in keys]

        batch = self.client._client.SetImmutableBatch
        batch.side_effect = part
        with self.assertRaisesRegex(RuntimeError, r"indices \[3\]"):
            self.client.set_immutable_group(items)
        self.client._client.SetImmutableGroup.assert_not_called()
        self.assertEqual(self.client.immutable_group_stats()["batch_keys"], 4)
        batch.side_effect = lambda keys, *_: [self.status] * (1 if "key0" in keys else 3)
        with self.assertRaisesRegex(RuntimeError, "incomplete"):
            self.client.set_immutable_group(items)

    @patch.dict(os.environ, DATASYSTEM_IMMUTABLE_GROUP_MODE="batch", DATASYSTEM_IMMUTABLE_BATCH_WORKERS="2")
    def test_independent_nx_drains_frozen_buffers_before_failure(self):
        from threading import Event

        started, drained = Event(), Event()
        items = self._nx_items()

        def write(keys, values, *_):
            if "key0" in keys:
                started.set()
                raise TimeoutError
            self.assertTrue(started.wait(5))
            time.sleep(0.01)
            self.assertEqual(bytes(values[0]), bytes([2]))
            drained.set()
            return [self.status] * len(keys)

        self.client._client.SetImmutableBatch.side_effect = write
        data = [(key, memoryview(value)) for key, value in items]
        with self.assertRaises(TimeoutError):
            self.client._set_immutable_values(data, group=True, frozen=True, durable=False)
        self.assertTrue(drained.is_set())

    @patch.dict(os.environ, DATASYSTEM_IMMUTABLE_GROUP_MODE="batch")
    def test_independent_nx_requires_fresh_client_after_fork(self):
        items = self._nx_items()
        self.client.immutable_group_stats()
        with patch("os.getpid", return_value=-1):
            with self.assertRaisesRegex(RuntimeError, "after fork"):
                self.client.immutable_group_stats()
            with self.assertRaisesRegex(RuntimeError, "after fork"):
                self.client.set_immutable_group(items)
        self.client._client.SetImmutableBatch.assert_not_called()

    def test_independent_nx_policy_validation(self):
        items = self._nx_items()
        for mode, workers in (("bad", "1"), ("auto", "3"), ("batch", "0")):
            with patch.dict(os.environ, DATASYSTEM_IMMUTABLE_GROUP_MODE=mode,
                            DATASYSTEM_IMMUTABLE_BATCH_WORKERS=workers), self.assertRaises(ValueError):
                self.client.set_immutable_group(items)
        self.client._client.SetImmutableGroup.assert_not_called()
        self.client._client.SetImmutableBatch.assert_not_called()

    def test_batch_limit_and_duplicate_order(self):
        calls = []

        def read(batch):
            self.assertEqual(len(batch), len({key for key, _, _ in batch}))
            calls.append(len(batch))
            return self.status, [buffer] * len(batch)

        buffer = Mock()
        buffer.GetSize.return_value = 1
        self.client._client.ReadIntervals.side_effect = read
        items = [(str(i), 0, 1) for i in range(10001)] + [("0", 3, 1)]
        result = self.client.read_intervals(items)
        self.assertEqual(len(items), len(result))
        self.assertEqual(calls, [10000, 1, 1])
        self.assertEqual(result.native_calls, len(calls))
        self.assertEqual(self.client.read_intervals([]).native_calls, 0)

    def test_rejects_invalid_ranges_before_read(self):
        for bad in [("", 0, 1), ("a", -1, 1), ("a", 0, 0), ("a", True, 1), ("a", (1 << 64) - 1, 1)]:
            with self.assertRaises(ValueError):
                self.client.read_intervals([("a", 0, 1), bad])
        self.client._client.ReadIntervals.assert_not_called()

    def test_incomplete_and_old_binding(self):
        for response in ([], [None], [None, None]):
            self.client._client.ReadIntervals.return_value = self.status, response
            with self.assertRaises(RuntimeError):
                self.client.read_intervals([("a", 0, 1)])
        self.client._client = object()
        self.assertFalse(self.client.supports_read_intervals())
        with self.assertRaises(RuntimeError):
            self.client.read_intervals([("a", 0, 1)])

    @staticmethod
    def indexed_key(tag="a", size=16):
        return f"hs1.{'a' * 64}.m.data2.{tag * 64}.{size}.{'f' * 64}"

    @staticmethod
    def native_buffer(data):
        buffer = Mock(spec=ds.StateValueBuffer)
        buffer.ImmutableData.return_value = memoryview(data)
        buffer.GetSize.return_value = len(data)
        return buffer

    def test_worker_read_force_singletons_and_order(self):
        a, b = self.indexed_key(), self.indexed_key("b").replace(".data2.", ".data3.")
        native = self.client._client
        native.ReadWorkerIntervals.return_value = self.status, [self.native_buffer(b"ac"), self.native_buffer(b"z")]
        result = self.client.read_worker_intervals([(a, 2, 1), (b, 1, 1), (a, 0, 1)])
        self.assertEqual([bytes(v.immutable_data()) for v in result], [b"c", b"z", b"a"])
        self.assertIs(result.worker_read, True)
        native.ReadWorkerIntervals.assert_called_once_with([(a, 0, 1), (a, 2, 1), (b, 1, 1)])
        self.assertFalse(self.client.packed_intervals)
        native.ReleaseWorkerIntervals.return_value = self.status
        self.client.release_worker_intervals([a, b, a])
        native.ReleaseWorkerIntervals.assert_called_once_with([a, b])

    @staticmethod
    def direct_grant(key, i=0, rails=2):
        size = int(key.split(".")[-2])
        page = os.sysconf("SC_PAGE_SIZE")
        length = (size + page - 1) // page * page
        entries = []
        for index in range(rails):
            wire = struct.pack("!16sIIQQII", bytes([index + 1]) * 16, 123, index,
                               (i + 1) * length, length, 0x41, 91 + index)
            entries.append({"index": index, "jetty_id": 9, "jetty_token": 92 + index, "segment": wire})
        return {"key": key, "version": 7, "size": size, "owner": "remote:2333",
                "epoch": "aaaaaaaa-bbbb-cccc-dddd-ffffffffffff",
                "token": f"aaaaaaaa-bbbb-cccc-dddd-{i:012x}", "rails": entries}

    def test_direct_grants_order_and_retire_identity(self):
        native, session = self.client._client, "d" * 32
        a, b = self.indexed_key(), self.indexed_key("b", 8193).replace("data2", "data3")
        native.PrepareDirectReads.return_value = self.status, [self.direct_grant(a), self.direct_grant(b, 1)]
        grants = self.client.prepare_direct_reads([a, b], 2, session)
        native.PrepareDirectReads.assert_called_once_with([a, b], 2, session)
        self.assertEqual([entry["key"] for entry in grants], [a, b])
        self.assertEqual(grants[1]["size"], 8193)
        self.assertEqual(grants[0]["rails"][1]["uasid"], 123)
        self.assertEqual(grants[0]["rails"][1]["eid"], bytes([2]) * 16)
        self.assertEqual(len(grants[0]["rails"][0]["segment"]), 48)
        native.ReleaseDirectReads.return_value = self.status
        self.client.release_direct_reads([a, b], session, rails=2)
        native.ReleaseDirectReads.assert_called_once_with([a, b], 2, session)
        native.PrepareWorkerIntervals.assert_not_called()
        native.ReleaseWorkerIntervals.assert_not_called()

    def test_direct_grant_memory_source(self):
        native, key, session = self.client._client, self.indexed_key(), "c" * 32
        row = self.direct_grant(key)
        native.PrepareDirectReads.return_value = self.status, [row]
        self.assertFalse(self.client.prepare_direct_reads([key], 2, session)[0]["read_partition"])
        row.update(read_partition=True, preregistered=True)
        result = self.client.prepare_direct_reads([key], 2, session)[0]
        self.assertTrue(result["read_partition"] and result["preregistered"])
        for partition, prepared in [(False, True), (1, True), (True, "1")]:
            row.update(read_partition=partition, preregistered=prepared)
            with self.assertRaises(RuntimeError):
                self.client.prepare_direct_reads([key], 2, session)

    def test_direct_grants_validate_before_rpc(self):
        key, session = self.indexed_key(), "a" * 32
        for keys, count, identity in (([], 1, session), ([key, key], 1, session), (["manifest"], 1, session),
                                      ([self.indexed_key(size=2**64)], 1, session), ([key], True, session),
                                      ([key], 0, session), ([key], 5, session), ([key], 1, "A"*32), ([key], 1, "")):
            with self.assertRaises(ValueError):
                self.client.prepare_direct_reads(keys, count, identity)
            with self.assertRaises(ValueError):
                self.client.release_direct_reads(keys, identity, rails=count)
        self.client._client.PrepareDirectReads.assert_not_called()
        self.client._client.ReleaseDirectReads.assert_not_called()
        self.client._client.ReleaseDirectReads = None
        self.assertFalse(self.client.supports_direct_reads())
        with self.assertRaises(RuntimeError):
            self.client.prepare_direct_reads([key], 1, session)

    def test_direct_grants_reject_malformed_batch_and_unsafe_capabilities(self):
        native, key, session = self.client._client, self.indexed_key(), "b" * 32
        def reject(rows):
            native.PrepareDirectReads.return_value = self.status, rows
            with self.assertRaises(RuntimeError):
                self.client.prepare_direct_reads([key], 2, session)
        reject([])
        reject([self.direct_grant(key, rails=1)])
        for change in ({"version": 0}, {"key": "other"}, {"owner": ""}, {"epoch": "wrong"},
                       {"token": "wrong"}, {"size": 8}, {"size": True}, {"rails": []}):
            reject([dict(self.direct_grant(key), **change)])
        page = os.sysconf("SC_PAGE_SIZE")
        for change in ({"jetty_id": 0}, {"jetty_token": 0xACFE}, {"index": 1}, {"segment": bytes(47)}):
            grant = self.direct_grant(key)
            grant["rails"][0].update(change)
            reject([grant])
        for slot, value in [(0, bytes(16)), (3, 1), (4, page * 2), (5, 0xc1), (6, 0xACFE), (6, 0)]:
            grant = self.direct_grant(key)
            port = grant["rails"][0]
            fields = list(struct.unpack("!16sIIQQII", port["segment"]))
            fields[slot] = value
            port["segment"] = struct.pack("!16sIIQQII", *fields)
            reject([grant])
        grant = self.direct_grant(key)
        grant["rails"][1]["segment"] = grant["rails"][0]["segment"]
        reject([grant])
        grant = self.direct_grant(key)
        second = grant["rails"][1]
        fields = list(struct.unpack("!16sIIQQII", second["segment"]))
        fields[3] += page
        second["segment"] = struct.pack("!16sIIQQII", *fields)
        reject([grant])
        native.ReadPackedIntervals.assert_not_called()
        native.ReleaseDirectReads.assert_not_called()

    def test_direct_grants_disallow_duplicate_tokens_and_mixed_epochs(self):
        a, b = self.indexed_key(), self.indexed_key("b")
        one, two = self.direct_grant(a), self.direct_grant(b, 1)
        for changed in (dict(two, token=one["token"]), dict(two, epoch=two["token"])):
            self.client._client.PrepareDirectReads.return_value = self.status, [one, changed]
            with self.assertRaises(RuntimeError):
                self.client.prepare_direct_reads([a, b], 2, "d"*32)

    def test_direct_retire_can_replay_after_partial_failure(self):
        keys = [self.indexed_key(size=i + 1) for i in range(1025)]
        native, session = self.client._client, "e" * 32
        failed = Mock()
        failed.is_error.return_value = True
        first = [self.direct_grant(k, i, 1) for i, k in enumerate(keys[:1024])]
        native.PrepareDirectReads.side_effect = [(self.status, first), (failed, [])]
        with self.assertRaises(RuntimeError):
            self.client.prepare_direct_reads(keys, 1, session)
        self.assertEqual(native.PrepareDirectReads.call_count, 2)
        native.ReleaseDirectReads.assert_not_called()
        native.ReleaseDirectReads.side_effect = [self.status, failed, self.status, self.status]
        with self.assertRaises(RuntimeError):
            self.client.release_direct_reads(keys, session)
        self.client.release_direct_reads(keys, session)
        calls = native.ReleaseDirectReads.call_args_list
        self.assertEqual([c[0] for c in calls], [(keys[:1024], 1, session), (keys[1024:], 1, session)] * 2)

    def test_worker_prepare_without_payload(self):
        native = self.client._client
        native.PrepareWorkerIntervals.return_value = self.status
        key = self.indexed_key()
        self.client.prepare_worker_intervals([key, key])
        native.PrepareWorkerIntervals.assert_called_once_with([key])
        native.ReadWorkerIntervals.assert_not_called()
        native.ReleaseWorkerIntervals.assert_not_called()
        native.PrepareWorkerIntervals = None
        with self.assertRaises(RuntimeError):
            self.client.prepare_worker_intervals([key])

    def test_worker_read_no_fallback(self):
        native = self.client._client
        self.status.is_error.return_value = True
        native.ReadWorkerIntervals.return_value = self.status, []
        native.ReleaseWorkerIntervals.return_value = self.status
        with self.assertRaises(RuntimeError):
            self.client.read_worker_intervals([(self.indexed_key(), 0, 1)])
        with self.assertRaises(RuntimeError):
            self.client.release_worker_intervals([self.indexed_key()])
        native.ReadPackedIntervals.assert_not_called()
        native.ReadIntervals.assert_not_called()

    def test_worker_read_local_checks(self):
        with self.assertRaises(ValueError):
            self.client.release_worker_intervals(["manifest"])
        with self.assertRaises(ValueError):
            self.client.read_worker_intervals([(self.indexed_key(), 15, 2)])
        self.client._client.ReadWorkerIntervals.assert_not_called()
        self.client._client.ReleaseWorkerIntervals = None
        self.assertFalse(self.client.supports_worker_read())
        with self.assertRaises(RuntimeError):
            self.client.read_worker_intervals([(self.indexed_key(), 0, 1)])

    def test_packed_multiple_keys_mixed_shapes_and_owner_lifetime(self):
        self.assertFalse(self.client.packed_intervals)
        self.client.set_packed_intervals(True)
        a, b = self.indexed_key(), self.indexed_key("b")
        items = [(a, 0, 2), (a, 6, 1), (a, 14, 2), (b, 9, 3)]
        payload = bytearray(b"abgop")
        native = self.client._client.ReadPackedIntervals
        native.return_value = self.status, [self.native_buffer(payload), self.native_buffer(b"jkl")]
        result = self.client.read_intervals(iter(items))
        native.assert_called_once_with(items)
        self.client._client.ReadIntervals.assert_not_called()
        self.assertEqual(result.native_calls, 1)
        self.assertEqual([bytes(part.immutable_data()) for part in result], [b"ab", b"g", b"op", b"jkl"])
        self.assertEqual(bytes(result.compact_view(3, 1)), b"jkl")
        view = result.compact_view(0, 3)
        self.assertTrue(view.readonly)
        self.assertIs(view.obj, payload)
        for span in [(0, 1), (0, 4), (1, 3), (1, 2), (-1, 1), (0, 0), (0, 5), (True, 1)]:
            with self.assertRaises(ValueError):
                result.compact_view(*span)
        del result
        self.assertEqual(bytes(view), b"abgop")

    def test_packed_view_is_checked_by_the_sdk_before_exposing_a_lease(self):
        self.client.set_packed_intervals(True)
        store = HiSparseStore(self.client, 12, sparse_chunk_bytes=4, sparse_index_max_bps=0)
        payload = memoryview(b"abcdefghijklmnop")
        a, b = store._payload_ref("a", payload), store._payload_ref("b", payload)
        items = [(a, [(0, 1), (8, 1)]), (b, [(4, 1)])]
        native = self.client._client.ReadPackedIntervals
        compact = b"abcdijkl"
        native.return_value = self.status, [self.native_buffer(compact), self.native_buffer(b"efgh")]
        leases, stats = store.acquire_sparse_reads(items)
        with leases[0] as first, leases[1] as second:
            self.assertIs(first.view.obj, compact)
            self.assertEqual(bytes(second.view), b"efgh")
            self.assertEqual(store.window_used, 12)
            self.assertEqual((stats["native_calls"], stats["sparse_copy_bytes"]), (1, 0))
        self.assertEqual(store.window_used, 0)
        native.return_value = self.status, [self.native_buffer(b"ijklabcd"), self.native_buffer(b"efgh")]
        with self.assertRaisesRegex(ValueError, "checksum"):
            store.acquire_sparse_reads(items)
        self.assertEqual(store.window_used, 0)

    def test_packed_restores_interleaved_input_without_claiming_an_unordered_view(self):
        self.client.set_packed_intervals(True)
        a, b = self.indexed_key(), self.indexed_key("b")
        items = [(a, 7, 1), (b, 0, 2), (a, 0, 2), (b, 12, 1)]
        native = self.client._client.ReadPackedIntervals
        native.return_value = self.status, [self.native_buffer(b"abh"), self.native_buffer(b"ABM")]
        result = self.client.read_intervals(items)
        native.assert_called_once_with([items[2], items[0], items[1], items[3]])
        self.assertEqual([bytes(part.immutable_data()) for part in result], [b"h", b"AB", b"ab", b"M"])
        with self.assertRaises(ValueError):
            result.compact_view(0, 2)

    def test_exact_packed_mixed_groups_reject_old_workers_without_retry(self):
        self.assertTrue(self.client.supports_exact_packed_intervals())
        self.client.set_packed_intervals(True)
        a = self.indexed_key().replace(".m.data2.", ".m.data3.")
        b = self.indexed_key("b")
        items = [(a, 1, 1), (a, 13, 3), (b, 0, 1)]
        native = self.client._client.ReadPackedIntervals
        native.return_value = self.status, [self.native_buffer(b"bnop"), self.native_buffer(b"z")]
        result = self.client.read_intervals(items)
        native.assert_called_once_with(items)
        self.assertEqual(bytes(result.compact_view(0, 2)), b"bnop")
        self.assertTrue(result.compact_view(0, 2).readonly)
        self.assertEqual(bytes(result.compact_view(2, 1)), b"z")
        for tag in (".p.data3.", ".m.data4.", ".m.data1."):
            bad = a.replace(".m.data3.", tag)
            with self.assertRaises(ValueError):
                self.client.read_intervals([(bad, 0, 1), (bad, 3, 2)])
        with self.assertRaises(ValueError):
            self.client.read_intervals([(a, 0, 1), (a, 15, 2)])
        native.assert_called_once_with(items)
        self.status.is_error.return_value = True
        self.status.to_string.return_value = "Invalid packed key or group size"
        with self.assertRaisesRegex(RuntimeError, "Invalid packed key"):
            self.client.read_intervals(items)
        self.assertEqual(native.call_count, 2)
        self.client._client.ReadIntervals.assert_not_called()

    def test_explicit_packed_singletons_are_scoped_and_never_retry_legacy(self):
        native = self.client._client
        self.client.set_packed_intervals(True)
        with patch.dict("os.environ", HISPARSE_PACKED_SINGLETONS="1"):
            store = HiSparseStore(self.client, 128, packed_intervals=True, integrity_mode="standard", profile=True)
        self.assertFalse(self.client.packed_singletons)
        self.assertTrue(store._reader.packed_singletons)
        key = "hs1." + "1" * 64 + ".m.data3." + "a" * 64 + ".128." + "b" * 64
        items = [(key, 7, 2)]
        native.ReadPackedIntervals.return_value = self.status, [self.native_buffer(b"ok")]
        result = store._reader.read_intervals(items)
        self.assertEqual(bytes(result.compact_view(0, 1)), b"ok")
        native.ReadPackedIntervals.assert_called_once_with(items)
        self.assertEqual(store._reader.read_intervals([]).native_calls, 0)
        self.status.is_error.return_value = True
        self.status.to_string.return_value = "worker missing interval acknowledgement"
        with self.assertRaises(RuntimeError):
            store._reader.read_intervals(items)
        with self.assertRaises(ValueError):
            store._reader.read_intervals([("ordinary", 0, 1)])
        with self.assertRaises(ValueError):
            self.client.set_packed_intervals(False, singletons=True)
        native.ReadIntervals.assert_not_called()

    def test_packed_requires_binding_but_preserves_ordinary_single_range_calls(self):
        native = self.client._client
        native.ReadPackedIntervals = None
        self.assertFalse(self.client.supports_packed_intervals())
        self.assertFalse(self.client.supports_exact_packed_intervals())
        with self.assertRaises(RuntimeError):
            self.client.set_packed_intervals(True)
        self.assertFalse(self.client.packed_intervals)
        with self.assertRaises(TypeError):
            self.client.set_packed_intervals(1)
        native.ReadPackedIntervals = Mock()
        self.client.set_packed_intervals(True)
        native.ReadIntervals.return_value = self.status, [self.native_buffer(b"Z")]
        result = self.client.read_intervals([("ordinary", 0, 1)])
        self.assertEqual(result.native_calls, 1)
        self.assertEqual(bytes(result.compact_view(0, 1)), b"Z")
        self.assertEqual(self.client.read_intervals(iter(())).native_calls, 0)
        self.client.set_packed_intervals(False)
        result = self.client.read_intervals([("ordinary", 0, 1), ("ordinary", 2, 1)])
        self.assertEqual(result.native_calls, 2)
        self.assertFalse(hasattr(result, "compact_view"))
        native.ReadPackedIntervals.assert_not_called()

    def test_singleton_batches_and_explicit_legacy_sessions_share_only_native_connection(self):
        native = self.client._client
        native.ReadIntervals.return_value = self.status, [self.native_buffer(b"xy"), self.native_buffer(b"Z")]
        self.client.set_packed_intervals(True)
        legacy = HiSparseStore(self.client, 16, packed_intervals=False)
        self.assertFalse(legacy.packed_intervals)
        self.assertTrue(self.client.packed_intervals)
        self.assertIs(legacy._reader._client, native)
        items = [("ordinary", 7, 2), ("another", 9, 1)]
        for reader in (self.client, legacy._reader):
            buffers = reader.read_intervals(iter(items))
            self.assertEqual([bytes(b.immutable_data()) for b in buffers], [b"xy", b"Z"])
            self.assertEqual(buffers.native_calls, 1)
            self.assertEqual(hasattr(buffers, "compact_view"), reader.packed_intervals)
            native.ReadIntervals.assert_called_with(items)
        self.assertEqual(native.ReadIntervals.call_count, 2)
        native.ReadPackedIntervals.assert_not_called()

    def test_packed_rejects_invalid_scope_overlap_limits_before_dispatch(self):
        self.client.set_packed_intervals(True)
        key = self.indexed_key()
        durable = key.replace(".m.", ".p.")
        wide = self.indexed_key(size=1 << 30)
        batches = [
            [(durable, 0, 1), (durable, 8, 1)],
            [(key, 0, 4), (key, 3, 4)],
            [(key, 0, 4), (key, 13, 4)],
            [(key, 0, 4), (key, 4, 4), ("ordinary", 0, 1)],
            [(wide, 0, 64 * 1024 * 1024), (wide, 64 * 1024 * 1024, 1)],
            [(wide, i, 1) for i in range(257)],
            [(self.indexed_key(size=512 + i), j, 1) for i in range(40) for j in range(251)],
        ]
        for items in batches:
            with self.assertRaises(ValueError):
                self.client.read_intervals(items)
        self.client._client.ReadIntervals.assert_not_called()
        self.client._client.ReadPackedIntervals.assert_not_called()

    def test_packed_fails_entire_batch_without_legacy_retry(self):
        self.client.set_packed_intervals(True)
        key = self.indexed_key()
        requests = [(key, 0, 2), (key, 9, 1), (self.indexed_key("b"), 0, 1)]
        native = self.client._client.ReadPackedIntervals
        a, b = self.native_buffer(b"abc"), self.native_buffer(b"d")
        for reply in [[], [a], [a, None], [a, a], [b, b], [a, b, b]]:
            native.return_value = self.status, reply
            with self.assertRaises(RuntimeError):
                self.client.read_intervals(requests)
        self.status.is_error.return_value = True
        self.status.to_string.return_value = "worker rejected v1"
        native.return_value = self.status, [a, b]
        with self.assertRaisesRegex(RuntimeError, "worker rejected v1"):
            self.client.read_intervals(requests)
        self.client._client.ReadIntervals.assert_not_called()


class TestKVClientMethods(unittest.TestCase):
    """
    Features: State cache client python interface test.
    """
    host = ""
    port = 0

    @staticmethod
    def random_str(slen=10):
        """
        Features: Generate a random string for test.
        """
        seed = "1234567890abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ!@#%^*()_+=-"
        sa = []
        for _ in range(slen):
            sa.append(random.choice(seed))
        return ''.join(sa)

    @classmethod
    def setUpClass(cls):
        root_dir = os.path.dirname(os.path.abspath('..'))
        worker_env_path = os.path.join(root_dir, 'output', 'datasystem', 'service', 'worker_config.json')
        with open(worker_env_path, "r") as f:
            config = json.load(f)

        work_address = config.get("worker_address", {})
        work_addr = work_address.get("value")
        cls.host, cls.port = work_addr.split(":")
        cls.port = int(cls.port)

    def test_read_intervals_exact_order_and_bounds(self):
        client = KVClient(self.host, self.port)
        client.init()
        self.assertTrue(client.supports_read_intervals())
        a, b = self.random_str(), self.random_str()
        try:
            client.set(a, b"abcdefgh")
            client.set(b, b"0123456789")
            values = client.read_intervals([(a, 6, 2), (b, 0, 3), (a, 1, 2), (b, 7, 3)])
            self.assertEqual(values.native_calls, 2)
            self.assertEqual([bytes(value.immutable_data()) for value in values], [b"gh", b"012", b"bc", b"789"])
            self.assertEqual(bytes(client.get_read_only_buffers([a])[0].immutable_data()), b"abcdefgh")
            for invalid in [[(a, 7, 2)], [(b, 10, 1)], [(a, 1, 2), (self.random_str(), 0, 1)]]:
                with self.assertRaises(RuntimeError):
                    client.read_intervals(invalid)
        finally:
            client.delete([a, b])

    def test_hisparse_shm_region(self):
        reader = KVClient(self.host, self.port)
        writer = KVClient(self.host, self.port, enable_cross_node_connection=False)
        reader.init()
        writer.init()
        store = HiSparseStore(reader, 1 << 20, owner_client=writer, namespace=self.random_str(),
                              integrity_mode="standard", sparse_chunk_bytes=0)
        request = store.private_request()
        payload = bytes(range(240)) * 156
        try:
            ref = request.put("history", payload)
            lease, sibling = store.acquire_scoped_reads([(request.store, ref)] * 2)
            with lease, sibling:
                base, size, offset, guard = lease.shm_region()
                self.assertEqual((base, size), (guard.base, guard.size))
                self.assertGreater(base, 0)
                self.assertGreaterEqual(offset, 0)
                self.assertLessEqual(offset + len(payload), size)
                self.assertEqual(ctypes.string_at(base + offset, len(payload)), payload)
                with self.assertRaises(ValueError):
                    lease.view.obj._ShmRegion(lease.view[1:])
                with self.assertRaises(ValueError):
                    lease.view.obj._ShmRegion(memoryview(payload))
                with self.assertRaises(ValueError):
                    lease.view.obj._ShmRegion(lease.view[::-1])
                with self.assertRaises(ValueError):
                    lease.view.obj._ShmRegion(lease.view.cast("B", shape=(156, 240)))
                with self.assertRaises(AttributeError):
                    guard.size = 0
                lease.release()
                self.assertEqual(store.window_used, len(payload))
                self.assertEqual(sibling.shm_region()[:3], (base, size, offset))
                self.assertEqual(bytes(sibling.view), payload)
            self.assertEqual((guard.base, guard.size), (base, size))
            with self.assertRaises(RuntimeError):
                lease.shm_region()
            self.assertEqual(store.window_used, 0)
        finally:
            request.close()

    def test_hisparse_exact_packed_memory(self):
        reader = KVClient(self.host, self.port)
        writer = KVClient(self.host, self.port, enable_cross_node_connection=False)
        reader.init()
        writer.init()
        opts = dict(owner_client=writer, namespace=self.random_str(), packed_intervals=True, sparse_chunk_bytes=0)
        store = HiSparseStore(reader, 1 << 20, integrity_mode="standard", profile=True, **opts)
        payload = bytes(range(256)) * 144
        pages = [payload, payload[::-1]]
        intervals = ((1, 5), (1795, 37), (len(payload) - 1, 1))
        try:
            refs = store.put_batch([("a", pages[0]), ("b", pages[1])])
            self.assertEqual(store.put("a", payload), refs[0])
            self.assertEqual(store.profile_snapshot()["write_confirm_bytes"], len(payload) * 3)
            self.assertTrue(all(".m.data3." in ref.key and not ref.chunk_digests for ref in refs))
            items = [(ref, intervals) for ref in refs]
            leases, stats = store.acquire_sparse_reads(items)
            try:
                self.assertEqual(stats["native_calls"], 1)
                self.assertEqual(stats["verified_bytes"], 0)
                self.assertEqual(stats["materialized_bytes"], 86)
                self.assertEqual(stats["exact_bytes"], 86)
                self.assertEqual(len(leases), len(pages))
                for lease, page in zip(leases, pages):
                    self.assertEqual(lease.ranges, intervals)
                    self.assertEqual(lease.view, b"".join(page[i:i + n] for i, n in intervals))
            finally:
                for lease in leases:
                    lease.release()
            self.assertEqual(store.window_used, 0)
            with patch.dict("os.environ", HISPARSE_PACKED_SINGLETONS="1"):
                single = HiSparseStore(reader, 1 << 20, integrity_mode="standard", profile=True, **opts)
            leases, stats = single.acquire_sparse_reads([(ref, ((7, 11),)) for ref in refs])
            try:
                self.assertEqual([bytes(lease.view) for lease in leases], [page[7:18] for page in pages])
                self.assertEqual(stats["native_calls"], 1)
                self.assertEqual(single.profile_snapshot()["read_packed_singleton_calls"], 1)
            finally:
                for lease in leases:
                    lease.release()
            self.assertEqual(single.window_used, 0)
            fragments = tuple((2 * i, 1) for i in range(259))
            leases, stats = store.acquire_sparse_reads([(refs[0], fragments)])
            with leases[0] as lease:
                self.assertEqual(lease.ranges, fragments)
                self.assertEqual(lease.view, payload[:518:2])
                self.assertEqual(stats["sparse_split_plans"], 1)
                self.assertEqual(stats["sparse_split_bytes"], 259)
                self.assertEqual(stats["exact_bytes"], 259)
                self.assertEqual(stats["native_calls"], 2)
            self.assertEqual(store.window_used, 0)
            for mode in ("sample", "strict"):
                checked = HiSparseStore(reader, 1 << 20, integrity_mode=mode, integrity_sample_bps=10000, **opts)
                leases, stats = checked.acquire_sparse_reads(items)
                try:
                    self.assertEqual(stats["verified_bytes"], 2 * len(payload))
                    self.assertEqual(stats["exact_bytes"], 0)
                    self.assertEqual(stats["sparse_sampled_pages"], 2 if mode == "sample" else 0)
                    self.assertEqual(len(leases), len(pages))
                    for lease, page in zip(leases, pages):
                        self.assertEqual(lease.view, page)
                finally:
                    for lease in leases:
                        lease.release()
                self.assertEqual(checked.window_used, 0)
            wrong = store._payload_ref("conflict", memoryview(payload))
            writer.set_immutable(wrong.key, pages[1])
            with self.assertRaises(CommitConflict):
                store.put("conflict", payload)
            self.assertIsNone(store.query_commit("conflict"))
        finally:
            store.purge_offline(["a", "b", "conflict"])

    def test_hisparse_fixed_owner_sealed_group(self):
        writer = KVClient(self.host, self.port, enable_cross_node_connection=False)
        writer.init()
        self.assertTrue(writer.supports_immutable_group)
        with patch.dict(os.environ, HISPARSE_SEAL_MULTI_PUBLISH="1", HISPARSE_PRIVATE_DATA_RECEIPT="1"):
            root = HiSparseStore(writer, 8192, namespace=self.random_str(), profile=True)
        a, b = root.private_request(), root.private_request()

        def seal(data):
            writes = [req.store.begin_sealed_write("x", memoryview(value)) for req, value in zip((a, b), data)]
            try:
                return a.store.commit_sealed_batch(writes)
            finally:
                for lease in writes:
                    lease.store.abort(lease)

        payloads = (b"a" * 4096, b"b" * 4096)
        try:
            distributed = os.getenv("HISPARSE_TEST_SEAL_GROUP", "distributed") == "distributed"
            mode = os.getenv("DATASYSTEM_IMMUTABLE_GROUP_MODE", "auto")
            if distributed and mode == "native":
                with self.assertRaisesRegex(RuntimeError, "NX existence option is not supported in distributed"):
                    seal(payloads)
                self.assertEqual(root.window_used, 0)
                self.assertIsNone(a.store.query_commit("x"))
                self.assertIsNone(b.store.query_commit("x"))
                self.assertEqual(writer.immutable_group_stats()["batch_calls"], 0)
                return
            refs = seal(payloads)
            self.assertEqual(seal(payloads), refs)
            self.assertEqual(root.profile_snapshot()["write_multi_publish_calls"], 4)
            stats = writer.immutable_group_stats()
            batch = distributed or mode == "batch"
            self.assertEqual(stats["rejections"], int(distributed and mode == "auto"))
            self.assertEqual(stats["effective"], "batch" if batch else "native")
            self.assertEqual(stats["batch_keys"], 8 if batch else 0)
            with self.assertRaises(CommitConflict):
                seal((payloads[0], b"changed"))
            for req, ref, payload in zip((a, b), refs, payloads):
                self.assertEqual(req.store.query_commit("x"), ref)
                with req.store.acquire_read(ref) as read:
                    self.assertEqual(bytes(read.view), payload)
        finally:
            a.close(batch_size=16)
            b.close(batch_size=16)

    def test_hisparse_fixed_owner_batch_and_private_receipts(self):
        movable_writer = KVClient(self.host, self.port, enable_cross_node_connection=True)
        with self.assertRaisesRegex(RuntimeError, "fixed worker"):
            movable_writer.set_immutable_batch([("must-stay-on-owner", b"1")])
        writer = KVClient(self.host, self.port, enable_cross_node_connection=False)
        writer.init()
        self.assertTrue(writer.supports_immutable_batch)
        for invalid in ([], [("k", b"a"), ("k", b"b")], [("k", b"")], [("k", b"x")] * 257):
            with self.assertRaises(ValueError):
                writer.set_immutable_batch(invalid)
        with patch.dict(os.environ, HISPARSE_NATIVE_NX_BATCH="1", HISPARSE_PRIVATE_DATA_RECEIPT="1"):
            store = HiSparseStore(writer, 8192, namespace=self.random_str(), profile=True)
        req = store.private_request()
        items = [(str(i), bytes([i]) * 1024) for i in range(8)]
        try:
            refs = req.put_batch(items)
            self.assertEqual(req.put_batch(items), refs)
            self.assertEqual(store.profile_snapshot()["write_native_batch_calls"], 4)
            with self.assertRaises(CommitConflict):
                req.put_batch([("0", b"different"), items[1]])
            for ref in refs:
                self.assertEqual(req.store.query_commit(ref.op_id), ref)
                with req.store.acquire_read(ref) as read:
                    self.assertEqual(bytes(read.view), items[int(ref.op_id)][1])
        finally:
            req.close(batch_size=64)

    def test_hisparse_group_handoff_adopts_original_private_sources(self):
        producer = KVClient(self.host, self.port, enable_cross_node_connection=False)
        decoder = KVClient(self.host, self.port, enable_cross_node_connection=False)
        producer.init()
        decoder.init()
        ns = self.random_str()
        p = HiSparseStore(producer, 8192, namespace=ns, profile=True)
        d = HiSparseStore(decoder, 8192, namespace=ns, profile=True)
        root = p.private_request()
        owners = {str(i): p.private_request() for i in range(8)}
        refs = {k: s.put("source", k.encode() * 4096) for k, s in owners.items()}
        p.seal_handoffs({k: (s, {"kv": refs[k]}, {}) for k, s in owners.items()}, parent_ticket="request")
        root.seal_handoff("request", {}, {"tickets": list(owners)})
        receiver = d.claim_handoff("request", "decoder")
        claims = d.claim_handoffs(receiver.metadata["tickets"], "decoder", parent_ticket="request")
        held = d.adopt_handoffs(claims.values())
        receiver.ack()
        p.finish_adopted_handoffs(owners)
        root.finish_handoff("request")
        try:
            self.assertEqual(p.profile_snapshot()["handoff_group_sets"], 2)
            self.assertEqual(d.profile_snapshot()["handoff_group_sets"], 2)
            for name, handle in held.items():
                self.assertEqual(handle.shards["kv"], refs[name])
                with handle.store.acquire_read(refs[name]) as lease:
                    self.assertEqual(bytes(lease.view), name.encode() * 4096)
        finally:
            d.release_adopted_handoffs(held.values())
        self.assertEqual(producer.query_object_sizes([r.key for r in refs.values()]), [0] * len(refs))
        p.purge_handoffs_offline([*owners, "request"])

    def test_hisparse_adopted_handoff_keeps_original_payload(self):
        producer = KVClient(self.host, self.port, enable_cross_node_connection=False)
        decoder = KVClient(self.host, self.port, enable_cross_node_connection=False)
        producer.init()
        decoder.init()
        ns = self.random_str()
        p = HiSparseStore(producer, 8192, namespace=ns)
        d = HiSparseStore(decoder, 8192, namespace=ns)
        source = p.private_request()
        data = b"KV" * 2048
        ref = source.put("private", data)
        source.seal_handoff("ticket", {"kv": ref}, {"valid": 4})
        held = d.claim_handoff("ticket", "decoder").adopt()
        try:
            source.finish_handoff("ticket")
            self.assertEqual(p.handoff_status("ticket"), "adopted")
            self.assertEqual(held.shards["kv"].key, ref.key)
            with held.store.acquire_read(ref) as lease:
                self.assertEqual(bytes(lease.view), data)
                with self.assertRaises(BufferError):
                    held.release()
        finally:
            held.release()
        self.assertEqual(p.handoff_status("ticket"), "released")
        self.assertEqual(producer.query_object_sizes([ref.key]), [0])
        p.purge_handoffs_offline(["ticket"])

    def test_hisparse_immutable_owner_and_nested_refs(self):
        reader = KVClient(self.host, self.port)
        movable_writer = KVClient(self.host, self.port, enable_cross_node_connection=True)
        with self.assertRaisesRegex(RuntimeError, "fixed worker"):
            movable_writer.set_immutable("must-stay-on-owner", b"1")
        writer = KVClient(self.host, self.port, enable_cross_node_connection=False)
        reader.init()
        writer.init()
        store = HiSparseStore(reader, 8192, owner_client=writer, namespace=self.random_str())
        probe_key = writer.generate_key()
        writer.set(probe_key, b"owner")
        try:
            (probe_size, owner_ids), = writer.get_object_locations([probe_key])
            self.assertEqual(probe_size, len(b"owner"))
            self.assertEqual(len(owner_ids), 1)
            self.assertTrue(owner_ids[0])
        finally:
            writer.delete([probe_key])
        payload = b"abcd" * 2048
        try:
            ref = store.put("layer", payload)
            self.assertEqual(store.put("layer", payload), ref)
            with self.assertRaises(CommitConflict):
                store.put("layer", b"other")
            store.publish_manifest("prefix", {"kv": ref}, op_id="publish")
            size, locations = store.locations([ref])[0]
            self.assertEqual(reader.query_object_sizes([ref.key, self.random_str()]), [len(payload), 0])
            self.assertEqual(size, len(payload))
            self.assertEqual(locations, owner_ids)
            for _ in range(2):
                with store.retain("prefix") as page, store.acquire_read(page["kv"]) as read:
                    self.assertEqual(read.view, payload)
            self.assertEqual(store.window_used, 0)
        finally:
            store.purge_offline(["publish", "layer"])

    def test_immutable_dotted_key_and_dependency_validation(self):
        owner = KVClient(self.host, self.port, enable_cross_node_connection=False)
        owner.init()
        prefix = self.random_str() + "."
        key = prefix.ljust(255, "a")
        try:
            owner.set_immutable(key, b"data")
            self.assertEqual(owner.get([key]), [b"data"])
            for invalid in ("ten$ant", "a/b", ".", "..", key + "b"):
                with self.subTest(invalid=invalid), self.assertRaises(RuntimeError):
                    owner.set_immutable(invalid, b"data")
            manifest = prefix + "manifest"
            for invalid in ("", "foreign$dependency", "invalid/path"):
                with self.subTest(dependency=invalid), self.assertRaises(RuntimeError):
                    owner.set_immutable(manifest, b"manifest", dependencies=[key, invalid])
            self.assertEqual(owner.query_object_sizes([manifest]), [0])
        finally:
            owner.delete([key])

    @unittest.skipUnless(is_torch_exist, "Run when dependency is exist")
    def test_mcreate_mset_zero_copy(self):
        Context.set_trace_id("test_mcreate_mset_zero_copy")
        client = KVClient(self.host, self.port)
        client.init()

        data = {
            "name": "sensor_1",
            "age": "12",
            "raw_data": torch.tensor([1, 2, 3], dtype=torch.int64),
            "weights": torch.tensor([0.5, 0.8], dtype=torch.float64)
        }

        items = serialize(data)
        packed_size = calc_packed_size(items)
        key = "zero_copy_test_key"

        buffers = client.mcreate([key], [packed_size], WriteMode.NONE_L2_CACHE, 60)
        self.assertEqual(len(buffers), 1)

        target_svb = buffers[0]
        write_view = target_svb.MutableData()
        pack_into(write_view, items)

        client.mset_buffer(buffers)

        retrieved_buffers = client.get_buffers([key], timeout_ms=500)
        self.assertEqual(len(retrieved_buffers), 1)

        read_view = retrieved_buffers[0]
        items_restored = unpack_from(read_view)
        restored_data = deserialize(items_restored)

        self.assertEqual(restored_data["name"], data["name"])
        self.assertTrue(torch.equal(restored_data["raw_data"], data["raw_data"]))
        self.assertTrue(torch.allclose(restored_data["weights"], data["weights"]))

        client.delete([key])

    def test_mcreate_mset_mget_basic(self):
        Context.set_trace_id("test_mcreate_mset_mget_basic")
        client = KVClient(self.host, self.port)
        client.init()

        keys = ["key1", "key2"]
        sizes = [100, 200]
        ttl_second = 1

        buffers = client.mcreate(keys, sizes, WriteMode.NONE_L2_CACHE, ttl_second)
        self.assertEqual(len(buffers), len(keys))

        self.assertEqual(buffers[0].GetSize(), 100)
        self.assertEqual(buffers[1].GetSize(), 200)

        client.mset_buffer(buffers)

        retrieved_buffers = client.get_buffers(keys, timeout_ms=500)
        self.assertEqual(len(retrieved_buffers), len(keys))

        self.assertEqual(retrieved_buffers[0].GetSize(), 100)
        self.assertEqual(retrieved_buffers[1].GetSize(), 200)

        # Test: Fail to get when times out
        time.sleep(1.1)
        with self.assertRaises(RuntimeError):
            client.get_buffers(keys, timeout_ms=0)

    def test_state_init_by_env(self):
        """
        Features: Success to init state client test.
        """
        Context.set_trace_id("test_state_init_by_env")
        os.environ['DATASYSTEM_HOST'] = self.host
        os.environ['DATASYSTEM_PORT'] = str(self.port)
        client = KVClient(host="", port=0, connect_timeout_ms=5000)
        client.init()

    def test_state_set_succeed(self):
        """
        Features: Success to set a data cache test.
        """
        Context.set_trace_id("test_state_set_succeed")
        key1 = self.random_str()
        val1 = self.random_str(20)
        client1 = KVClient(self.host, self.port)
        client1.init()
        param1 = WriteMode.NONE_L2_CACHE
        client1.set(key1, val1, param1)

        key2 = self.random_str()
        val2 = self.random_str(20)
        client2 = KVClient(self.host, self.port)
        client2.init()
        param2 = WriteMode.NONE_L2_CACHE
        client1.set(key2, val2, param2)

    @unittest.skip("redis server problem")
    def test_state_set_l2_cache_succeed(self):
        """
        Features: Success to set a data cache and async send to L2 cache test.
        """
        Context.set_trace_id("test_state_set_l2_cache_succeed")
        key1 = "key1"
        val1 = "value1"
        client1 = KVClient(self.host, self.port)
        client1.init()
        param1 = WriteMode.WRITE_THROUGH_L2_CACHE
        client1.set(key1, val1, param1)

        key2 = "key2"
        val2 = "value2"
        param2 = WriteMode.WRITE_BACK_L2_CACHE
        client1.set(key2, val2, param2)

    def test_state_set_ttl(self):
        """
        Features: Success to set a data cache test.
        """
        Context.set_trace_id("test_state_set_ttl")
        key1 = self.random_str()
        val1 = self.random_str(20)
        client1 = KVClient(self.host, self.port)
        client1.init()
        param1 = WriteMode.NONE_L2_CACHE
        ttl_second = 1
        client1.set(key1, val1, param1, ttl_second)

        key2 = self.random_str()
        val2 = self.random_str(20)
        client2 = KVClient(self.host, self.port)
        client2.init()
        param2 = WriteMode.NONE_L2_CACHE
        client1.set(key2, val2, param2, ttl_second)
        self.assertEqual(client1.get([key1, key2], True), [val1, val2])
        time.sleep(2)
        with self.assertRaises(RuntimeError):
            client1.get([key1, key2], True)

    def test_state_set_ttl_invalid_args(self):
        """
        Features: Success to set a data cache test.
        """
        Context.set_trace_id("test_state_set_ttl_invalid_args")
        key1 = self.random_str()
        val1 = self.random_str(20)
        client1 = KVClient(self.host, self.port)
        client1.init()
        param1 = WriteMode.NONE_L2_CACHE

        with self.assertRaises(TypeError):
            client1.set(key1, val1, param1, -1)
        with self.assertRaises(TypeError):
            client1.set(key1, val1, param1, 4294967296)

        ttl_second = 4294967295
        client1.set(key1, val1, param1, ttl_second)
        time.sleep(2)
        self.assertEqual(client1.get([key1], True), [val1])

    def test_state_set_failed(self):
        """
        Features: Fail to set a data cache test.
        """
        Context.set_trace_id("test_state_set_failed")
        key1 = ''
        val1 = self.random_str(20)
        key2 = self.random_str()
        val2 = ''
        client = KVClient(self.host, self.port)
        client.init()
        self.assertRaisesRegex(RuntimeError, "The objectKey should not be empty.", client.set, key1, val1)
        self.assertRaisesRegex(RuntimeError, "The dataSize value should be bigger than zero.", client.set, key2, val2)

    def test_state_get_read_only_buffers(self):
        """
        Features: Success to get read only buffers and then get memory view from the buffers.
        """
        key_list = [self.random_str(), self.random_str(), self.random_str()]
        val_list = [self.random_str(20), self.random_str(20), self.random_str(1_000_000)]
        client = KVClient(self.host, self.port)
        client.init()
        client.set(key_list[0], val_list[0])
        client.set(key_list[1], val_list[1])
        client.set(key_list[2], val_list[2])
        read_only_buffers = client.get_read_only_buffers(key_list, 0)
        views = [buffer.immutable_data() for buffer in read_only_buffers]
        for i, mem_view in enumerate(views):
            read_only_buffers[i].rlatch()
            self.assertEqual(val_list[i].encode(), mem_view.tobytes())
            read_only_buffers[i].unrlatch()

    def test_state_get_read_only_buffers_with_latch(self):
        """
        Features: Success to get read only buffers and then get memory view from the buffers with latch.
        """
        key_list = [self.random_str(), self.random_str(), self.random_str()]
        val_list = [self.random_str(20), self.random_str(20), self.random_str(1_000_000)]
        client = KVClient(self.host, self.port)
        client.init()
        client.set(key_list[0], val_list[0])
        client.set(key_list[1], val_list[1])
        client.set(key_list[2], val_list[2])
        read_only_buffers = client.get_read_only_buffers(key_list, 0)
        views = [buffer.immutable_data(with_latch=True) for buffer in read_only_buffers]
        for i, mem_view in enumerate(views):
            self.assertEqual(val_list[i].encode(), mem_view.tobytes())

    def test_state_get_read_only_buffers_latch_fail(self):
        """
        Features: Success to get read only buffers and then get memory view from the buffers with latch.
        Before that, object client get a buffer and wlatch.
        """
        key_list = [self.random_str(), self.random_str()]
        val_list = [self.random_str(20), self.random_str(1_000_000)]
        oc_client = ObjectClient(self.host, self.port)
        oc_client.init()
        client = KVClient(self.host, self.port)
        client.init()

        client.set(key_list[0], val_list[0])
        client.set(key_list[1], val_list[1])
        rw_buffers = oc_client.get([key_list[0], key_list[1]], timeout_ms=1000)

        # small element case.
        read_only_buffers = client.get_read_only_buffers(key_list, 0)
        mem_view = read_only_buffers[0].immutable_data(with_latch=True, timeout_sec=1)
        self.assertEqual(mem_view.tobytes(), val_list[0].encode())

        # big element case.
        rw_buffers[1].wlatch(timeout_sec=1)
        read_only_buffers = client.get_read_only_buffers(key_list, 0)
        is_runtime_error = False
        try:
            read_only_buffers[1].immutable_data(with_latch=True, timeout_sec=1)
        except RuntimeError:
            is_runtime_error = True
        self.assertTrue(is_runtime_error)
        rw_buffers[1].unwlatch()
        mem_view = read_only_buffers[1].immutable_data(with_latch=True, timeout_sec=1)
        self.assertEqual(mem_view.tobytes(), val_list[1].encode())

    def test_read(self):
        """
        Features: Test read.
        """
        Context.set_trace_id("test_read")
        client = KVClient(self.host, self.port)
        client.init()

        key_num = 3
        value_size = 100 * 1024
        append_value = "abcdefg"
        key_list = [self.random_str() for _ in range(key_num)]
        val_list = [self.random_str(value_size) + append_value for _ in range(key_num)]
        write_mode = WriteMode.NONE_L2_CACHE
        existence_opt = ExistenceOpt.NONE
        self.assertEqual(client.mset(key_list, val_list, write_mode, 0, existence_opt), [])

        read_param_list = []
        for i in range(key_num):
            read_param_list.append(ReadParam(key=key_list[i], offset=value_size, size=len(append_value)))
        buffers = client.read(read_param_list)
        self.assertEqual(len(buffers), key_num)
        for i in range(key_num):
            mem_view = buffers[i].immutable_data(with_latch=True, timeout_sec=1)
            bytes_data = mem_view.tobytes()
            result_str = bytes_data.decode('utf-8', errors='replace')
            self.assertEqual(result_str, append_value)

        self.assertEqual(client.delete(key_list), [])

    def test_state_get_succeed(self):
        """
        Features: Success to get a data cache test.
        """
        Context.set_trace_id("test_state_get_succeed")
        key_list = [self.random_str(), self.random_str(), self.random_str()]
        val_list = [self.random_str(20), self.random_str(20), self.random_str(20)]
        client = KVClient(self.host, self.port)
        client.init()
        client.set(key_list[0], val_list[0])
        client.set(key_list[1], val_list[1])
        client.set(key_list[2], val_list[2])
        self.assertEqual(client.get(key_list, True), val_list)

    def test_state_get_failed(self):
        """
        Features: Fail to get a data cache test.
        """
        Context.set_trace_id("test_state_get_failed")
        key1 = self.random_str()
        val1 = self.random_str()
        key2 = self.random_str()
        client = KVClient(self.host, self.port)
        client.init()
        client.set(key1, val1)
        self.assertEqual(client.get([key1], True), [val1])
        self.assertRaisesRegex(RuntimeError, "Cannot get objects from worker", client.get, [key2], False, 5)
        self.assertEqual(client.get([key1, key2], True), [val1, None])
        self.assertEqual(client.get([key1, key2], False), [val1.encode(), None])

    def test_state_del_succeed(self):
        """
        Features: Success to delete a data cache test.
        """
        Context.set_trace_id("test_state_del_succeed")
        key1 = self.random_str()
        key2 = self.random_str()
        key3 = self.random_str()
        key_list = [key1, key2, key3]
        client = KVClient(self.host, self.port)
        client.init()
        client.set(key1, '33')
        client.set(key2, '44')
        client.set(key3, '55')
        self.assertEqual(client.get(key_list, True), ['33', '44', '55'])
        self.assertEqual(client.delete(key_list), [])

    def test_state_del_failed(self):
        """
        Features: Fail to delete a data cache test.
        """
        Context.set_trace_id("test_state_del_failed")
        key = self.random_str()
        val = self.random_str(20)
        client = KVClient(self.host, self.port)
        client.init()
        client.set(key, val)
        self.assertEqual(client.get([key], True), [val])
        self.assertEqual(client.delete([key]), [])
        self.assertEqual(client.delete([key]), [])

    def test_set_value(self):
        """
        Features: Set value without key.
        """
        Context.set_trace_id("test_set_value")
        client = KVClient(self.host, self.port)
        client.init()
        val = "qqqqq"
        key = client.set_value(val)
        self.assertEqual(client.get([key], True), [val])

    def test_mset_values(self):
        """
        Feature: Test mset values.
        """
        Context.set_trace_id("test_m_set_value")
        client1 = KVClient(self.host, self.port)
        client2 = KVClient(self.host, self.port)
        client1.init()
        client2.init()

        key_num = 10
        key_list = [self.random_str(15) for _ in range(key_num)]
        val_list1 = [self.random_str(20) for _ in range(key_num)]
        write_mode = WriteMode.NONE_L2_CACHE
        existence_opt = ExistenceOpt.NONE
        self.assertEqual(client1.mset(key_list, val_list1, write_mode, 0, existence_opt), [])
        get_vals1 = client2.get(key_list, True)
        self.assertListEqual(val_list1, get_vals1)

        val_list2 = [self.random_str(20) for _ in range(key_num)]
        self.assertEqual(client1.mset(key_list, val_list2, write_mode, 0, existence_opt), [])
        get_vals2 = client2.get(key_list, True)
        self.assertListEqual(get_vals2, val_list2)

        self.assertEqual(client1.delete(key_list), [])

    def test_mset_nx_mode(self):
        """
        Feature: Test mset values by nx existence_opt.
        """
        Context.set_trace_id("test_m_set_value")
        client1 = KVClient(self.host, self.port)
        client1.init()

        key_num = 10
        key_list = [self.random_str(15) for _ in range(key_num)]
        val_list1 = [self.random_str(20) for _ in range(key_num)]
        write_mode = WriteMode.NONE_L2_CACHE
        existence_opt = ExistenceOpt.NX
        expected_msg = r"The MSet with NX existence option is not supported in distributed master mode"
        with self.assertRaisesRegex(RuntimeError, expected_msg):
            client1.mset(key_list, val_list1, write_mode, 0, existence_opt)

        self.assertEqual(client1.delete(key_list), [])

    def test_generate_key(self):
        """
        Features: Generate a unique key for SET.
        """
        Context.set_trace_id("test_generate_key")
        client = KVClient(self.host, self.port)
        client.init()
        generate_key_len = 36
        key = client.generate_key()
        self.assertEqual(len(key), generate_key_len)
        self.assertEqual(key.find(';'), -1)

    def test_set_evictable_value(self):
        """
        Features: Set evictable value.
        """
        Context.set_trace_id("test_set_evictable_value")
        key = self.random_str()
        val = self.random_str(20)
        client = KVClient(self.host, self.port)
        client.init()
        param = WriteMode.NONE_L2_CACHE_EVICT
        client.set(key, val, param)

    def test_exist(self):
        """
        Features: Check the existence of the given keys in the data system.
        """
        Context.set_trace_id("test_exist")
        client = KVClient(self.host, self.port)
        client.init()

        key1 = self.random_str()
        key2 = self.random_str()
        key3 = self.random_str()
        val = self.random_str(20)
        keys = [key1, key2, key3]

        self.assertEqual(client.exist(keys), [False, False, False])

        client.set(key1, val)
        self.assertEqual(client.exist(keys), [True, False, False])

        client.set(key3, val)
        self.assertEqual(client.exist(keys), [True, False, True])

        client.delete([key1])
        self.assertEqual(client.exist([key1]), [False])

        client.delete([key3])
        self.assertEqual(client.exist(keys), [False, False, False])

        with self.assertRaisesRegex(RuntimeError, r"Invalid parameter"):
            client.exist([])

        max_keys = 10000
        keys_exceed = [self.random_str() for _ in range(max_keys + 1)]
        with self.assertRaisesRegex(RuntimeError, r"The objectKeys size exceed 10000"):
            client.exist(keys_exceed)

    def test_expire(self):
        """
        Feature: Set expiration time for keys.
        """
        Context.set_trace_id("test_expire")
        key1 = self.random_str()
        val1 = self.random_str(20)
        client1 = KVClient(self.host, self.port)
        client1.init()
        param1 = WriteMode.NONE_L2_CACHE
        ttl_second = 100
        client1.set(key1, val1, param1, ttl_second)

        key2 = self.random_str()
        val2 = self.random_str(20)
        client2 = KVClient(self.host, self.port)
        client2.init()
        param2 = WriteMode.NONE_L2_CACHE
        client1.set(key2, val2, param2, ttl_second)
        self.assertEqual(client1.exist([key1, key2]), [True, True])
        new_ttl = 1
        failed_key = client1.expire([key2], new_ttl)
        self.assertEqual(failed_key, [])
        time.sleep(2)
        self.assertEqual(client1.exist([key1, key2]), [True, False])

    def test_health_check(self):
        """
        Feature: check health status of the datasystem worker.
        """
        Context.set_trace_id("test_health_check")
        
        client = KVClient(self.host, self.port)
        self.assertFalse(client.health_check().is_ok())
        client.init()
        self.assertTrue(client.health_check().is_ok())

    def test_set_write_back_l2_cache_evict(self):
        """
        Feature: Test set with WRITE_BACK_L2_CACHE_EVICT mode.
        """
        Context.set_trace_id("test_set_evict")
        key = self.random_str()
        val = self.random_str(20)
        client = KVClient(self.host, self.port)
        client.init()
        param = WriteMode.WRITE_BACK_L2_CACHE_EVICT
        client.set(key, val, param)
        self.assertEqual(client.get([key], True), [val])
        client.delete([key])

    def test_mset_write_back_l2_cache_evict(self):
        """
        Feature: Test mset with WRITE_BACK_L2_CACHE_EVICT mode.
        """
        Context.set_trace_id("test_mset_evict")
        key_num = 3
        key_list = [self.random_str(15) for _ in range(key_num)]
        val_list = [self.random_str(20) for _ in range(key_num)]
        client = KVClient(self.host, self.port)
        client.init()
        write_mode = WriteMode.WRITE_BACK_L2_CACHE_EVICT
        existence_opt = ExistenceOpt.NONE
        self.assertEqual(client.mset(key_list, val_list, write_mode, 0, existence_opt), [])
        get_vals = client.get(key_list, True)
        self.assertListEqual(val_list, get_vals)
        client.delete(key_list)

    def test_mcreate_mset_write_back_l2_cache_evict(self):
        """
        Feature: Test mcreate and mset_buffer with WRITE_BACK_L2_CACHE_EVICT mode.
        """
        Context.set_trace_id("test_mcreate_evict")
        client = KVClient(self.host, self.port)
        client.init()

        keys = ["key1", "key2"]
        sizes = [100, 200]
        ttl_second = 60

        buffers = client.mcreate(keys, sizes, WriteMode.WRITE_BACK_L2_CACHE_EVICT, ttl_second)
        self.assertEqual(len(buffers), len(keys))

        self.assertEqual(buffers[0].GetSize(), 100)
        self.assertEqual(buffers[1].GetSize(), 200)

        client.mset_buffer(buffers)

        retrieved_buffers = client.get_buffers(keys, timeout_ms=500)
        self.assertEqual(len(retrieved_buffers), len(keys))

        self.assertEqual(retrieved_buffers[0].GetSize(), 100)
        self.assertEqual(retrieved_buffers[1].GetSize(), 200)

        client.delete(keys)

    def test_set_value_with_write_back_l2_cache_evict(self):
        """
        Features: Set value without key with WRITE_BACK_L2_CACHE_EVICT mode.
        """
        Context.set_trace_id("test_set_value_evict")
        client = KVClient(self.host, self.port)
        client.init()
        
        val = "test_value_evict"
        # Test with WRITE_BACK_L2_CACHE_EVICT mode
        key = client.set_value(val, WriteMode.WRITE_BACK_L2_CACHE_EVICT)
        self.assertEqual(client.get([key], True), [val])
        
        # Clean up
        client.delete([key])
