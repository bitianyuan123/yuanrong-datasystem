# Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
# Licensed under the Apache License, Version 2.0.

import json
import multiprocessing
import tempfile
import threading
import unittest
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from pathlib import Path
from unittest.mock import Mock, patch

from yr.datasystem.hisparse import (
    CommitConflict,
    DeviceGatherDrainError,
    HiSparseStore,
    HostCacheDrainError,
    IncompletePublication,
    IncompleteRelease,
    ObjectRef,
    PrefixUnavailableError,
    PrivateAppendArena,
    ReadWindowFull,
)


class Buffer:
    def __init__(self, data):
        self.data = data

    def immutable_data(self):
        return memoryview(self.data)


class MemoryKV:
    def __init__(self):
        self.values = {}
        self.durable_keys = set()
        self.writes = []
        self.reads = []
        self.lock = threading.Lock()
        self.delay_reads = None
        self.fail_write = None
        self.fail_before_write = None
        self.fail_delete = None
        self.references = Counter()
        self.dependencies = {}

    def set_immutable(self, key, data, *, durable, dependencies=()):
        with self.lock:
            if self.fail_before_write and self.fail_before_write in key:
                self.fail_before_write = None
                raise TimeoutError(key)
            self.writes.append(key)
            self.values.setdefault(key, bytes(data))
            self.dependencies.setdefault(key, set(dependencies))
            if durable:
                self.durable_keys.add(key)
            if self.fail_write and self.fail_write in key:
                self.fail_write = None
                raise TimeoutError(key)

    def exist(self, keys):
        with self.lock:
            return [k in self.values for k in keys]

    def get(self, keys):
        with self.lock:
            return [self.values.get(k) for k in keys]

    def increase_refs(self, keys):
        with self.lock:
            self.references.update(keys)
        return []

    def decrease_refs(self, keys):
        with self.lock:
            self.references.subtract(keys)
        return []

    def query_object_sizes(self, keys):
        with self.lock:
            return [len(self.values.get(key, b"")) for key in keys]

    def get_object_locations(self, keys):
        with self.lock:
            return [(len(self.values[k]), ["owner"]) if k in self.values else (0, []) for k in keys]

    def get_read_only_buffers(self, keys):
        if self.delay_reads:
            started, resume = self.delay_reads
            started.set()
            if not resume.wait(5):
                raise TimeoutError("read did not resume")
        self.reads.extend(keys)
        return [Buffer(value) if value is not None else None for value in self.get(keys)]

    def delete(self, keys):
        with self.lock:
            for key in keys:
                if self.fail_delete and self.fail_delete in key:
                    self.fail_delete = None
                    return [key]
                self.values.pop(key, None)
            return []


class HostCacheProvider:
    def __init__(self, kv):
        self.kv = kv

    def register_host_cache(self, slab):
        self.slab = slab
        self.handle = Mock(fill=self.fill, close=Mock(return_value=None))
        return self.handle

    def fill(self, key, size, digest, offset):
        memoryview(self.slab)[offset:offset + size] = self.kv.values[key]
        return size


class NativeMemoryKV(MemoryKV):
    supports_immutable_batch = True

    def __init__(self):
        super().__init__()
        self.batches = []

    def set_immutable_batch(self, entries, *, durable):
        self.batches.append([key for key, _ in entries])
        for key, data in entries:
            self.set_immutable(key, data, durable=durable)


class GroupMemoryKV(NativeMemoryKV):
    supports_immutable_group = True

    def __init__(self):
        super().__init__()
        self.groups = []

    def set_immutable_group(self, entries, *, durable):
        self.groups.append([key for key, _ in entries])
        for key, data in entries:
            self.set_immutable(key, data, durable=durable)


class PrivateAppendTest(unittest.TestCase):
    def setUp(self):
        self.kv = GroupMemoryKV()
        with patch.dict("os.environ", HISPARSE_PRIVATE_DATA_RECEIPT="1", HISPARSE_SEAL_MULTI_PUBLISH="1"):
            self.root = HiSparseStore(self.kv, 32, integrity_mode="standard",
                                      expected_owner_id="owner", profile=True)
        self.req = self.root.private_request()
        self.store = self.req.store
        self.backing = bytearray(b"X" * 32)
        self.arena = PrivateAppendArena(memoryview(self.backing), slot_bytes=16)

    def tearDown(self):
        self.req.close(batch_size=16)
        self.arena.close()
        self.assertFalse(self.kv.values)
        self.assertEqual(self.store.window_used, 0)

    def test_exclusive_ranges_and_explicit_drain(self):
        other = self.root.private_request()
        first = self.arena.reserve(self.store._source_scope, 9)
        second = self.arena.reserve(other.store._source_scope, 16)
        self.assertEqual((first.offset, second.offset), (0, 16))
        self.assertEqual(self.backing, bytes(9) + b"X" * 7 + bytes(16))
        first.view[:] = b"123456789"
        with self.assertRaises(CommitConflict):
            self.arena.reserve(first.scope, 16)
        with self.assertRaises(BufferError):
            self.arena.reserve(self.root.private_request().store._source_scope, 8)
        with self.assertRaises(PermissionError):
            first.close(generation=second.generation, drained=True)
        with self.assertRaises(BufferError):
            first.close(generation=first.generation, drained=False)
        with self.assertRaises(BufferError):
            first.seal(self.store, [("x", 0, 3)], generation=first.generation)
        with self.assertRaises(BufferError):
            self.arena.close()
        self.assertEqual(self.arena.stats()["quarantined_bytes"], 9)
        self.assertEqual(self.arena.stats()["live_bytes"], 25)
        first.close(generation=first.generation, drained=True)
        with self.assertRaises(ValueError):
            _ = first.view[0]
        third = self.arena.reserve(first.scope, 16)
        self.assertEqual(third.offset, 0)
        self.assertEqual(third.view, bytes(16))
        self.assertNotEqual(third.generation, first.generation)
        first.close(generation=first.generation, drained=True)
        with self.assertRaises(PermissionError):
            third.close(generation=first.generation, drained=True)
        third.close(generation=third.generation, drained=True)
        second.close(generation=second.generation, drained=True)
        self.assertEqual(self.arena.stats()["peak_bytes"], 32)
        self.assertEqual(self.arena.stats()["live_leases"], 0)
        self.assertEqual(self.arena.stats()["releases"], 3)
        self.arena.close()
        with self.assertRaises(ValueError):
            self.arena.reserve(first.scope, 8)

    def test_only_contiguous_prefix_and_original_generation(self):
        lease = self.arena.reserve(self.store._source_scope, 9)
        generation = lease.generation
        lease.view[:] = b"123456789"
        with self.assertRaises(PermissionError):
            lease.seal(self.store, [("a", 0, 2)], generation=generation + 1)
        with self.assertRaises(PermissionError):
            lease.seal(self.root.private_request().store, [("a", 0, 2)], generation=generation)
        for rows in ([("a", 0, 10)], [("a", 0, 0)], [("a", 0, 1), ("b", 2, 1)], [("a", 0, 1), ("a", 1, 1)]):
            with self.assertRaises(ValueError):
                lease.seal(self.store, rows, generation=generation)
        refs = lease.seal(self.store, [("a", 0, 4), ("b", 4, 3)], generation=generation)
        self.assertEqual(self.kv.groups, [[ref.key for ref in refs]])
        for start in (0, 6, 8):
            with self.assertRaises(CommitConflict):
                lease.seal(self.store, [("c", start, 1)], generation=generation)
        refs.extend(lease.seal(self.store, [("c", 7, 2)], generation=generation))
        lease.close(generation=generation, drained=True)
        self.assertEqual(self.kv.get([r.key for r in refs]), [b"1234", b"567", b"89"])
        self.assertEqual(self.store.query_commits([r.op_id for r in refs]), refs)
        with self.assertRaises(ValueError):
            self.store.publish_manifest("page", {"kv": refs[0]}, op_id="publish")

    def test_seal_inflight_keeps_lease_and_owner_alive(self):
        lease = self.arena.reserve(self.store._source_scope, 8)
        begin, finish = threading.Event(), threading.Event()
        self.kv.delay_reads = begin, finish
        with ThreadPoolExecutor(1) as pool:
            pending = pool.submit(lease.seal, self.store, [("a", 0, 4)], generation=lease.generation)
            try:
                self.assertTrue(begin.wait(2))
                with self.assertRaises(BufferError):
                    self.req.close()
                with self.assertRaises(BufferError):
                    lease.close(generation=lease.generation, drained=True)
                with self.assertRaises(BufferError):
                    lease.seal(self.store, [("a", 0, 4)], generation=lease.generation)
                self.assertEqual(self.arena.stats()["live_leases"], 1)
            finally:
                finish.set()
            self.assertEqual(pending.result(timeout=2)[0].size, 4)
        lease.close(generation=lease.generation, drained=True)

    def test_lost_reply_and_partial_failure_remain_reclaimable(self):
        entries = [("p0", memoryview(b"page")), ("p1", memoryview(b"abcd"))]
        self.kv.fail_write = ".data3."
        with self.assertRaises(TimeoutError):
            self.store.commit_append_batch(entries)
        self.assertEqual(len(self.kv.values), 1)
        self.assertEqual(self.store.window_used, 0)
        with self.assertRaises(CommitConflict):
            self.store.commit_append_batch([("p1", memoryview(b"wrong"))])
        send = self.kv.set_immutable_group

        def lost(*args, **kwargs):
            send(*args, **kwargs)
            raise TimeoutError("reply lost")

        with patch.object(self.kv, "set_immutable_group", lost):
            refs = self.store.commit_append_batch(entries)
        self.assertEqual([self.kv.values[r.key] for r in refs], [b"page", b"abcd"])
        self.assertEqual(self.root.profile_snapshot()["append_reconciled_objects"], 2)
        self.kv.fail_write = ".data3."
        with self.assertRaises(TimeoutError):
            self.store.commit_append_batch([("p2", memoryview(b"e")), ("p3", memoryview(b"f"))])
        self.assertEqual(len(self.kv.values), 3)
        self.req.close(batch_size=2)
        self.assertFalse(self.kv.values)

    def test_explicit_denial_cannot_recover_an_old_receipt(self):
        entries = [("p0", memoryview(b"existing"))]
        self.store.commit_append_batch(entries)
        with patch.object(self.store, "commit_sealed_batch", side_effect=PermissionError), \
                patch.object(self.store, "query_commits", side_effect=AssertionError), \
                self.assertRaises(PermissionError):
            self.store.commit_append_batch(entries)
        self.assertEqual(self.store.window_used, 0)

    def test_quarantined_while_submitting_does_not_publish(self):
        lease = self.arena.reserve(self.store._source_scope, 9)
        original = self.kv.set_immutable

        def lost_completion(*args, **kwargs):
            original(*args, **kwargs)
            with self.assertRaises(BufferError):
                lease.close(generation=lease.generation, drained=False)

        with patch.object(self.kv, "set_immutable", lost_completion), self.assertRaises(BufferError):
            lease.seal(self.store, [("one", 0, 1)], generation=lease.generation)
        self.assertEqual(len(self.kv.values), 1)
        self.assertEqual(self.arena.stats()["quarantined_slots"], 1)
        lease.close(generation=lease.generation, drained=True)

    def test_receipt_order_and_post_reservation_mutation(self):
        original = self.store.commit_sealed_batch
        data = bytearray(b"payload")

        def mutate(leases, **kwargs):
            data[0] += 1
            return original(leases, **kwargs)

        def reorder(leases, **kwargs):
            return original(leases, **kwargs)[::-1]

        with patch.object(self.store, "commit_sealed_batch", mutate), self.assertRaises(CommitConflict):
            self.store.commit_append_batch([("first", memoryview(data).toreadonly())])
        self.assertFalse(self.kv.writes)
        with patch.object(self.store, "commit_sealed_batch", reorder), self.assertRaises(CommitConflict):
            self.store.commit_append_batch([("second", memoryview(b"a")), ("third", memoryview(b"b"))])
        self.assertEqual(self.store.window_used, 0)
        self.assertEqual(len(self.kv.values), 2)

    def test_bad_inputs_never_publish_or_leak_budget(self):
        for buf in (bytes(32), memoryview(self.backing)[::2], bytearray(35)):
            with self.assertRaises(ValueError):
                PrivateAppendArena(buf, slot_bytes=16)
        for scope, n in (("unauthorized", 3), (self.store._source_scope, True), (self.store._source_scope, 17)):
            with self.assertRaises(ValueError):
                self.arena.reserve(scope, n)
        data = memoryview(b"abc")
        for items in ([], [("x", data), ("x", data)], [("q", memoryview(bytearray(1)))]):
            with self.assertRaises(ValueError):
                self.store.commit_append_batch(items)
        with self.assertRaises(ReadWindowFull):
            self.store.commit_append_batch([("z", memoryview(bytes(30))), ("y", data)])
        self.assertEqual(self.store.window_used, 0)
        self.assertFalse(self.kv.writes)
        restored = self.root.private_request(self.req.secret)
        with self.assertRaises(ValueError):
            restored.store.commit_append_batch([("x", data)])
        restored.store.purge_offline([])


class BoundPrivateCommitTest(unittest.TestCase):
    def setUp(self):
        self.kv = GroupMemoryKV()
        with patch.dict("os.environ", HISPARSE_PRIVATE_DATA_RECEIPT="1", HISPARSE_SEAL_MULTI_PUBLISH="1"):
            self.root = HiSparseStore(self.kv, 1024, integrity_mode="standard",
                                      expected_owner_id="owner", profile=True)
        self.req = self.root.private_request()
        self.store = self.req.store

    def prepare(self, name, data=b"abc"):
        return self.store.begin_bound_write(name, memoryview(data).toreadonly())

    def test_bound_batch_has_no_intent_but_reads_back_every_byte(self):
        other = self.root.private_request()
        first = self.prepare("row")
        second = other.store.begin_bound_write("row", memoryview(b"defg"))
        expected = self.store.bound_ref(first.op_id)
        self.assertIsNone(self.store.query_commit(first.op_id))
        self.assertIsNone(self.store.bound_ref("row"))
        with self.assertRaises(ValueError):
            self.store.bound_ref(second.op_id)
        sample = {}
        with patch.object(self.kv, "exist", side_effect=AssertionError("unexpected metadata lookup")):
            a, b = self.store.commit_sealed_batch([first, second], profile_out=sample)
        self.assertEqual(a, expected)
        self.assertEqual(self.kv.groups, [[a.key, b.key]])
        self.assertEqual(self.kv.writes, [a.key, b.key])
        self.assertEqual(self.kv.reads, [a.key, b.key])
        for field in ("write_bound_bytes", "write_confirm_bytes"):
            self.assertEqual(sample[field], 7)
        for field in ("write_record_bytes", "write_batch_verify_calls", "write_intent_set_keys"):
            self.assertEqual(sample.get(field, 0), 0)
        self.assertEqual(self.store.commit(self.prepare("row")), a)
        self.assertEqual(self.root.window_used, 0)
        self.req.close(batch_size=2)
        self.assertEqual(other.store.query_commit(b.op_id), b)
        other.close()
        self.assertFalse(self.kv.values)

    def test_mixed_batch_reconciles_misses_duplicates_and_corruption(self):
        a = self.prepare("a")
        b = self.store.begin_sealed_write("b", memoryview(b"b"))
        first, second = self.store.commit_sealed_batch([a, b])
        self.assertEqual(len(self.kv.writes), 3)
        missing = self.prepare("absent")
        self.store.abort(missing)
        self.kv.reads.clear()
        self.assertEqual(self.store.query_commits([a.op_id, missing.op_id, "b", "absent", a.op_id]),
                         [first, None, second, None, first])
        self.assertEqual(self.kv.reads, [first.key, second.key])
        self.kv.values[first.key] = b"bad"
        with self.assertRaises(CommitConflict):
            self.store.query_commits([missing.op_id, a.op_id])
        retry = self.prepare("a")
        with self.assertRaises(CommitConflict):
            self.store.commit(retry)
        self.store.abort(retry)
        self.req.close(batch_size=16)
        self.assertFalse(self.kv.values)

    def test_rebinding_mutation_and_noncanonical_tokens_fail_closed(self):
        mutable = bytearray(b"abc")
        lease = self.prepare("row", mutable)
        mutable[0] = ord("X")
        with self.assertRaises(CommitConflict):
            self.store.commit(lease)
        self.assertFalse(self.kv.writes)
        self.store.abort(lease)
        with self.assertRaises(CommitConflict):
            self.prepare("row", b"new")
        with self.assertRaises(CommitConflict):
            self.req.put("row", b"abc")
        self.req.put("ordinary", b"123")
        with self.assertRaises(CommitConflict):
            self.prepare("ordinary")
        token = lease.op_id
        forged = self.store.begin_sealed_write("unrelated", memoryview(b"abc"))
        forged.op_id = token
        with self.assertRaises(CommitConflict):
            self.store.commit(forged)
        self.store.abort(forged)
        for bad in ("hbd1:", token + "0", token.replace(":3:", ":03:"),
                    token.replace(":3:", ":9223372036854775808:"), token.replace(":3:", ":0:")):
            with self.assertRaises(ValueError):
                self.store.bound_ref(bad)
        for action in (lambda: self.req.put(token, b"abc"), lambda: self.prepare(token),
                       lambda: self.store.begin_write(token, 3),
                       lambda: self.store.begin_sealed_write(token, memoryview(b"abc"))):
            with self.assertRaises(ValueError):
                action()
        self.req.close()
        self.assertFalse(self.kv.values)

    def test_requires_fresh_d1_standard_fixed_owner(self):
        with patch.dict("os.environ", HISPARSE_PRIVATE_DATA_RECEIPT="1"):
            stores = [HiSparseStore(self.kv, 16, integrity_mode="standard"),
                      HiSparseStore(self.kv, 16, integrity_mode="sample", expected_owner_id="owner"),
                      HiSparseStore(self.kv, 16, expected_owner_id="owner")]
        with patch.dict("os.environ", HISPARSE_PRIVATE_DATA_RECEIPT="0"):
            stores.append(HiSparseStore(self.kv, 16, integrity_mode="standard", expected_owner_id="owner"))
        for root in stores:
            with self.assertRaises(ValueError):
                root.private_request().store.begin_bound_write("row", memoryview(b"a"))
        with self.assertRaises(ValueError):
            self.store.begin_bound_write("row", memoryview(bytearray(3)))
        self.assertFalse(self.kv.writes)

    def test_lost_ack_reopens_by_actual_id_and_purges_offline(self):
        lease = self.prepare("row")
        self.kv.fail_write = ".data3."
        with self.assertRaises(TimeoutError):
            self.store.commit(lease)
        self.store.abort(lease)
        restored = self.root.private_request(self.req.secret)
        with self.assertRaises(ValueError):
            restored.store.begin_bound_write("row", memoryview(b"other"))
        self.assertEqual(restored.store.query_commit(lease.op_id), self.store.bound_ref(lease.op_id))
        restored.store.purge_offline([lease.op_id])
        self.assertIsNone(restored.store.query_commit(lease.op_id))
        self.assertFalse(self.kv.values)

    def test_adopt_bound_inventory_includes_unoffered_versions(self):
        ref = self.store.commit(self.prepare("row"))
        other = self.store.commit(self.prepare("other"))
        self.req.seal_handoff("room", {"kv": ref}, {})
        claim = self.root.claim_handoff("room", "decoder")
        held = claim.adopt()
        self.req.finish_handoff("room")
        with held.store.acquire_read(ref) as lease:
            self.assertEqual(bytes(lease.view), b"abc")
        with self.assertRaises(ValueError):
            held.store.acquire_read(other)
        held.release()
        self.assertEqual(self.kv.exist([ref.key, other.key]), [False, False])
        self.root.purge_handoffs_offline(["room"])
        self.assertFalse(self.kv.values)

    def test_handoff_validates_bound_shards_and_retains_cleanup_inventory(self):
        ref = self.store.commit(self.prepare("row"))
        unused = self.store.commit(self.prepare("other"))
        self.kv.values[ref.key] = b"bad"
        with self.assertRaises(CommitConflict):
            self.req.seal_handoff("ticket", {"kv": ref}, {})
        self.kv.values[ref.key] = b"abc"
        self.req.seal_handoff("ticket", {"kv": ref}, {})
        recovered = self.root.private_request(self.req.secret)
        claim = self.root.claim_handoff("ticket", "decoder")
        with claim.store.acquire_read(ref) as lease:
            self.assertEqual(bytes(lease.view), b"abc")
        claim.ack()
        recovered.finish_handoff("ticket")
        self.assertNotIn(ref.key, self.kv.values)
        self.assertNotIn(unused.key, self.kv.values)

    def test_discard_batch_refuses_active_mismatch_and_missing_credential(self):
        a = self.store.commit(self.prepare("a"))
        b = self.req.put("b", b"123")
        with self.store.acquire_read(b):
            with self.assertRaises(BufferError):
                self.req.discard_batch([a, b])
        with self.assertRaises(ValueError):
            self.req.discard_batch([a] * 501)
        with self.assertRaises(ValueError):
            self.root.private_request().discard_batch([a])
        wrong = self.store._payload_ref(a.op_id, memoryview(b"xyz"))
        with self.assertRaises(CommitConflict):
            self.req.discard_batch([b, wrong])
        forged = self.store.bound_ref(a.op_id.rsplit(":", 1)[0] + ":" + wrong.digest)
        with self.assertRaises(CommitConflict):
            self.req.discard_batch([forged])
        intent = self.store._key("intent", "b")
        record = self.kv.values.pop(intent)
        with self.assertRaises(CommitConflict):
            self.req.discard_batch([a, b])
        self.assertIn(a.key, self.kv.values)
        self.assertIn(b.key, self.kv.values)
        self.kv.values[intent] = record
        self.req.discard_batch([a, b, b])
        self.req.discard_batch([a, b])
        with self.assertRaises(CommitConflict):
            self.prepare("a")
        with self.assertRaises(CommitConflict):
            self.prepare("a", b"different")
        self.assertFalse(self.kv.values)

    def test_partial_retirement_pins_identical_retry_through_failed_intent_cleanup(self):
        a, b = self.req.put_batch([("a", b"abc"), ("b", b"xyz")])
        self.kv.fail_delete = b.key
        with self.assertRaises(RuntimeError):
            self.req.discard_batch([a, b])
        with self.assertRaises(BufferError):
            self.store.acquire_reads([b])
        with self.assertRaises(BufferError):
            self.req.seal_handoff("ticket", {"kv": b}, {})
        with self.assertRaises(CommitConflict):
            self.req.discard_batch([self.store._payload_ref("a", memoryview(b"bad"))])
        self.kv.fail_delete = self.store._key("intent", "b")
        with self.assertRaises(RuntimeError):
            self.req.discard_batch([a, b])
        self.req.discard_batch([a, b])
        self.assertFalse(self.kv.values)
        self.assertEqual(self.root.profile_snapshot()["discard_batch_retries"], 4)

    def test_discard_rpc_does_not_block_unrelated_writes(self):
        ref = self.store.commit(self.prepare("a"))
        started, resume = threading.Event(), threading.Event()
        delete = self.kv.delete

        def slow(keys):
            started.set()
            if not resume.wait(3):
                raise TimeoutError("unrelated operations blocked")
            return delete(keys)

        with patch.object(self.kv, "delete", side_effect=slow) as rpc, ThreadPoolExecutor(1) as executor:
            future = executor.submit(self.req.discard_batch, [ref])
            try:
                self.assertTrue(started.wait(1))
                with self.assertRaises(BufferError):
                    self.store.acquire_read(ref)
                with self.assertRaises(BufferError):
                    self.store.acquire_cached_read_guard(ref)
                with self.assertRaises(BufferError):
                    self.req.close()
                other = self.store.commit(self.prepare("b"))
            finally:
                resume.set()
            future.result()
            rpc.assert_called_once_with([ref.key])
        self.assertEqual(self.store.query_commit(other.op_id), other)
        self.req.close()
        self.assertFalse(self.kv.values)


class SealedBatchTest(unittest.TestCase):
    def setUp(self):
        flags = patch.dict("os.environ", HISPARSE_SEAL_MULTI_PUBLISH="1", HISPARSE_NATIVE_NX_BATCH="0",
                           HISPARSE_PRIVATE_DATA_RECEIPT="0")
        flags.start()
        self.addCleanup(flags.stop)
        self.kv = GroupMemoryKV()

    def test_shared_op_id_distinct_scopes_and_exact_profiles(self):
        for receipt in ("0", "1"):
            for mode in ("strict", "standard"):
                with self.subTest(receipt=receipt, mode=mode):
                    self.kv.groups.clear()
                    with patch.dict("os.environ", HISPARSE_PRIVATE_DATA_RECEIPT=receipt):
                        root = HiSparseStore(self.kv, 12, profile=True, integrity_mode=mode,
                                             sparse_chunk_bytes=2 if mode == "strict" else 0)
                    a, b = root.private_request(), root.private_request()
                    self.assertEqual(a.store.sealed_batch_domain, b.store.sealed_batch_domain)
                    for req in (a, b):
                        self.assertEqual(req.store.scope_write_snapshot(), {})
                    x = a.store.begin_write("same", 6)
                    x.view[:] = b"abcdef"
                    y = b.store.begin_sealed_write("same", memoryview(b"1234"))
                    z = a.store.begin_sealed_write("other", memoryview(b"78"))
                    sample = {}
                    refs = a.store.commit_sealed_batch([x, y, z], profile_out=sample)
                    self.assertEqual(sample["write_intent_verify_calls"], 1)
                    self.assertEqual(sample["write_data_set_keys"], 3)
                    self.assertGreater(sample["write_owner_ns"], 0)
                    self.assertEqual(root.window_used, 0)
                    self.assertEqual(root.peak_window_bytes, 12)
                    self.assertEqual([r.size for r in refs], [6, 4, 2])
                    self.assertEqual([self.kv.values[r.key] for r in refs], [b"abcdef", b"1234", b"78"])
                    self.assertEqual([lease.store.commit(lease) for lease in (x, y, z)], refs)
                    stats = root.profile_snapshot()
                    phases = 3 - int(receipt)
                    self.assertEqual(stats["write_multi_publish_calls"], phases)
                    self.assertEqual(stats["write_batch_verify_calls"], phases - 1)
                    self.assertEqual([len(g) for g in self.kv.groups], [3] * phases)
                    self.assertEqual(stats.get("write_confirm_calls", 0), int(mode == "standard"))
                    self.assertEqual(stats.get("write_native_batch_calls", 0), 0)
                    sa, sb = a.store.scope_write_snapshot(), b.store.scope_write_snapshot()
                    for key, count in stats.items():
                        if key.startswith("write_"):
                            self.assertEqual(sa[key] + sb[key], count, key)
                    self.assertEqual([sa["write_data_set_keys"], sb["write_data_set_keys"]], [2, 1])
                    if mode == "standard":
                        self.assertEqual([sa["write_confirm_bytes"], sb["write_confirm_bytes"]], [8, 4])
                    a.close(batch_size=16)
                    self.assertEqual(b.store.query_commit("same"), refs[1])
                    self.assertEqual(self.kv.values[refs[1].key], b"1234")
                    b.close()
                    self.assertFalse(self.kv.values)

    def test_preflight_rejects_invalid_batches_and_missing_binding(self):
        root = HiSparseStore(NativeMemoryKV(), 1024)
        a, b = root.private_request(), root.private_request()
        other = HiSparseStore(root._writer, 10).private_request()
        durable = HiSparseStore(root._writer, 10, durable=True).private_request()
        self.assertIsNone(durable.store.sealed_batch_domain)
        alternate = root.private_request("dr1-" + "a" * 32)
        alias = root.private_request(a.secret)
        root._writer.writes.clear()
        x, y = a.store.begin_write("x", 1), b.store.begin_write("x", 1)
        closed = a.store.begin_write("aborted", 1)
        a.store.abort(closed)
        invalid = [scope.store.begin_write("x", 1) for scope in (other, durable, alternate, alias)]
        invalid.extend((root.begin_write("public", 1), closed, x))
        for candidate in invalid:
            with self.assertRaises(ValueError):
                a.store.commit_sealed_batch([x, candidate])
        extra = [a.store.begin_write(str(i), 1) for i in range(257)]
        for entries in ([], extra):
            with self.assertRaises(ValueError):
                a.store.commit_sealed_batch(entries)
        with self.assertRaises(NotImplementedError):
            a.store.commit_sealed_batch([x, y])
        self.assertFalse(root._writer.writes)
        for lease in invalid + extra + [y]:
            lease.store.abort(lease)
        self.assertEqual(root.window_used, 0)

    def test_unknown_completion_keeps_window_and_blocks_handoff_until_reconciled(self):
        for stage in (".intent.", ".data.", ".receipt."):
            with self.subTest(stage=stage):
                root = HiSparseStore(self.kv, 8, profile=True)
                a, b = root.private_request(), root.private_request()
                a.store.scope_write_snapshot()
                leases = [req.store.begin_sealed_write("x", memoryview(b"1234")) for req in (a, b)]
                self.kv.fail_write = stage
                with self.assertRaises(TimeoutError):
                    a.store.commit_sealed_batch(leases)
                self.assertEqual(root.profile_snapshot()["write_failed_groups"], 1)
                self.assertEqual(a.store.scope_write_snapshot(), {})
                self.assertEqual(root.window_used, 8)
                self.assertEqual(a.store.query_commit("x") is not None, stage == ".receipt.")
                self.assertIsNone(b.store.query_commit("x"))
                with self.assertRaises(BufferError):
                    b.seal_handoff("test", {}, {})
                with self.assertRaises(BufferError):
                    a.close()
                for lease in leases:
                    lease.store.abort(lease)
                self.assertEqual(root.window_used, 0)
                leases = [req.store.begin_sealed_write("x", memoryview(b"1234")) for req in (a, b)]
                refs = a.store.commit_sealed_batch(leases)
                self.assertEqual([req.store.query_commit("x") for req in (a, b)], refs)
                a.close()
                b.close()
                self.assertFalse(self.kv.values)

    def test_conflicting_intent_stops_group_before_data_without_changing_original(self):
        root = HiSparseStore(self.kv, 8)
        a, b = root.private_request(), root.private_request()
        previous = a.put("x", b"wxyz")
        leases = [req.store.begin_sealed_write("x", memoryview(b"1234")) for req in (a, b)]
        with self.assertRaises(CommitConflict):
            b.store.commit_sealed_batch(leases)
        self.assertEqual(len(self.kv.groups), 1)
        self.assertEqual(self.kv.values[previous.key], b"wxyz")
        for lease in leases:
            lease.store.abort(lease)
        a.close()
        b.close()
        self.assertFalse(self.kv.values)

    def test_nx_and_single_write_fallbacks_keep_batch_readback(self):
        for native in ("0", "1"):
            with patch.dict("os.environ", HISPARSE_NATIVE_NX_BATCH=native, HISPARSE_SEAL_MULTI_PUBLISH="0"):
                root = HiSparseStore(self.kv, 8, profile=True)
            a, b = root.private_request(), root.private_request()
            leases = [req.store.begin_sealed_write("x", memoryview(b"1234")) for req in (a, b)]
            with ThreadPoolExecutor(2) as pool:
                refs = b.store.commit_sealed_batch(leases, executor=pool)
            self.assertEqual([req.store.query_commit("x") for req in (a, b)], refs)
            self.assertFalse(self.kv.groups)
            stats = root.profile_snapshot()
            self.assertEqual(stats["write_batch_verify_calls"], 2)
            self.assertEqual(stats.get("write_native_batch_calls", 0), int(native) * 6)
            a.close()
            b.close()
            self.assertFalse(self.kv.values)


class ImmutablePublicationTest(unittest.TestCase):
    def setUp(self):
        enabled = patch.dict("os.environ", HISPARSE_PRIVATE_DATA_RECEIPT="1", HISPARSE_NATIVE_NX_BATCH="1")
        enabled.start()
        self.addCleanup(enabled.stop)
        self.kv = NativeMemoryKV()
        self.store = HiSparseStore(self.kv, 64, profile=True, expected_owner_id="owner")
        self.items = [(f"layer-{i}", bytes([i]) * 4) for i in range(8)]

    def test_write_stages_are_lazy_per_request_and_only_count_success(self):
        first, second = self.store.private_request(), self.store.private_request()
        first.put("before", b"x")
        self.assertEqual(first.store.scope_write_snapshot(), {})
        self.assertEqual(second.store.scope_write_snapshot(), {})
        first.put_batch(self.items)
        history = first.store.scope_write_snapshot()
        self.assertTrue(all(key.startswith("write_") for key in history))
        self.assertEqual(history["write_data_set_keys"], 8)
        self.assertEqual(history["write_batch_groups"], 1)
        self.assertEqual(second.store.scope_write_snapshot(), {})
        second.put("other", b"y")
        self.store.put("public", b"z")
        self.kv.fail_before_write = ".data."
        with self.assertRaises(TimeoutError):
            first.put("new", b"abcd")
        self.assertEqual(first.store.scope_write_snapshot(), history)
        self.assertEqual(self.store.profile_snapshot()["write_failed_groups"], 1)
        lease = first.store.begin_sealed_write("new", memoryview(b"abcd"))
        first.store.commit(lease)
        cumulative = first.store.scope_write_snapshot()
        self.assertEqual(cumulative["write_data_set_keys"] - history["write_data_set_keys"], 1)
        self.assertEqual(cumulative["write_data_receipts"], 9)
        self.assertEqual(second.store.scope_write_snapshot()["write_data_set_keys"], 1)
        self.assertEqual(self.store.profile_snapshot()["commits"], 12)
        first.close()
        self.assertEqual(first.store.scope_write_snapshot(), cumulative)
        second.close()

    def test_write_stages_disabled_without_store_profile(self):
        req = HiSparseStore(self.kv, 64).private_request()
        self.assertEqual(req.store.scope_write_snapshot(), {})
        req.put_batch(self.items)
        self.assertEqual(req.store.scope_write_snapshot(), {})
        req.close()

    def test_private_receipts_counts_and_placement(self):
        req = self.store.private_request()
        refs = req.put_batch(self.items)
        self.assertEqual(len(self.kv.values), 16)
        self.assertFalse(any(".receipt." in key for key in self.kv.values))
        self.assertEqual([len(entries) for entries in self.kv.batches], [8, 8])
        self.assertEqual([req.store.query_commit(op) for op, _ in self.items], refs)
        self.assertEqual(self.kv.reads, [])
        stats = self.store.profile_snapshot()
        self.assertEqual(stats["write_native_batch_calls"], 2)
        self.assertEqual(stats["write_intent_set_calls"], 1)
        self.assertEqual(stats["write_data_set_keys"], 8)
        self.assertEqual(stats["write_data_receipts"], 8)
        self.assertEqual(stats["write_intent_verify_calls"], 1)
        self.assertEqual(stats["write_batch_verify_calls"], 1)
        self.assertEqual(stats["write_queue_ns"], 0)
        for field in ("intent_set", "intent_verify", "data_set", "task", "metadata_prepare"):
            self.assertGreater(stats[f"write_{field}_ns"], 0)
        req.close(batch_size=64)
        self.assertFalse(self.kv.values)

    def test_public_and_durable_preserve_three_key_policy(self):
        public = self.store.put_batch(self.items)
        stats = self.store.profile_snapshot()
        self.assertEqual(stats["write_native_batch_calls"], 3)
        self.assertEqual(stats["write_receipt_set_keys"], 8)
        self.assertEqual(stats["write_receipt_verify_calls"], 1)
        self.assertEqual(self.store.query_commit(public[0].op_id), public[0])
        persistent = HiSparseStore(self.kv, 64, durable=True)
        durable = persistent.private_request()
        self.assertFalse(durable.secret.startswith("dr1-"))
        refs = durable.put_batch(self.items)
        self.assertEqual(len(self.kv.durable_keys), 24)
        self.assertEqual(durable.store.query_commit(refs[0].op_id), refs[0])
        with self.assertRaises(ValueError):
            persistent.private_request(self.store.private_request().secret)
        for secret in ("dr1-short", "dr2-" + "f" * 32):
            with self.assertRaises(ValueError):
                self.store.private_request(secret)

    def test_unknown_completion_before_and_after_data(self):
        for fault, marker, confirmed in (("fail_write", ".intent.", False),
                                         ("fail_before_write", ".data.", False),
                                         ("fail_write", ".data.", True)):
            with self.subTest(fault=fault, marker=marker):
                req = self.store.private_request()
                setattr(self.kv, fault, marker)
                with self.assertRaises(TimeoutError):
                    req.put("row", b"abcd")
                self.assertEqual(self.store.window_used, 0)
                receipt = req.store.query_commit("row")
                self.assertEqual(receipt is not None, confirmed)
                with self.assertRaises(CommitConflict):
                    req.put("row", b"xyz")
                with patch.dict("os.environ", HISPARSE_PRIVATE_DATA_RECEIPT="0"):
                    resumed = HiSparseStore(self.kv, 64).private_request(req.secret)
                self.assertEqual(resumed.store.query_commit("row"), receipt)
                ref = resumed.put("row", b"abcd")
                self.assertEqual(resumed.store.query_commit("row"), ref)
                resumed.store.purge_offline(["row"])
                self.assertFalse(self.kv.values)

    def test_lost_or_invalid_payload_cannot_be_sealed(self):
        req = self.store.private_request()
        ref = req.put("tail", b"123")
        data = self.kv.values.pop(ref.key)
        self.assertIsNone(req.store.query_commit("tail"))
        with self.assertRaisesRegex(ValueError, "unconfirmed"):
            req.seal_handoff("ticket", {"tail": ref}, {})
        self.kv.values[ref.key] = b"bad-size"
        with self.assertRaises(CommitConflict):
            req.store.query_commit("tail")
        with self.assertRaises(CommitConflict):
            req.seal_handoff("ticket", {"tail": ref}, {})
        self.kv.values[ref.key] = data
        with patch.object(self.kv, "get_object_locations", return_value=[]):
            with self.assertRaisesRegex(RuntimeError, "incomplete location"):
                req.store.query_commit("tail")
        with patch.object(self.kv, "get_object_locations", return_value=[(3, [])]):
            self.assertIsNone(req.store.query_commit("tail"))
        with patch.object(self.kv, "get_object_locations", return_value=[(3, ["migrated"])]):
            with self.assertRaisesRegex(RuntimeError, "fixed owner"):
                req.store.query_commit("tail")
        intent = req.store._key("intent", "tail")
        other = req.put("other", b"x")
        self.kv.values[intent] = self.kv.values[req.store._key("intent", other.op_id)]
        with self.assertRaises(CommitConflict):
            req.store.query_commit("tail")
        with self.assertRaisesRegex(ValueError, "unconfirmed"):
            req.seal_handoff("ticket", {"tail": ref}, {})

    def test_handoff_across_settings_and_restart(self):
        for flag in ("1", "0"):
            with patch.dict("os.environ", HISPARSE_PRIVATE_DATA_RECEIPT=flag):
                src = HiSparseStore(self.kv, 64).private_request()
                refs = src.put_batch(self.items)
                src.seal_handoff("ticket" + flag, {"tail": refs[1]}, {"rows": 4})
            with patch.dict("os.environ", HISPARSE_PRIVATE_DATA_RECEIPT=str(1 - int(flag))):
                receiver = HiSparseStore(self.kv, 64)
                resumed = receiver.private_request(src.secret)
            self.assertEqual(resumed.store.query_commit(refs[1].op_id), refs[1])
            claim = receiver.claim_handoff("ticket" + flag, "worker")
            with claim.store.acquire_read(refs[1]) as lease:
                self.assertEqual(bytes(lease.view), self.items[1][1])
                with self.assertRaises(BufferError):
                    claim.ack()
            with self.assertRaises(ValueError):
                claim.store.acquire_read(refs[0])
            claim.ack()
            self.kv.fail_delete = refs[1].key
            with self.assertRaises(RuntimeError):
                resumed.finish_handoff("ticket" + flag)
            resumed.finish_handoff("ticket" + flag)
            receiver.purge_handoffs_offline(["ticket" + flag])
            self.assertFalse(self.kv.values)

    def test_claim_rejects_changed_scope_or_offer_before_acquiring_gate(self):
        src = self.store.private_request()
        ref = src.put("page", b"data")
        src.seal_handoff("ticket", {"page": ref}, {})
        offer_key = self.store._key("handoff-offer", "ticket")
        original = self.kv.values[offer_key]
        for change, error in (({"source": src.store._source_scope + ".bad"}, ValueError),
                              ({"metadata": {"rows": 99}}, CommitConflict)):
            self.kv.values[offer_key] = json.dumps(dict(json.loads(original), **change)).encode()
            with self.assertRaises(error):
                self.store.claim_handoff("ticket", "worker")
            self.assertNotIn(self.store._key("handoff-gate", "ticket"), self.kv.values)
        self.kv.values[offer_key] = original
        self.store.claim_handoff("ticket", "worker").ack()
        src.finish_handoff("ticket")
        self.store.purge_handoffs_offline(["ticket"])
        self.assertFalse(self.kv.values)

    def test_native_partial_failure_and_retry_drains_before_close(self):
        req = self.store.private_request()
        self.kv.fail_write = ".data."
        with ThreadPoolExecutor(2) as pool:
            with self.assertRaises(TimeoutError):
                req.put_batch(self.items, executor=pool)
            self.assertEqual(self.store.window_used, 0)
            stats = self.store.profile_snapshot()
            self.assertEqual(stats["write_failed_groups"], 1)
            self.assertGreater(stats["write_queue_ns"], 0)
            self.assertEqual(stats["write_native_batch_calls"], 4)
            self.assertNotIn("write_native_fallback_groups", stats)
            self.assertLess(len(self.kv.values), 16)
            refs = req.put_batch(self.items, executor=pool)
            attempted = [key for key in self.kv.writes if ".data." in key]
            with self.assertRaises(CommitConflict):
                req.put_batch([("layer-0", b"oops"), ("other", b"foo")], executor=pool)
            self.assertEqual(attempted, [key for key in self.kv.writes if ".data." in key])
            self.assertEqual(req.store.query_commit(refs[0].op_id), refs[0])
        self.kv.fail_delete = refs[0].key
        with self.assertRaises(RuntimeError):
            req.close(batch_size=64)
        self.assertIn(req.store._key("intent", refs[0].op_id), self.kv.values)
        req.close(batch_size=64)
        self.assertFalse(self.kv.values)

    def test_old_binding_fallback_single_without_profiling_and_leases(self):
        store = HiSparseStore(MemoryKV(), 64, profile=True)
        req = store.private_request()
        refs = req.put_batch(self.items)
        self.assertEqual(store.profile_snapshot()["write_native_fallback_groups"], 2)
        with req.store.acquire_read(refs[0]):
            with self.assertRaises(BufferError):
                req.close(batch_size=64)
        req.close(batch_size=64)
        fast = HiSparseStore(self.kv, 64).private_request()
        lease = fast.store.begin_write("decode", 4)
        lease.view[:] = b"abcd"
        ref = fast.store.commit(lease)
        self.assertEqual(fast.store.query_commit("decode"), ref)
        self.assertEqual(len(self.kv.values), 2)
        fast.discard(ref)
        self.assertFalse(self.kv.values)


class IntervalKV(MemoryKV):
    def __init__(self):
        super().__init__()
        self.requests = []
        self.supported = True
        self.filter = lambda buffers: buffers

    def supports_read_intervals(self):
        return self.supported

    def read_intervals(self, requests):
        self.requests.append(requests)
        buffers = [Buffer(self.values[k][start:start + size]) for k, start, size in requests]

        class Reply(list):
            native_calls = max(Counter(key for key, _, _ in requests).values())

        return Reply(self.filter(buffers))


class PackedKV(IntervalKV):
    packed_intervals = False

    def set_packed_intervals(self, enabled):
        if enabled and not self.supported:
            raise RuntimeError("incompatible binding")
        self.packed_intervals = enabled

    def read_intervals(self, requests):
        result = super().read_intervals(requests)
        if self.packed_intervals:
            result.native_calls = 1
            result.compact_view = lambda first, n: b"".join(part.data for part in result[first:first+n])
        return result


class PackedIntervalTest(unittest.TestCase):
    def setUp(self):
        self.client = PackedKV()
        self.store = HiSparseStore(self.client, 64, sparse_chunk_bytes=4, packed_intervals=True)
        self.a = self.store.put("a", b"abcdefghijklmnop")
        self.b = self.store.put("b", b"ABCDEFGHIJKLMNOP")
        self.items = [(self.a, [(0, 1), (8, 1)]), (self.b, [(4, 1), (12, 1)])]

    def test_scoped_exact_ranges_share_one_get_and_pin_each_private_store(self):
        with patch.object(self.client, "supports_exact_packed_intervals", return_value=True, create=True):
            store = HiSparseStore(self.client, 64, packed_intervals=True, integrity_mode="standard")
            left, right = store.private_request(), store.private_request()
            alias = store.private_request(left.secret)
        a, b = left.put("op", b"abcdefghij"), right.put("op", b"ABCDEFGHIJ")
        public = store.put("op", b"0123456789")
        self.assertEqual(self.client.reads, [a.key, b.key, public.key])
        self.client.reads.clear()
        ranges = ((8, 2), (1, 1))
        items = [(left.store, a, ranges), (right.store, b, ranges), (store, public, ranges),
                 (alias.store, a, ranges)]
        leases, stats = left.store.acquire_scoped_sparse_reads(iter(items))
        self.assertEqual([bytes(lease.view) for lease in leases], [b"bij", b"BIJ", b"189", b"bij"])
        self.assertEqual([lease.ranges for lease in leases], [((1, 1), (8, 2))] * 4)
        self.assertEqual((stats["native_calls"], stats["native_keys"], stats["exact_bytes"]), (1, 3, 9))
        self.assertEqual((stats["sparse_selected_bytes"], stats["sparse_copy_bytes"], store.window_used), (12, 0, 9))
        self.assertFalse(self.client.reads)
        for private in left, right, alias:
            with self.assertRaises(BufferError):
                private.close()
        leases[0].release()
        self.assertFalse(left.store._active)
        self.assertEqual(store.window_used, 9)
        with self.assertRaises(BufferError):
            alias.close()
        for lease in leases:
            lease.release()
        self.assertEqual(store.window_used, 0)
        alias.close()
        left.close()
        right.close()

    def test_scoped_sparse_rejects_bad_ref_range_session_or_window_before_fetch(self):
        store = HiSparseStore(self.client, 16, sparse_chunk_bytes=4, packed_intervals=True)
        left, right = store.private_request(), store.private_request()
        a, b = left.put("a", b"abcdefghijklmnop"), right.put("b", b"ABCDEFGHIJKLMNOP")
        first = (left.store, a, [(0, 1), (8, 1)])
        for second, error in (((self.store, self.a, [(0, 1)]), ValueError),
                              ((right.store, a, [(0, 1)]), ValueError),
                              ((right.store, b, [(16, 1)]), ValueError),
                              ((right.store, b, [(0, 9)]), ReadWindowFull)):
            with self.assertRaises(error):
                store.acquire_scoped_sparse_reads([first, second])
            self.assertFalse(left.store._active)
            self.assertFalse(right.store._active)
            self.assertEqual(store.window_used, 0)
        right.close()
        with self.assertRaisesRegex(ValueError, "closed"):
            store.acquire_scoped_sparse_reads([first, (right.store, b, [(0, 1)])])
        self.assertEqual(store.acquire_scoped_sparse_reads([])[0], [])
        self.assertFalse(self.client.requests)
        self.assertFalse(self.client.reads)
        left.close()

    def test_scoped_sparse_partial_failure_preserves_existing_lease_and_allows_retry(self):
        left, right = self.store.private_request(), self.store.private_request()
        a, b = left.put("a", b"abcdefghijklmnop"), right.put("b", b"ABCDEFGHIJKLMNOP")
        ranges = ((0, 1), (8, 1))
        items = [(left.store, a, ranges), (right.store, b, ranges), (self.store, self.a, [(0, 16)])]
        held, _ = left.store.acquire_sparse_reads([(a, ranges)])
        with held[0]:
            with patch.object(self.store._reader, "filter", lambda rows: rows[:1] + [Buffer(b"xxxx")]):
                with self.assertRaises(ValueError):
                    self.store.acquire_scoped_sparse_reads(items)
            self.assertEqual(self.store.window_used, 8)
            self.assertFalse(right.store._active)
            self.assertEqual(bytes(held[0].view), b"abcdijkl")
            leases, stats = self.store.acquire_scoped_sparse_reads(items)
            with leases[0], leases[1], leases[2]:
                self.assertEqual([bytes(lease.view) for lease in leases],
                                 [b"abcdijkl", b"ABCDIJKL", b"abcdefghijklmnop"])
                self.assertEqual((stats["verified_bytes"], stats["native_calls"]), (24, 2))
        self.assertEqual(self.store.window_used, 0)
        left.close()
        right.close()

    def test_mode_scoped_to_reader_and_inherited_by_private_requests(self):
        self.assertFalse(self.client.packed_intervals)
        with patch.dict("os.environ", HISPARSE_PACKED_INTERVALS="0"):
            self.assertTrue(self.store.packed_intervals)
            request = self.store.private_request()
            try:
                self.assertTrue(request.store.packed_intervals)
                self.assertTrue(self.store.shares_read_session(request.store))
            finally:
                request.close()
            self.assertFalse(HiSparseStore(self.client, 64).packed_intervals)
        with patch.dict("os.environ", HISPARSE_PACKED_INTERVALS="1"):
            self.assertTrue(HiSparseStore(self.client, 64).packed_intervals)
            self.assertFalse(HiSparseStore(self.client, 64, packed_intervals=False).packed_intervals)
            self.assertFalse(HiSparseStore(self.client, 64, durable=True).packed_intervals)
            independent = IntervalKV()
            self.assertFalse(HiSparseStore(independent, 64).packed_intervals)
            independent.packed_intervals = True
            self.assertTrue(HiSparseStore(independent, 64, packed_intervals=False).packed_intervals)
        self.assertFalse(self.client.packed_intervals)

    def test_invalid_or_unsupported_mode_fails_before_read(self):
        with self.assertRaises(TypeError):
            HiSparseStore(self.client, 64, packed_intervals=1)
        with self.assertRaises(ValueError):
            HiSparseStore(self.client, 64, durable=True, packed_intervals=True)
        with patch.dict("os.environ", HISPARSE_PACKED_INTERVALS="yes"), self.assertRaises(ValueError):
            HiSparseStore(self.client, 64)
        with self.assertRaisesRegex(RuntimeError, "lacks packed"):
            HiSparseStore(IntervalKV(), 64, packed_intervals=True)
        self.client.supported = False
        with self.assertRaisesRegex(RuntimeError, "incompatible"):
            HiSparseStore(self.client, 64, packed_intervals=True)
        self.assertFalse(self.client.requests)

    def test_same_key_distinct_plans_split_and_exact_duplicates_join(self):
        again = (self.a, [(4, 1), (12, 1)])
        reader = HiSparseStore(self.client, 24, packed_intervals=True)
        leases, stats = reader.acquire_sparse_reads(self.items + [again, self.items[0]])
        try:
            self.assertEqual([bytes(lease.view) for lease in leases],
                             [b"abcdijkl", b"EFGHMNOP", b"efghmnop", b"abcdijkl"])
            self.assertEqual([len(batch) for batch in self.client.requests], [4, 2])
            self.assertEqual((stats["native_keys"], stats["native_calls"], stats["sparse_ranges"]), (3, 2, 8))
            self.assertEqual((stats["sparse_copy_bytes"], stats["sparse_contiguous_bytes"]), (0, 24))
            self.assertEqual(reader.peak_window_bytes, 24)
        finally:
            for lease in leases:
                lease.release()
        self.assertEqual(reader.window_used, 0)

    def test_interleave_duplicate_keys_without_widening_independent_leases(self):
        items = [self.items[0], (self.a, [(4, 1), (12, 1)]), self.items[1], (self.b, [(0, 1), (8, 1)])]
        with patch.dict("os.environ", HISPARSE_PACKED_REORDER="0"):
            ordered = HiSparseStore(self.client, 64, packed_intervals=True)
        leases, stats = ordered.acquire_sparse_reads(items)
        for lease in leases:
            lease.release()
        self.assertEqual(stats["native_calls"], 3)
        with patch.dict("os.environ", HISPARSE_PACKED_REORDER="auto"), self.assertRaises(ValueError):
            HiSparseStore(self.client, 64, packed_intervals=True)
        for limit, expected_calls in ((16, 2), (8, 4)):
            with patch("yr.datasystem.hisparse._PACKED_BYTES", limit):
                leases, stats = self.store.acquire_sparse_reads(items)
            try:
                self.assertEqual([bytes(lease.view) for lease in leases],
                                 [b"abcdijkl", b"efghmnop", b"EFGHMNOP", b"ABCDIJKL"])
                self.assertEqual((stats["native_calls"], stats["materialized_bytes"]), (expected_calls, 32))
                self.assertEqual(leases[0].ranges, ((0, 4), (8, 4)))
                self.assertEqual(leases[1].ranges, ((4, 4), (12, 4)))
            finally:
                for lease in leases:
                    lease.release()
            self.assertEqual(self.store.window_used, 0)

    def test_exact_limit_is_allowed_and_smaller_batches_preserve_order(self):
        for limit, boundary in (("_PACKED_BYTES", 16), ("_NATIVE_GET_LIMIT", 4)):
            for value, calls in ((boundary, 1), (boundary - 1, 2)):
                with patch(f"yr.datasystem.hisparse.{limit}", value):
                    leases, stats = self.store.acquire_sparse_reads(self.items)
                with leases[0] as a, leases[1] as b:
                    self.assertEqual((bytes(a.view), bytes(b.view)), (b"abcdijkl", b"EFGHMNOP"))
                    self.assertEqual((stats["native_calls"], stats["native_keys"]), (calls, 2))
                self.assertEqual(self.store.window_used, 0)

    def test_singletons_use_regular_get_even_above_the_vector_limit(self):
        singles = [(self.a, [(0, 12)]), (self.b, [(4, 12)])]
        with patch("yr.datasystem.hisparse._PACKED_BYTES", 8):
            leases, stats = self.store.acquire_sparse_reads(singles)
            with leases[0] as a, leases[1] as b:
                self.assertEqual((bytes(a.view), bytes(b.view)), (b"abcdefghijkl", b"EFGHIJKLMNOP"))
                self.assertEqual((stats["native_calls"], stats["native_keys"]), (1, 2))
            for items in ([singles[0], self.items[1]], [self.items[1], singles[0]]):
                leases, stats = self.store.acquire_sparse_reads(items)
                with leases[0], leases[1]:
                    self.assertEqual((stats["native_calls"], stats["native_keys"]), (2, 2))
        self.assertEqual(self.store.window_used, 0)

    def test_split_plan_keeps_original_offsets_and_reserves_scratch_before_io(self):
        for limit, value in (("_PACKED_BYTES", 7), ("_PACKED_PER_KEY", 1)):
            with patch(f"yr.datasystem.hisparse.{limit}", value):
                tiny = HiSparseStore(self.client, 11, sparse_chunk_bytes=4, packed_intervals=True)
                requests = len(self.client.requests)
                with self.assertRaises(ReadWindowFull):
                    tiny.acquire_sparse_reads(self.items[:1])
                self.assertEqual(len(self.client.requests), requests)
                self.assertEqual(tiny.window_used, 0)
                leases, stats = self.store.acquire_sparse_reads([(self.b, [(0, 1)])] + self.items)
                with leases[0], leases[1], leases[2]:
                    self.assertEqual([bytes(lease.view) for lease in leases],
                                     [b"ABCD", b"abcdijkl", b"EFGHMNOP"])
                    self.assertEqual(stats["native_calls"], 5)
                    self.assertEqual(stats["sparse_split_plans"], 2)
                    self.assertEqual(stats["sparse_split_bytes"], 16)
                    self.assertEqual(stats["verified_bytes"], 20)
                self.assertEqual(self.store.peak_window_bytes, 24)
                self.assertEqual(self.store.window_used, 0)
        self.assertFalse(self.client.reads)

    def test_trusted_volatile_ranges_and_strict_consumer(self):
        store = HiSparseStore(self.client, 64, integrity_mode="standard", profile=True)
        ref = store.put("memory", b"0123456789")
        self.assertIn(".m.data3.", ref.key)
        self.assertEqual(store.profile_snapshot()["write_confirm_bytes"], 10)
        leases, stats = store.acquire_sparse_reads([(ref, [(1, 1), (8, 2)])])
        with leases[0]:
            self.assertEqual(bytes(leases[0].view), b"189")
            self.assertEqual(stats["exact_bytes"], 3)
            self.assertEqual(stats["verified_bytes"], 0)
        for reader in (self.store, HiSparseStore(self.client, 64, integrity_mode="sample",
                                                 integrity_sample_bps=10000)):
            leases, stats = reader.acquire_sparse_reads([(ref, [(1, 1)])])
            with leases[0]:
                self.assertEqual(bytes(leases[0].view), b"0123456789")
                self.assertEqual(stats["verified_bytes"], 10)
            self.assertEqual(reader.window_used, 0)
        self.assertEqual(store.window_used, 0)

    def test_late_bad_batch_releases_earlier_results_and_can_retry(self):
        reader = self.store._reader
        original = reader.read_intervals
        for bad in (None, False, 2, -1, "no_view", "short"):
            def read(items):
                result = original(items)
                if items[0][0] == self.b.key:
                    if bad == "no_view":
                        result.compact_view = None
                    elif bad == "short":
                        result.pop()
                    else:
                        result.native_calls = bad
                return result
            with patch("yr.datasystem.hisparse._PACKED_BYTES", 8), \
                    patch.object(reader, "read_intervals", read), self.assertRaises(RuntimeError):
                self.store.acquire_sparse_reads(self.items)
            self.assertEqual(self.store.window_used, 0)
        leases, stats = self.store.acquire_sparse_reads(self.items)
        with leases[0], leases[1]:
            self.assertEqual(stats["native_calls"], 1)
        self.assertEqual(self.store.window_used, 0)


class SparseReadTest(unittest.TestCase):
    def setUp(self):
        self.kv = IntervalKV()
        self.store = HiSparseStore(self.kv, 256, sparse_chunk_bytes=4, profile=True)
        self.payload = b"abcdefghijklmnopqr"
        self.ref = self.store.put("page", self.payload)

    def test_shm_region_unavailable_on_legacy_buffer(self):
        with self.store.acquire_read(self.ref) as lease:
            with self.assertRaises(NotImplementedError):
                lease.shm_region()
            self.assertEqual(bytes(lease.view), self.payload)
        with self.assertRaises(RuntimeError):
            lease.shm_region()
        self.assertEqual(self.store.window_used, 0)

    def test_versioned_identity_persistence_and_old_format(self):
        old = HiSparseStore(self.kv, 256, sparse_chunk_bytes=0)
        legacy = old.put("legacy", self.payload)
        small = self.store.put("short", b"abcd")
        self.assertEqual(set(legacy.to_dict()), {"key", "digest", "size", "durable", "op_id"})
        self.assertEqual(set(small.to_dict()), set(legacy.to_dict()))
        self.assertEqual(self.ref.digest, legacy.digest)
        self.assertIn(".data2.", self.ref.key)
        self.assertEqual(len(self.ref.chunk_digests), 5 * 32)
        self.assertEqual(ObjectRef.from_dict(json.loads(json.dumps(self.ref.to_dict()))), self.ref)
        self.assertEqual(old.query_commit("page"), self.ref)
        self.store.publish_manifest("shared", {"kv": self.ref, "idx": legacy}, op_id="publish")
        with old.resolve_snapshot(["shared"]).retain("shared") as logical:
            self.assertEqual(logical["kv"], self.ref)
            with old.acquire_read(logical["kv"]) as lease:
                self.assertEqual(bytes(lease.view), self.payload)
            leases, _ = old.acquire_sparse_reads([(logical["kv"], [(4, 2)])])
            with leases[0] as lease:
                self.assertEqual(bytes(lease.view), b"efgh")
        with self.assertRaises(CommitConflict):
            old.put("page", self.payload)

    def test_verified_merged_ranges_and_short_last_chunk(self):
        ranges = [(16, 2), (6, 1), (1, 3), (2, 2), (0, 3)]
        leases, stats = self.store.acquire_sparse_reads([(self.ref, ranges), (self.ref, list(reversed(ranges)))])
        self.assertEqual(self.kv.requests, [[(self.ref.key, 0, 8), (self.ref.key, 16, 2)]])
        self.assertEqual(self.store.window_used, 10)
        self.assertEqual(self.store.peak_window_bytes, 20)
        self.assertEqual([s.ranges for s in leases], [((0, 8), (16, 2))] * 2)
        self.assertEqual((stats["sparse_selected_bytes"], stats["sparse_pages"], stats["sparse_ranges"]), (14, 2, 4))
        self.assertEqual((stats["native_calls"], stats["native_keys"], stats["materialized_bytes"]), (2, 2, 10))
        self.assertEqual(stats["sparse_copy_bytes"], 10)
        self.assertEqual(stats["sparse_fallback_pages"], 0)
        leases[0].release()
        with leases[1] as lease:
            self.assertTrue(lease.view.readonly)
            self.assertEqual(bytes(lease.view), b"abcdefghqr")
            self.assertEqual(self.store.window_used, 10)
        self.assertEqual(self.store.window_used, 0)
        self.assertEqual(self.store.profile_snapshot()["read_joined_refs"], 1)

    def test_fallback_is_explicit_and_legacy_read_never_called(self):
        old = HiSparseStore(self.kv, 256, sparse_chunk_bytes=0).put("old", b"legacy")
        self.kv.read = Mock(side_effect=AssertionError("legacy API"))
        self.assertEqual(self.store.sparse_read_granularity(old), 0)
        self.assertEqual(self.store.sparse_read_granularity(self.ref), 4)
        for supported in (True, False):
            self.kv.supported = supported
            leases, stats = self.store.acquire_sparse_reads(
                [(old, [(0, 3)]), (self.ref, [(3, 2)]), (old, [(0, 6)])])
            self.assertEqual(self.store.sparse_read_granularity(self.ref), 4 if supported else 0)
            self.assertEqual(stats["sparse_unindexed_pages"], 1)
            self.assertEqual(stats["sparse_backend_missing_pages"], int(not supported))
            self.assertEqual(stats["sparse_fallback_pages"], 1 if supported else 2)
            self.assertEqual(stats["materialized_bytes"], 14 if supported else 24)
            self.assertEqual(stats["sparse_copy_bytes"], 0)
            self.assertEqual(leases[1].ranges, ((0, 8 if supported else 18),))
            self.assertEqual([bytes(lease.view) for lease in leases],
                             [b"legacy", self.payload[:8] if supported else self.payload, b"legacy"])
            for lease in leases:
                lease.release()
        self.kv.read.assert_not_called()
        self.assertEqual(self.store.window_used, 0)

    def test_alignment_can_promote_to_full(self):
        leases, stats = self.store.acquire_sparse_reads([(self.ref, [(2, 15)])])
        with leases[0] as lease:
            self.assertEqual(lease.ranges, ((0, 18),))
            self.assertEqual(stats["sparse_aligned_full_pages"], 1)
            self.assertEqual(stats["sparse_fallback_pages"], 1)
            self.assertFalse(self.kv.requests)

    def test_reject_invalid_plan_before_read(self):
        for ranges in ([], [(-1, 1)], [(0, 0)], [(0, True)], [(0.0, 4)], [(17, 2)], [(1, 1 << 80)]):
            with self.subTest(ranges=ranges), self.assertRaises(ValueError):
                self.store.acquire_sparse_reads([(self.ref, [(0, 2)]), (self.ref, ranges)])
        self.assertFalse(self.kv.requests)
        self.assertEqual(self.store.window_used, 0)
        self.assertEqual(self.store.acquire_sparse_reads([])[0], [])
        for chunk in (-1, True, 1 << 63, 7.0):
            with self.assertRaises(ValueError):
                HiSparseStore(self.kv, 256, sparse_chunk_bytes=chunk)

    def test_identity_binds_chunk_table_and_full_digest(self):
        ref = self.ref
        for forged in (replace(ref, chunk_digests=b"x" * len(ref.chunk_digests)),
                       replace(ref, digest="0" * 64), replace(ref, chunk_bytes=0, chunk_digests=b"")):
            with self.assertRaises(ValueError):
                self.store.acquire_sparse_reads([(forged, [(1, 1)])])
        for fields in ({"chunk_bytes": 2}, {"chunk_bytes": 4, "chunk_digests": "invalid!"}, {"chunk_bytes": 3}):
            with self.assertRaises(ValueError):
                ObjectRef.from_dict(dict(ref.to_dict(), **fields))
        self.assertFalse(self.kv.requests)

    def test_incomplete_corrupt_or_wrong_range_fails_without_full_retry(self):
        for transform in (lambda b: b[:-1], lambda b: [b[0], None], lambda b: [b[0], Buffer(b"x")],
                          lambda b: [b[0], Buffer(b"abcd")], lambda b: list(reversed(b))):
            self.kv.filter = transform
            with self.assertRaises((ValueError, KeyError, RuntimeError)):
                self.store.acquire_sparse_reads([(self.ref, [(0, 2), (8, 2)])])
            self.assertEqual(self.store.window_used, 0)
        self.assertFalse(self.kv.reads)

    def test_unselected_corruption_is_detected_when_accessed(self):
        self.kv.values[self.ref.key] = self.payload[:4] + b"!" + self.payload[5:]
        leases, _ = self.store.acquire_sparse_reads([(self.ref, [(0, 1)])])
        leases[0].release()
        with self.assertRaisesRegex(ValueError, "checksum"):
            self.store.acquire_sparse_reads([(self.ref, [(7, 1)])])
        with self.assertRaisesRegex(ValueError, "checksum"):
            self.store.acquire_read(self.ref)
        self.assertEqual(self.store.window_used, 0)

    def test_native_packed_read_needs_only_one_window_and_verifies_the_returned_view(self):
        reader = HiSparseStore(self.kv, 8)
        self.kv.packed_intervals = True
        requests = [(self.ref, [(0, 1), (8, 1)])]
        with self.assertRaisesRegex(RuntimeError, "missing packed"):
            reader.acquire_sparse_reads(requests)
        self.assertEqual(reader.window_used, 0)
        response = self.kv.read_intervals([(self.ref.key, 0, 4), (self.ref.key, 8, 4)])
        self.kv.read_intervals = lambda _: response
        for wrong in (b"abcd", b"ijklabcd"):
            response.compact_view = lambda index, count: wrong
            with self.assertRaisesRegex(ValueError, "packed|checksum"):
                reader.acquire_sparse_reads(requests)
            self.assertEqual(reader.window_used, 0)
        data = b"abcdijkl"
        response.compact_view = lambda index, count: data
        response.native_calls = 1
        for invalid in (0, True, 3):
            response.native_keys = invalid
            with self.assertRaisesRegex(RuntimeError, "native batch count"):
                reader.acquire_sparse_reads(requests)
            self.assertEqual(reader.window_used, 0)
        response.native_keys = 1
        leases, stats = reader.acquire_sparse_reads(requests)
        self.assertEqual((stats["native_calls"], stats["native_keys"], stats["sparse_ranges"]), (1, 1, 2))
        with leases[0] as lease:
            self.assertIs(lease.view.obj, data)
            self.assertTrue(lease.view.readonly)
            self.assertEqual(reader.window_used, 8)
        self.assertEqual(stats["sparse_copy_bytes"], 0)
        self.assertEqual(stats["sparse_contiguous_bytes"], 8)
        self.assertEqual(reader.window_used, 0)

    def test_sparse_read_uses_compact_budget_and_releases_scratch(self):
        reader = HiSparseStore(self.kv, 8, sparse_chunk_bytes=0)
        with self.assertRaises(ReadWindowFull):
            reader.acquire_sparse_reads([(self.ref, [(0, 1), (8, 1)])])
        self.assertFalse(self.kv.requests)
        self.assertEqual(reader.window_used, 0)
        leases, _ = reader.acquire_sparse_reads([(self.ref, [(0, 1)])])
        with leases[0] as lease:
            self.assertEqual(reader.window_used, 4)
            self.assertEqual(bytes(lease.view), b"abcd")
        self.assertEqual(reader.window_used, 0)

    def test_claimed_scope_and_independent_lease_lifetime(self):
        source = self.store.private_request()
        a, b = source.put_batch([("first", self.payload), ("second", self.payload)])
        source.seal_handoff("offer", {"kv": a}, {})
        claim = HiSparseStore(self.kv, 256, sparse_chunk_bytes=0).claim_handoff("offer", "receiver")
        self.assertEqual(claim.store.sparse_read_granularity(a), 4)
        with self.assertRaises(ValueError):
            claim.store.sparse_read_granularity(b)
        with self.assertRaises(ValueError):
            claim.store.acquire_sparse_reads([(a, [(4, 1)]), (b, [(8, 4)])])
        self.assertFalse(self.kv.requests)
        leases, _ = claim.store.acquire_sparse_reads([(a, [(4, 1)])])
        with leases[0], self.assertRaises(BufferError):
            claim.ack()
        claim.ack()
        source.finish_handoff("offer")
        self.assertFalse(any(self.kv.exist([a.key, b.key])))

    def test_concurrent_readers_join_only_same_version_and_plan(self):
        req = self.store.private_request()
        ref = req.put("private", self.payload)
        reserve = req.store._reserve_reads
        ready = threading.Barrier(2, timeout=5)

        def synchronized(plans):
            result = reserve(plans)
            ready.wait()
            return result

        with patch.object(req.store, "_reserve_reads", synchronized), ThreadPoolExecutor(2) as pool:
            work = [pool.submit(req.store.acquire_sparse_reads, [(ref, [(4, 1)])]) for _ in range(2)]
            outcomes = [w.result(timeout=5) for w in work]
        self.assertEqual(sum(s["native_calls"] for _, s in outcomes), 1)
        self.assertEqual(sum(s["materialized_bytes"] for _, s in outcomes), 4)
        outcomes[0][0][0].release()
        with self.assertRaises(BufferError):
            req.close()
        outcomes[1][0][0].release()
        req.close()
        self.assertEqual(self.store.window_used, 0)
        self.assertNotIn(ref.key, self.kv.values)

    def test_corrupt_plan_does_not_poison_other_subscribers(self):
        ready, resume = threading.Event(), threading.Event()
        reserve = self.store._reserve_reads

        def reserve_then_signal(plans):
            entries, fresh = reserve(plans)
            if not fresh:
                resume.set()
            return entries, fresh

        def corrupt_first(buffers):
            ready.set()
            self.assertTrue(resume.wait(5))
            return [Buffer(b"XXXX"), *buffers[1:]]

        self.kv.filter = corrupt_first
        good = (self.ref, [(4, 1)])
        bad = (self.ref, [(0, 1), (8, 1)])
        with patch.object(self.store, "_reserve_reads", reserve_then_signal), ThreadPoolExecutor(2) as pool:
            failed = pool.submit(self.store.acquire_sparse_reads, [bad, good])
            self.assertTrue(ready.wait(5))
            other = pool.submit(self.store.acquire_sparse_reads, [good])
            with self.assertRaisesRegex(ValueError, "checksum"):
                failed.result(timeout=5)
            leases, stats = other.result(timeout=5)
        with leases[0] as lease:
            self.assertEqual(bytes(lease.view), b"efgh")
            self.assertEqual(stats["native_calls"], 0)
            self.assertEqual(self.store.window_used, 4)
        self.assertEqual(self.store.window_used, 0)
        self.assertEqual(self.store.profile_snapshot()["materialized_bytes"], 4)

    def test_chunked_private_data_receipt_and_retry_cleanup(self):
        with patch.dict("os.environ", HISPARSE_PRIVATE_DATA_RECEIPT="1", HISPARSE_SPARSE_CHUNK_BYTES="4"):
            store = HiSparseStore(self.kv, 256, expected_owner_id="owner")
        req = store.private_request()
        self.kv.fail_write = ".data2."
        with self.assertRaises(TimeoutError):
            req.put("line", self.payload)
        ref = req.store.query_commit("line")
        self.assertEqual(ref, req.put("line", self.payload))
        self.assertEqual(ref.chunk_bytes, 4)
        leases, stats = req.store.acquire_sparse_reads([(ref, [(5, 3)])])
        self.assertEqual(stats["materialized_bytes"], 4)
        with self.assertRaises(BufferError):
            req.discard(ref)
        leases[0].release()
        req.discard(ref)
        req.close()
        self.assertNotIn(ref.key, self.kv.values)

    def test_unpadded_rows_commit_and_verify_at_native_stride(self):
        width = 576
        payload = bytes(range(251)) * 9
        store = HiSparseStore(self.kv, 4096, sparse_chunk_bytes=width)
        private = store.private_request()
        write = private.store.begin_write("page", len(payload))
        write.view[:] = payload
        ref = private.store.commit(write)
        self.assertEqual(private.store.query_commit("page"), ref)
        self.assertEqual(len(ref.chunk_digests), 4 * 32)
        self.assertEqual(private.store.sparse_read_granularity(ref), width)
        self.assertEqual(private.put("page", payload), ref)
        with self.assertRaises(ValueError):
            private.store.acquire_sparse_reads([(replace(ref, chunk_bytes=width + 1), [(0, 1)])])
        leases, stats = private.store.acquire_sparse_reads([(ref, [(width + 3, 1), (len(payload) - 1, 1)])])
        with leases[0] as lease:
            tail = len(payload) - 3 * width
            self.assertEqual(lease.ranges, ((width, width), (3 * width, tail)))
            self.assertEqual(stats["materialized_bytes"], width + tail)
            self.assertEqual(bytes(lease.view), payload[width:2 * width] + payload[3 * width:])
        private.close()
        self.assertNotIn(ref.key, self.kv.values)

    def test_coarsening_preserves_non_power_of_two_alignment(self):
        store = HiSparseStore(self.kv, 16384, sparse_chunk_bytes=3)
        exact = store.put("exact", bytes(4096 * 3))
        larger = store.put("larger", bytes(4096 * 3 + 1))
        self.assertEqual((exact.chunk_bytes, larger.chunk_bytes), (3, 6))
        wide = HiSparseStore(self.kv, 256, sparse_chunk_bytes=(1 << 63) - 1)
        self.assertEqual(wide.put("short", b"tiny").chunk_bytes, 0)

    def test_base64_budget_uses_integer_boundaries_and_preserves_stride(self):
        for bps, chunk in ((0, 125), (10000, 125), (3440, 125), (3439, 250), (1720, 250),
                           (1719, 500), (880, 500), (879, 0), (1, 0)):
            with self.subTest(bps=bps):
                store = HiSparseStore(self.kv, 1000, sparse_chunk_bytes=125, sparse_index_max_bps=bps)
                ref = store.put(f"budget.{bps}", bytes(1000))
                self.assertEqual(ref.chunk_bytes, chunk)
                encoded = ref.to_dict().get("chunk_digests", "")
                if bps:
                    self.assertLessEqual(len(encoded) * 10000, ref.size * bps)
                if not chunk:
                    self.assertIn(".data.", ref.key)
                    self.assertNotIn("chunk_digests", ref.to_dict())
        store = HiSparseStore(self.kv, 65536, sparse_chunk_bytes=576, sparse_index_max_bps=100)
        ref = store.put("budget.rows", bytes(576 * 64))
        self.assertEqual(ref.chunk_bytes, 576 * 8)
        self.assertEqual(len(ref.to_dict()["chunk_digests"]), 344)
        leases, stats = store.acquire_sparse_reads([(ref, [(576 * 31, 576)])])
        with leases[0] as lease:
            self.assertEqual(lease.ranges, ((576 * 24, 576 * 8),))
            self.assertEqual(stats["materialized_bytes"], 576 * 8)

    def test_index_budget_configuration_and_private_replay(self):
        for invalid in (-1, True, 10001, 1.0, "2"):
            with self.subTest(invalid=invalid), self.assertRaises(ValueError):
                HiSparseStore(self.kv, 1000, sparse_index_max_bps=invalid)
        with patch.dict("os.environ", HISPARSE_CHUNK_INDEX_MAX_BPS="1000"):
            store = HiSparseStore(self.kv, 1000, sparse_chunk_bytes=125)
            unbounded = HiSparseStore(self.kv, 1000, sparse_chunk_bytes=125, sparse_index_max_bps=0)
        private = store.private_request()
        self.assertEqual(private.store.sparse_index_max_bps, 1000)
        self.kv.fail_write = ".receipt."
        with self.assertRaises(TimeoutError):
            private.put("payload", bytes(1000))
        resumed = store.private_request(private.secret)
        ref = resumed.store.query_commit("payload")
        self.assertEqual(ref.chunk_bytes, 500)
        self.assertEqual(resumed.put("payload", bytes(1000)), ref)
        other = unbounded.private_request(private.secret)
        self.assertEqual(other.store.query_commit("payload"), ref)
        with self.assertRaises(CommitConflict):
            other.put("payload", bytes(1000))
        resumed.store.purge_offline(["payload"])
        self.assertNotIn(ref.key, self.kv.values)

    def test_index_profile_counts_successful_groups_and_serialized_records(self):
        for private_receipts in (False, True):
            with self.subTest(private_receipts=private_receipts):
                kv = IntervalKV()
                with patch.dict("os.environ", HISPARSE_PRIVATE_DATA_RECEIPT=str(int(private_receipts))):
                    store = HiSparseStore(kv, 4096, sparse_chunk_bytes=125, sparse_index_max_bps=3500,
                                          profile=True)
                req = store.private_request()
                self.assertEqual(req.store.scope_write_snapshot(), {})
                req.put("small", b"old")
                first = req.store.scope_write_snapshot()
                self.assertEqual(first["write_indexed_objects"], 0)
                self.assertEqual(first["write_chunk_base64_bytes"], 0)
                self.assertGreater(first["write_record_bytes"], 0)
                req.put_batch([("page", bytes(1000)), ("tail", bytes(500)), ("tiny", b"new")])
                record_bytes = sum(len(v) for k, v in kv.values.items() if ".intent." in k or ".receipt." in k)
                self.assertEqual(sum(".receipt." in k for k in kv.values), 0 if private_receipts else 4)
                expected = dict(write_indexed_objects=2, write_indexed_bytes=1500, write_chunk_count=12,
                                write_chunk_table_bytes=384, write_chunk_base64_bytes=344 + 172,
                                write_record_bytes=record_bytes)
                kv.fail_before_write = ".data2."
                with self.assertRaises(TimeoutError):
                    req.put("failed", bytes(1000))
                for stats in (req.store.scope_write_snapshot(), store.profile_snapshot()):
                    self.assertEqual({key: stats[key] for key in expected}, expected)
                self.assertEqual(store.profile_snapshot()["write_failed_groups"], 1)
                req.close()

    def test_index_profile_counts_single_and_replayed_records_without_manifest(self):
        kv = IntervalKV()
        store = HiSparseStore(kv, 2048, sparse_chunk_bytes=125, sparse_index_max_bps=1000, profile=True)
        ref = store.put("one", bytes(1000))
        record_bytes = sum(len(v) for k, v in kv.values.items() if ".intent." in k or ".receipt." in k)
        self.assertEqual(store.put("one", bytes(1000)), ref)
        store.publish_manifest("prefix", {"layer": ref}, op_id="publish")
        stats = store.profile_snapshot()
        self.assertEqual(stats["write_indexed_objects"], 2)
        self.assertEqual(stats["write_indexed_bytes"], 2000)
        self.assertEqual(stats["write_chunk_count"], 4)
        self.assertEqual(stats["write_chunk_table_bytes"], 128)
        self.assertEqual(stats["write_chunk_base64_bytes"], 176)
        self.assertEqual(stats["write_record_bytes"], record_bytes * 2)

    def test_large_table_gets_coarser_power_of_two_and_bytes_stay_immutable(self):
        values = bytearray(range(255)) * 33
        store = HiSparseStore(self.kv, len(values), sparse_chunk_bytes=1)
        ref = store.put("large", values)
        self.assertEqual(ref.chunk_bytes, 4)
        self.assertLessEqual(len(ref.chunk_digests), 4096 * 32)
        values[-1] = 0
        leases, stats = store.acquire_sparse_reads([(ref, [(ref.size - 1, 1)])])
        with leases[0] as lease:
            self.assertEqual(stats["materialized_bytes"], 3)
            self.assertEqual(bytes(lease.view), bytes((252, 253, 254)))


class LiveManifestTest(unittest.TestCase):
    def setUp(self):
        self.kv = IntervalKV()
        self.store = self.make_store()
        self.a, self.b = self.store.put_batch([("a", b"ABCD"), ("b", b"EFGH")])
        for page, ref in (("a", self.a), ("b", self.b)):
            self.store.publish_manifest(page, {"kv": ref}, op_id="pub-" + page)
        self.key = self.store._key("manifest", "a")
        self.size = len(self.kv.values[self.key])

    def make_store(self, limit=1 << 20, namespace="shared"):
        return HiSparseStore(self.kv, 4096, namespace=namespace, sparse_chunk_bytes=2,
                             live_manifest_bytes=limit, profile=True)

    def assert_live(self, pages, size, store=None):
        stats = (store or self.store).profile_snapshot()
        self.assertEqual((stats["live_manifest_pages"], stats["live_manifest_bytes"]), (pages, size))

    def test_group_validates_one_union_and_releases_with_shared_shards(self):
        self.store.publish_manifest("again", {"kv": self.a}, op_id="alias")
        snapshot = self.store.resolve_snapshot(["a", "again", "b"])
        with patch.object(self.kv, "increase_refs", wraps=self.kv.increase_refs) as take, \
                patch.object(self.kv, "decrease_refs", wraps=self.kv.decrease_refs) as drop:
            with snapshot.retain_group(["a", "again", "b", "b"]) as pages:
                self.assertEqual(list(pages), ["a", "again", "b"])
                self.assertEqual(pages["again"]["kv"], self.a)
                self.assertEqual(self.kv.references[self.a.key], 1)
                with self.assertRaises(TypeError):
                    pages["again"]["kv"] = self.b
                self.assertEqual(self.store.profile_snapshot()["live_manifest_pages"], 3)
                take.assert_called_once_with([self.a.key, self.b.key])
                stats = self.store.profile_snapshot()
                self.assertEqual((stats["retain_validation_calls"], stats["retain_validation_keys"]), (1, 5))
                with snapshot.retain("a"):
                    self.assertEqual(self.kv.references[self.a.key], 2)
                self.assertEqual(self.kv.references[self.a.key], 1)
            self.assertEqual(drop.call_count, 2)
        self.assert_live(0, 0)
        self.assertFalse(any(self.kv.references.values()))

    def test_independent_releases_use_one_admission_and_distinct_lifetimes(self):
        snap = self.store.resolve_snapshot(["a", "b", "hole"])
        self.assertEqual(snap.retain_independent([]), {})
        with self.assertRaises(PrefixUnavailableError):
            snap.retain_independent(["a", "hole"])
        with patch.object(self.kv, "increase_refs", wraps=self.kv.increase_refs) as take, \
                patch.object(self.store, "_present", wraps=self.store._present) as check:
            pages = snap.retain_independent(["b", "a", "b"])
            self.assertEqual(list(pages), ["b", "a"])
            take.assert_called_once_with([self.b.key, self.a.key])
            self.assertEqual(check.call_count, 1)
        self.assert_live(2, 2 * self.size)
        pages["b"].release()
        pages["b"].release()
        self.assert_live(1, self.size)
        self.assertEqual(self.kv.references[self.b.key], 0)
        self.assertEqual(pages["a"]["kv"], self.a)
        self.assertEqual(self.kv.references[self.a.key], 1)
        pages["a"].release()
        self.assert_live(0, 0)

    def test_independent_shared_keys_and_partial_acquisitions(self):
        self.store.publish_manifest("alias", {"kv": self.a}, op_id="alias-pub")
        snap = self.store.resolve_snapshot(["a", "alias", "b"])
        pages = snap.retain_independent(["a", "alias"])
        self.assertEqual(self.kv.references[self.a.key], 2)
        pages["a"].release()
        self.assertEqual(self.kv.references[self.a.key], 1)
        pages["alias"].release()
        self.assert_live(0, 0)
        take = self.kv.increase_refs

        def reject_b(keys):
            return keys if self.b.key in keys else take(keys)

        with patch.dict(HiSparseStore._hold_keys.__globals__, _NATIVE_GET_LIMIT=1), \
                patch.object(self.kv, "increase_refs", side_effect=reject_b):
            for names in (["a", "b"], ["alias", "a", "b"]):
                with self.assertRaises(RuntimeError):
                    snap.retain_independent(names)
                self.assertFalse(any(self.kv.references.values()))
                self.assert_live(0, 0)

    def test_independent_rolls_back_changed_directory_and_expired_snapshot(self):
        snap = self.store.resolve_snapshot(["a", "b"])
        with patch.object(self.store, "_present", return_value=[True]):
            with self.assertRaisesRegex(RuntimeError, "directory"):
                snap.retain_independent(["a", "b"])
        self.assertFalse(any(self.kv.references.values()))
        self.assert_live(0, 0)
        self.store.purge_offline([])
        with self.assertRaises(PrefixUnavailableError):
            snap.retain_independent(["a"])

    def test_group_rejects_gap_deletion_and_invalidation_without_leaks(self):
        snap = self.store.resolve_snapshot(["a", "b", "hole"])
        with snap.retain_group([]) as pages:
            self.assertFalse(pages)
        with self.assertRaises(PrefixUnavailableError), snap.retain_group(["a", "hole"]):
            self.fail()
        with patch.object(self.store, "_present", return_value=[True]):
            with self.assertRaisesRegex(RuntimeError, "directory"), snap.retain_group(["a", "b"]):
                self.fail()
        self.assertFalse(any(self.kv.references.values()))
        del self.kv.values[self.key]
        with self.assertRaises(PrefixUnavailableError), snap.retain_group(["a", "b"]):
            self.fail()
        self.assertFalse(any(self.kv.references.values()))
        self.assert_live(0, 0)

    def test_group_releases_previous_batches_on_failure_and_body_exception(self):
        snap = self.store.resolve_snapshot(["a", "b"])
        take = self.kv.increase_refs
        with patch.dict(HiSparseStore._hold_keys.__globals__, _NATIVE_GET_LIMIT=1), \
                patch.object(self.kv, "increase_refs", side_effect=lambda keys: keys if self.b.key in keys else take(keys)):
            with self.assertRaises(RuntimeError), snap.retain_group(["a", "b"]):
                self.fail()
        self.assertFalse(any(self.kv.references.values()))
        with self.assertRaisesRegex(RuntimeError, "consumer failed"), snap.retain_group(["a", "b"]):
            raise RuntimeError("consumer failed")
        self.assertFalse(any(self.kv.references.values()))
        self.assert_live(0, 0)

    def test_positive_hits_only_while_held_and_each_retain_validates(self):
        with patch.object(self.kv, "get", wraps=self.kv.get) as get:
            a = self.store.resolve_snapshot(["a", "a"])
            self.assert_live(0, 0)
            first = a.retain("a")
            self.assert_live(1, self.size)
            b = self.store.resolve_snapshot(["a", "missing", "a"])
            self.assertIs(a["a"], b["a"])
            self.assertIsNone(b["missing"])
            with self.assertRaises(TypeError):
                b["a"]["kv"] = self.b
            second = b.retain("a")
            self.assertEqual(self.kv.references[self.a.key], 2)
            first.release()
            self.assert_live(1, self.size)
            self.assertEqual(self.store.resolve_snapshot(["a"])["a"]["kv"], self.a)
            self.assertEqual(get.call_count, 1)
            second.release()
            self.assert_live(0, 0)
            self.assertEqual(self.store.resolve_snapshot(["a"])["a"]["kv"], self.a)
            self.assertEqual(get.call_count, 2)
        stats = self.store.profile_snapshot()
        self.assertEqual((stats["resolve_manifest_hits"], stats["resolve_manifest_fetch_keys"],
                          stats["resolve_manifest_fetch_calls"]), (2, 3, 3))
        self.assertEqual((stats["resolve_manifest_get_keys"], stats["resolve_manifest_get_calls"]), (2, 2))
        self.assertEqual((stats["retain_validation_calls"], stats["retain_validation_keys"]), (2, 4))
        self.assertGreaterEqual(stats["retain_validation_ns"], 0)
        self.assertFalse(any(self.kv.references.values()))

    def test_no_install_before_successful_validation_or_for_plain_retain(self):
        with self.store.retain("a"):
            self.assert_live(0, 0)
        snapshot = self.store.resolve_snapshot(["a"])
        original = self.store._present

        def check(reader, keys):
            self.assert_live(0, 0)
            return original(reader, keys)

        with patch.object(self.store, "_present", side_effect=check):
            held = snapshot.retain("a")
        with held, patch.object(self.kv, "get", wraps=self.kv.get) as get:
            raw, = self.store.resolve(["a"])
            raw.clear()
            self.assertEqual(self.store.resolve_snapshot(["a"])["a"]["kv"], self.a)
            self.assertEqual(get.call_count, 1)
        self.assert_live(0, 0)

    def test_capacity_refuses_extra_pages_without_evicting_active_holder(self):
        with patch.dict("os.environ", HISPARSE_LIVE_MANIFEST_BYTES=str(self.size)):
            store = HiSparseStore(self.kv, 4096, namespace="shared", profile=True)
            disabled = self.make_store(0)
        snapshot = store.resolve_snapshot(["a", "b"])
        with snapshot.retain("a"), snapshot.retain("b"):
            self.assert_live(1, self.size, store)
            self.assertEqual(store.profile_snapshot()["live_manifest_rejections"], 1)
            with patch.object(self.kv, "get", wraps=self.kv.get) as get:
                self.assertEqual(store.resolve_snapshot(["a", "b"])["b"]["kv"], self.b)
                get.assert_called_once_with([store._key("manifest", "b")])
        self.assert_live(0, 0, store)
        with disabled.resolve_snapshot(["a"]).retain("a"):
            disabled.resolve_snapshot(["a"])
            self.assertEqual(disabled.profile_snapshot()["resolve_manifest_hits"], 0)
        tiny = self.make_store(self.size - 1)
        with tiny.resolve_snapshot(["a"]).retain("a"):
            self.assert_live(0, 0, tiny)
        for limit in (-1, True, 2.0, 1 << 63):
            with self.assertRaises(ValueError):
                self.make_store(limit)

    def test_reader_namespace_and_private_scope_do_not_share_a_replica(self):
        with self.store.resolve_snapshot(["a"]).retain("a"):
            separate = self.make_store()
            self.assertEqual(separate.resolve_snapshot(["a"])["a"]["kv"], self.a)
            self.assertEqual(separate.profile_snapshot()["resolve_manifest_hits"], 0)
            self.assertIsNone(self.make_store(namespace="other").resolve_snapshot(["a"])["a"])
            other_reader = HiSparseStore(IntervalKV(), 4096, namespace="shared", live_manifest_bytes=4096)
            self.assertIsNone(other_reader.resolve_snapshot(["a"])["a"])
            private = self.store.private_request()
            self.assertIsNone(private.store.resolve_snapshot(["a"])["a"])
            private.close()
            self.assert_live(1, self.size)

    @unittest.skipUnless("fork" in multiprocessing.get_all_start_methods(), "requires fork")
    def test_child_process_requires_its_own_authenticated_reader(self):
        context = multiprocessing.get_context("fork")
        reading, writing = context.Pipe(duplex=False)
        snapshot = self.store.resolve_snapshot(["a"])

        def child():
            try:
                self.store.resolve_snapshot(["a"])
            except RuntimeError:
                fresh = self.make_store()
                with fresh.resolve_snapshot(["a"]).retain("a"):
                    writing.send(fresh.profile_snapshot()["resolve_manifest_get_calls"])
            finally:
                writing.close()

        with snapshot.retain("a"), reading:
            task = context.Process(target=child)
            task.start()
            writing.close()
            try:
                self.assertTrue(reading.poll(5))
                self.assertEqual(reading.recv(), 1)
                task.join(5)
                self.assertEqual(task.exitcode, 0)
            finally:
                if task.is_alive():
                    task.terminate()
                    task.join(5)
            self.assert_live(1, self.size)
            self.assertEqual(self.kv.references[self.a.key], 1)

    def test_concurrent_admissions_share_metadata_and_independently_pin_shards(self):
        ready = threading.Barrier(4, timeout=5)
        finish = threading.Event()

        def use_page():
            with self.store.resolve_snapshot(["a"]).retain("a") as held:
                ready.wait()
                self.assertTrue(finish.wait(5))
                return held["kv"]

        first = self.store.resolve_snapshot(["a"]).retain("a")
        with ThreadPoolExecutor(3) as pool:
            tasks = [pool.submit(use_page) for _ in range(3)]
            try:
                ready.wait()
                self.assertEqual(self.kv.references[self.a.key], 4)
                first.release()
                self.assert_live(1, self.size)
            finally:
                finish.set()
            self.assertEqual([task.result(timeout=5) for task in tasks], [self.a] * 3)
        self.assertEqual(self.store.profile_snapshot()["resolve_manifest_hits"], 3)
        self.assert_live(0, 0)
        self.assertFalse(any(self.kv.references.values()))

    def test_release_detaches_before_rpc_and_retry_cannot_erase_new_holder(self):
        first = self.store.resolve_snapshot(["a"]).retain("a")

        def fail(keys):
            self.assert_live(0, 0)
            raise TimeoutError(keys)

        with patch.object(self.kv, "decrease_refs", side_effect=fail), self.assertRaises(IncompleteRelease):
            first.release()
        with self.store.resolve_snapshot(["a"]).retain("a"):
            first.release()
            self.assert_live(1, self.size)
            self.assertEqual(self.kv.references[self.a.key], 1)
        self.assert_live(0, 0)

    def test_failed_live_hit_never_masks_missing_shards_or_failed_directory(self):
        for key in (self.a.key, self.key):
            first = self.store.resolve_snapshot(["a"]).retain("a")
            stale = self.store.resolve_snapshot(["a"])
            original = self.kv.values.pop(key)
            with self.assertRaises(PrefixUnavailableError):
                stale.retain("a")
            self.assert_live(0, 0)
            self.kv.values[key] = original
            with self.store.resolve_snapshot(["a"]).retain("a"):
                first.release()
                self.assert_live(1, self.size)
                with patch.object(self.store, "_present", side_effect=TimeoutError), self.assertRaises(TimeoutError):
                    self.store.resolve_snapshot(["a"]).retain("a")
                self.assert_live(0, 0)
            self.assertFalse(any(self.kv.references.values()))

    def test_permission_failure_on_local_hit_invalidates_without_returning_a_ref(self):
        with self.store.resolve_snapshot(["a"]).retain("a"):
            snapshot = self.store.resolve_snapshot(["a"])
            with patch.object(self.kv, "increase_refs", side_effect=PermissionError("denied")):
                with self.assertRaises(PermissionError):
                    snapshot.retain("a")
            self.assertEqual(self.kv.references[self.a.key], 1)
            self.assert_live(0, 0)
        self.assertFalse(any(self.kv.references.values()))

    def test_conflicting_snapshots_are_not_silently_rebound(self):
        first = self.store.resolve_snapshot(["a"])
        record = json.loads(self.kv.values[self.key])
        record["shards"]["kv"] = self.b.to_dict()
        self.kv.values[self.key] = json.dumps(record).encode()
        second = self.store.resolve_snapshot(["a"])
        with first.retain("a"):
            with self.assertRaises(CommitConflict):
                second.retain("a")
            self.assert_live(0, 0)
            self.assertEqual(self.kv.references[self.b.key], 0)
            with self.assertRaises(PrefixUnavailableError):
                first.retain("a")
            with self.store.resolve_snapshot(["a"]).retain("a") as current:
                self.assertEqual(current["kv"], self.b)
        self.assertFalse(any(self.kv.references.values()))

    def test_strong_resolve_detects_loss_and_cleanup_fences_inflight_retain(self):
        with self.store.resolve_snapshot(["a"]).retain("a"):
            data = self.kv.values.pop(self.key)
            self.assertEqual(self.store.resolve(["a"]), [None])
            self.assert_live(0, 0)
            self.kv.values[self.key] = data
        prior = self.store.resolve_snapshot(["a"])
        original = self.store._present

        def invalidate(reader, keys):
            self.store.purge_offline([])
            return original(reader, keys)

        with patch.object(self.store, "_present", side_effect=invalidate), self.assertRaises(PrefixUnavailableError):
            prior.retain("a")
        self.assertFalse(any(self.kv.references.values()))
        self.assert_live(0, 0)
        with self.store.resolve_snapshot(["a"]).retain("a"):
            self.store.purge_offline([])
            self.assert_live(0, 0)
            with self.assertRaises(PrefixUnavailableError):
                prior.retain("a")

    def test_directory_queries_count_splits_without_counting_negative_gets(self):
        missing = [f"missing-{i}" for i in range(1000)]
        self.store.resolve_snapshot(["a", *missing])
        stats = self.store.profile_snapshot()
        self.assertEqual((stats["resolve_manifest_fetch_keys"], stats["resolve_manifest_fetch_calls"]), (1001, 2))
        self.assertEqual((stats["resolve_manifest_get_keys"], stats["resolve_manifest_get_calls"]), (1, 1))


class BatchedHandoffTest(unittest.TestCase):
    def setUp(self):
        self.kv = GroupMemoryKV()
        self.p = HiSparseStore(self.kv, 8192, profile=True)
        self.d = HiSparseStore(self.kv, 8192, profile=True)

    def prepare(self, count=4):
        self.root = self.p.private_request()
        self.entries = {}
        for i in range(count):
            owner = self.p.private_request()
            ref = owner.put("row", bytes([i % 256]))
            self.entries[str(i)] = (owner, {"kv": ref, "alias": ref}, {"part": i})
        self.owners = {t: o for t, (o, _, _) in self.entries.items()}

    def open(self):
        self.p.seal_handoffs(self.entries, parent_ticket="request")
        self.root.seal_handoff("request", {}, {"children": list(self.entries)})
        self.root_claim = self.d.claim_handoff("request", "D")

    def children(self):
        return self.d.claim_handoffs(self.entries, "D", parent_ticket="request")

    def finish(self, adopted):
        self.root_claim.ack()
        self.root.finish_handoff("request")
        with patch.object(self.p, "_owner_records", wraps=self.p._owner_records) as records:
            self.p.finish_adopted_handoffs(self.owners)
        self.assertEqual(records.call_count, 1)
        self.p.finish_adopted_handoffs(self.owners)
        for hold in adopted.values():
            hold.release()
        self.p.purge_handoffs_offline([*self.entries, "request"])
        self.assertFalse(any(self.kv.references.values()))
        self.assertFalse(self.kv.values)

    def test_group_nx_single_lookup_each_phase_and_independent_release(self):
        self.prepare(256)
        self.open()
        self.assertEqual([len(group) for group in self.kv.groups], [256, 256])
        with patch.object(self.d, "_owner_records", wraps=self.d._owner_records) as records:
            claims = self.children()
            self.assertEqual(records.call_count, 1)
            self.assertEqual(len(records.call_args.args), 3 * len(claims))
            with patch.object(self.kv, "increase_refs", wraps=self.kv.increase_refs) as holds:
                adopted = self.d.adopt_handoffs(claims.values())
                self.assertEqual(holds.call_count, 1)
                self.assertEqual(len(holds.call_args.args[0]), len(claims))
            self.assertEqual(records.call_count, 2)
        self.assertEqual([len(group) for group in self.kv.groups], [256] * 4)
        self.assertEqual(self.d.profile_snapshot()["handoff_group_sets"], 2)
        self.assertEqual(self.p.profile_snapshot()["handoff_offer_sets"], 257)
        self.assertEqual(list(adopted), list(self.entries))
        self.assertFalse(self.kv.reads)
        adopted["1"].release()
        self.assertEqual(self.p.handoff_status("1"), "released")
        with adopted["2"].store.acquire_read(adopted["2"].shards["kv"]) as lease:
            self.assertEqual(bytes(lease.view), bytes([2]))
        self.finish(adopted)

    def test_drained_group_merges_reference_and_delete_phases(self):
        self.prepare(256)
        self.open()
        held = self.d.adopt_handoffs(self.children().values())
        with patch.object(self.kv, "decrease_refs", wraps=self.kv.decrease_refs) as drop, \
                patch.object(self.kv, "delete", wraps=self.kv.delete) as delete:
            self.d.release_adopted_handoffs(held.values())
            self.d.release_adopted_handoffs(held.values())
        self.assertEqual(drop.call_count, 1)
        self.assertEqual(len(drop.call_args.args[0]), 256)
        self.assertEqual([len(c.args[0]) for c in delete.call_args_list], [256, 512, 256, 256])
        self.assertEqual(len(self.kv.groups[-1]), 256)
        self.assertEqual(self.d.profile_snapshot()["handoff_release_scopes"], 256)
        self.finish(held)

    def test_offline_purge_bounds_groups_and_checks_the_whole_group_before_cleanup(self):
        self.prepare(256)
        self.open()
        held = self.d.adopt_handoffs(self.children().values())
        self.root_claim.ack()
        self.root.finish_handoff("request")
        self.p.finish_adopted_handoffs(self.owners)
        held["0"].release()
        previous = dict(self.kv.values)
        with self.assertRaises(BufferError):
            self.p.purge_handoffs_offline(["missing", "request", "0", "1"])
        self.assertEqual(previous, self.kv.values)
        self.d.release_adopted_handoffs(held.values())
        with patch.object(self.p, "_owner_records", wraps=self.p._owner_records) as records, \
                patch.object(self.kv, "delete", wraps=self.kv.delete) as delete:
            self.p.purge_handoffs_offline(iter([*held, "request", "0", "request"]))
        self.assertEqual([len(c.args) for c in records.call_args_list], [512, 256, 2, 1])
        self.assertEqual(delete.call_count, 4)
        self.assertEqual(self.p.profile_snapshot()["handoff_purge_batches"], 2)
        self.assertEqual(self.p.profile_snapshot()["handoff_purge_scopes"], 257)
        self.assertFalse(self.kv.values)

    def test_offline_purge_recovers_partial_journals_controls_and_final_cleanup(self):
        self.prepare()
        self.open()
        held = self.d.adopt_handoffs(self.children().values())
        self.root_claim.ack()
        self.root.finish_handoff("request")
        self.p.finish_adopted_handoffs(self.owners)
        self.d.release_adopted_handoffs(held.values())
        tickets = [*held, "request"]
        self.kv.fail_write = self.p._key("handoff-gc", "1")
        with self.assertRaises(TimeoutError):
            self.p.purge_handoffs_offline(tickets)
        self.assertTrue(all(self.kv.exist([self.p._key("handoff-owner", t) for t in tickets])))
        self.kv.fail_delete = self.p._key("handoff-gate", "1")
        with self.assertRaises(RuntimeError):
            self.p.purge_handoffs_offline(tickets)
        keys = [self.p._key("handoff-gc", t) for t in tickets]
        self.assertTrue(all(self.kv.exist(keys)))
        self.assertNotIn(self.p._key("handoff-owner", "0"), self.kv.values)
        self.assertNotIn(self.owners["0"].store._retired_key, self.kv.values)
        restarted = HiSparseStore(self.kv, 8192)
        data = self.kv.values[keys[0]]
        self.kv.values[keys[0]] = json.dumps({"fence": keys[2], "retired": keys[1]}).encode()
        with self.assertRaises(CommitConflict):
            restarted.purge_handoffs_offline(tickets)
        self.kv.values[keys[0]] = data
        self.kv.fail_delete = keys[2]
        with self.assertRaises(RuntimeError):
            restarted.purge_handoffs_offline(tickets)
        self.assertEqual(set(self.kv.values), set(keys[2:]))
        restarted.purge_handoffs_offline(tickets)
        restarted.purge_handoffs_offline(tickets)
        self.assertFalse(self.kv.values)

    def test_group_release_waits_for_drain_and_retries_failed_stages(self):
        self.prepare()
        self.open()
        held = self.d.adopt_handoffs(self.children().values())
        with self.assertRaises(ValueError):
            self.p.release_adopted_handoffs(held.values())
        with self.assertRaises(ValueError):
            self.d.release_adopted_handoffs([held["0"], held["0"]])
        with held["3"].store.acquire_read(held["3"].shards["kv"]):
            with self.assertRaises(BufferError):
                self.d.release_adopted_handoffs(held.values())
            with held["1"].store.acquire_read(held["1"].shards["kv"]) as lease:
                self.assertEqual(bytes(lease.view), b"\x01")
        drop = self.kv.decrease_refs

        def partial(keys):
            drop(keys[:-1])
            return keys[-1:]

        with patch.object(self.kv, "decrease_refs", side_effect=partial), self.assertRaises(IncompleteRelease):
            self.d.release_adopted_handoffs(held.values())
        self.assertEqual(sum(self.kv.references.values()), 1)
        self.assertTrue(all(self.kv.exist([h.shards["kv"].key for h in held.values()])))
        for failure in (held["2"].shards["kv"].key, ".intent."):
            self.kv.fail_delete = failure
            with self.assertRaises(RuntimeError):
                self.d.release_adopted_handoffs(held.values())
            self.assertFalse(any(self.kv.references.values()))
        self.kv.fail_write = "handoff."
        with self.assertRaises(TimeoutError):
            self.d.release_adopted_handoffs(held.values())
        held["0"].release()
        self.d.release_adopted_handoffs(held.values())
        self.finish(held)

    def test_partial_gate_and_receipt_responses_recover_without_repinning(self):
        self.prepare()
        self.open()
        self.kv.fail_write = self.d._key("handoff-gate", "1")
        with self.assertRaises(TimeoutError):
            self.children()
        self.assertEqual(self.p.handoff_status("1"), "claimed")
        self.assertEqual(self.p.handoff_status("2"), "offered")
        claims = self.children()
        self.kv.fail_before_write = self.d._key("handoff-end", "2")
        with self.assertRaises(TimeoutError):
            self.d.adopt_handoffs(claims.values())
        with self.assertRaises(BufferError):
            self.p.finish_adopted_handoffs(self.owners)
        self.assertTrue(all(c.adoption_started and c.adoption_pending for c in claims.values()))
        with self.assertRaises(CommitConflict):
            claims["0"].abort()
        claims["0"].adopt()
        self.assertTrue(claims["0"].adoption_started)
        self.assertFalse(claims["0"].adoption_pending)
        first = self.d.adopt_handoffs(claims.values())
        self.assertEqual(self.d.adopt_handoffs(claims.values()), first)
        self.assertEqual(set(self.kv.references.values()), {1})
        self.finish(first)

    def test_group_provider_rejects_partially_existing_nx_keys(self):
        self.prepare()
        self.open()
        self.kv.fail_write = self.d._key("handoff-gate", "2")
        with self.assertRaises(TimeoutError):
            self.children()
        with patch.object(self.kv, "set_immutable_group", side_effect=RuntimeError("existing NX keys")):
            claims = self.children()
            with self.assertRaisesRegex(RuntimeError, "existing NX keys"):
                self.d.adopt_handoffs(claims.values())
        self.assertEqual(self.d.profile_snapshot()["handoff_repair_sets"], 1)
        self.finish(self.d.adopt_handoffs(claims.values()))

    def test_group_claim_needs_exact_root_and_all_owners(self):
        self.prepare()
        self.open()
        with self.assertRaises(ValueError):
            self.d.claim_handoffs(["1", "1"], "D", parent_ticket="request")
        with self.assertRaises(ValueError):
            self.d.claim_handoffs([str(i) for i in range(257)], "D", parent_ticket="request")
        with self.assertRaises(CommitConflict):
            self.d.claim_handoffs(self.owners, "D", parent_ticket="absent")
        with self.assertRaises(CommitConflict):
            self.d.claim_handoffs(self.owners, "other", parent_ticket="request")
        with self.assertRaises(KeyError):
            self.d.claim_handoffs(["1", "missing"], "D", parent_ticket="request")
        self.assertEqual(self.p.handoff_status("1"), "offered")
        claims = self.children()
        with self.assertRaises(ValueError):
            self.d.adopt_handoffs([claims["1"], claims["1"]])
        with self.assertRaises(ValueError):
            self.p.adopt_handoffs(claims.values())
        with self.assertRaises(ValueError):
            self.d.adopt_handoffs([self.root_claim, claims["1"]])
        with self.assertRaises(ValueError):
            self.d.finish_adopted_handoffs(self.owners)
        self.finish(self.d.adopt_handoffs(claims.values()))

    def test_concurrent_overlapping_claims_and_adoptions_are_idempotent(self):
        self.prepare(12)
        self.open()

        def work(i):
            order = list(self.owners)
            if i % 2:
                order.reverse()
            claims = self.d.claim_handoffs(order, "D", parent_ticket="request")
            return self.d.adopt_handoffs(claims.values())

        with ThreadPoolExecutor(4) as pool:
            results = list(pool.map(work, range(8)))
        for other in results[1:]:
            self.assertEqual(results[0], other)
        self.assertEqual(set(self.kv.references.values()), {1})
        self.finish(results[0])

    def test_failed_partial_logical_pin_drops_every_group_and_retries(self):
        self.prepare()
        self.open()
        claims = self.children()

        def partial(keys):
            self.kv.references.update(keys[:-1])
            return keys[-1:]

        with patch.object(self.kv, "increase_refs", side_effect=partial):
            with self.assertRaises(PrefixUnavailableError):
                self.d.adopt_handoffs(claims.values())
        self.assertFalse(any(self.kv.references.values()))
        self.assertFalse(any(c.adoption_started for c in claims.values()))
        ref = claims["2"].shards["kv"]
        saved = self.kv.values.pop(ref.key)
        with self.assertRaises(PrefixUnavailableError):
            self.d.adopt_handoffs(claims.values())
        self.assertFalse(any(self.kv.references.values()))
        self.kv.values[ref.key] = saved
        self.finish(self.d.adopt_handoffs(claims.values()))

    def test_partial_freeze_replayed_by_each_original_source(self):
        self.prepare()
        self.kv.fail_before_write = self.owners["1"].store._fence_key
        with self.assertRaises(TimeoutError):
            self.p.seal_handoffs(self.entries, parent_ticket="request")
        for ticket, owner in self.owners.items():
            self.assertTrue(owner.cancel_handoff(ticket))
            owner.finish_handoff(ticket)
        self.p.purge_handoffs_offline(self.owners)
        self.assertFalse(self.kv.values)

    def test_parallel_seal_drains_submissions_on_failure(self):
        self.prepare()
        self.kv.fail_write = self.p._key("handoff-offer", "1")
        with ThreadPoolExecutor(2) as pool:
            with self.assertRaises(TimeoutError):
                self.p.seal_handoffs(self.entries, parent_ticket="request", executor=pool)
            self.assertTrue(all(self.p.handoff_status(k) == "offered" for k in self.owners))
            self.p.seal_handoffs(self.entries, parent_ticket="request", executor=pool)
        self.root.seal_handoff("request", {}, {})
        self.root_claim = self.d.claim_handoff("request", "D")
        self.finish(self.d.adopt_handoffs(self.children().values()))

    def test_large_single_source_dependency_tree_and_auth_batches(self):
        owner = self.p.private_request()
        refs = {str(i): owner.put(str(i), b"x") for i in range(10001)}
        owner.seal_handoff("request", refs, {})
        links = self.kv.dependencies[self.p._key("handoff-offer", "request")]
        self.assertEqual(len(links), 2)
        self.assertEqual(sorted(len(self.kv.dependencies[key]) for key in links), [1, 10000])
        self.assertEqual({r.key for r in refs.values()}, set().union(*(self.kv.dependencies[k] for k in links)))
        with patch.object(self.kv, "increase_refs", wraps=self.kv.increase_refs) as holds:
            adopted = self.d.claim_handoff("request", "D").adopt()
            self.assertEqual([len(call.args[0]) for call in holds.call_args_list], [10000, 1])
        owner.finish_handoff("request")
        with patch.object(self.kv, "decrease_refs", wraps=self.kv.decrease_refs) as drop:
            adopted.release()
            self.assertEqual([len(call.args[0]) for call in drop.call_args_list], [10000, 1])
        self.p.purge_handoffs_offline(["request"])
        self.assertFalse(self.kv.values)
        self.assertFalse(any(self.kv.references.values()))

    def test_lost_dependency_response_recovered_by_restored_producer(self):
        owner = self.p.private_request()
        refs = {str(i): owner.put(str(i), b"x") for i in range(5)}
        with patch("yr.datasystem.hisparse._NATIVE_GET_LIMIT", 3):
            self.kv.fail_write = "handoff-link"
            with self.assertRaises(TimeoutError):
                owner.seal_handoff("request", refs, {})
            resumed = self.p.private_request(owner.secret)
            self.assertTrue(resumed.cancel_handoff("request"))
            resumed.finish_handoff("request")
            self.p.purge_handoffs_offline(["request"])
        self.assertFalse(self.kv.values)

    def test_opt_in_commit_reuse_checks_original_identity_owner_and_length(self):
        with patch.dict("os.environ", HISPARSE_PRIVATE_DATA_RECEIPT="1", HISPARSE_PD_REUSE_COMMIT="1"):
            self.p = HiSparseStore(self.kv, 8192, profile=True, integrity_mode="standard", expected_owner_id="owner")
            self.d = HiSparseStore(self.kv, 8192, integrity_mode="standard", expected_owner_id="owner")
        self.prepare(6)
        _, refs, _ = self.entries["1"]
        duplicate = replace(refs["kv"])
        refs.update(kv=duplicate, alias=duplicate)
        with patch.object(self.kv, "get_object_locations", return_value=[(1, ["other"])] * 6):
            with self.assertRaisesRegex(RuntimeError, "fixed owner"):
                self.p.seal_handoffs(self.entries, parent_ticket="request")
        with patch.object(self.kv, "get_object_locations", return_value=[(2, ["owner"])] * 6):
            with self.assertRaises(CommitConflict):
                self.p.seal_handoffs(self.entries, parent_ticket="request")
        self.kv.reads.clear()
        self.open()
        stats = self.p.profile_snapshot()
        self.assertEqual(stats["handoff_reused_commit_bytes"], 5)
        self.assertEqual(stats["handoff_reverified_bytes"], 1)
        self.assertEqual(self.kv.reads, [duplicate.key])
        self.finish(self.d.adopt_handoffs(self.children().values()))
        self.assertTrue(all(o.store._verified_writes is None for o in self.owners.values()))

    def test_opt_in_never_reuses_unknown_write_or_discarded_op(self):
        with patch.dict("os.environ", HISPARSE_PRIVATE_DATA_RECEIPT="1", HISPARSE_PD_REUSE_COMMIT="1"):
            root = HiSparseStore(self.kv, 8192, integrity_mode="standard", expected_owner_id="owner")
        owner = root.private_request()
        old = owner.put("old", b"abc")
        owner.discard(old)
        self.assertFalse(owner.store._verified_writes)
        self.kv.fail_write = ".m.data3."
        with self.assertRaises(TimeoutError):
            owner.put("r", b"test")
        ref = owner.store.query_commit("r")
        self.kv.values[ref.key] = b"bad!"
        with self.assertRaises(CommitConflict):
            owner.seal_handoff("q", {"r": ref}, {})
        self.kv.values[ref.key] = b"test"
        owner.close()
        self.assertFalse(self.kv.values)


class AdoptedHandoffTest(unittest.TestCase):
    def setUp(self):
        self.kv = MemoryKV()
        self.p = HiSparseStore(self.kv, 16)
        self.d = HiSparseStore(self.kv, 16)
        self.source = self.p.private_request()
        self.ref = self.source.put("kv", b"abcd")
        self.stray = self.source.put("other", b"def")

    def claim(self):
        self.source.seal_handoff("ticket", {"0/kv": self.ref, "alias": self.ref}, {"rows": 2})
        return self.d.claim_handoff("ticket", "D")

    def test_adopt_transfers_cleanup_without_reading_data_or_copying(self):
        producer_guard = self.source.store.acquire_cached_read_guard(self.ref)
        with self.assertRaises(BufferError):
            self.claim()
        producer_guard.release()
        claim = self.claim()
        self.kv.reads.clear()
        payload = self.kv.values[self.ref.key]
        guard = claim.store.acquire_cached_read_guard(self.ref)
        held = claim.adopt()
        self.assertIs(held, claim.adopt())
        self.assertIs(held.store, claim.store)
        self.assertIs(held, self.d.claim_handoff("ticket", "D").adopt())
        self.assertEqual(held.metadata, {"rows": 2})
        self.assertFalse(claim.adoption_pending)
        self.assertEqual({k for k, n in self.kv.references.items() if n}, {self.ref.key})
        self.assertEqual(self.p.handoff_status("ticket"), "adopted")
        self.assertEqual(self.kv.references[self.ref.key], 1)
        self.assertEqual(self.kv.references[self.stray.key], 0)
        self.assertFalse(self.kv.reads)
        self.assertIs(payload, self.kv.values[self.ref.key])
        with self.assertRaises(CommitConflict):
            HiSparseStore(self.kv, 16).claim_handoff("ticket", "D")
        for action in (claim.ack, claim.abort):
            with self.assertRaises(CommitConflict):
                action()
        self.assertFalse(self.source.cancel_handoff("ticket"))
        self.source.finish_handoff("ticket")
        self.source.finish_handoff("ticket")
        self.p.private_request(self.source.secret).finish_handoff("ticket")
        with self.assertRaises(BufferError):
            self.p.purge_handoffs_offline(["ticket"])
        with self.assertRaises(BufferError):
            held.release()
        guard.release()
        self.assertFalse(hasattr(held.store, "put"))
        with self.assertRaises(ValueError):
            held.store.acquire_read(self.stray)
        with held.store.acquire_read(held.shards["0/kv"]) as lease:
            self.assertEqual(bytes(lease.view), b"abcd")
            with self.assertRaises(BufferError):
                held.release()
        held.release()
        held.release()
        self.assertFalse(any(self.kv.references.values()))
        self.assertEqual(self.p.handoff_status("ticket"), "released")
        with self.assertRaises(ValueError):
            held.store.acquire_read(self.ref)
        self.p.purge_handoffs_offline(["ticket"])
        self.p.purge_handoffs_offline(["ticket"])
        self.assertFalse(self.kv.values)

    def test_adopt_retries_end_and_retirement_without_repinning(self):
        claim = self.claim()
        self.kv.fail_before_write = "handoff-end"
        with self.assertRaises(TimeoutError):
            claim.adopt()
        self.assertTrue(claim.adoption_pending)
        with self.assertRaises(BufferError):
            self.source.finish_handoff("ticket")
        with self.assertRaises(CommitConflict):
            claim.abort()
        self.kv.fail_write = "handoff-end"
        with self.assertRaises(TimeoutError):
            claim.adopt()
        self.source.finish_handoff("ticket")
        held = claim.adopt()
        self.assertEqual(self.kv.references[self.ref.key], 1)
        self.kv.fail_delete = self.ref.key
        with self.assertRaises(RuntimeError):
            held.release()
        with self.assertRaises(ValueError):
            held.store.acquire_read(self.ref)
        self.kv.fail_write = "handoff."
        with self.assertRaises(TimeoutError):
            held.release()
        held.release()
        self.assertEqual(self.p.handoff_status("ticket"), "released")
        self.assertFalse(any(self.kv.references.values()))
        self.p.purge_handoffs_offline(["ticket"])
        self.assertFalse(self.kv.values)

    def test_partial_logical_release_retries_only_remaining_keys(self):
        self.source.seal_handoff("two", {"one": self.ref, "two": self.stray}, {})
        held = self.d.claim_handoff("two", "D").adopt()
        drop = self.kv.decrease_refs

        def partial(keys):
            drop(keys[:1])
            return keys[1:]

        with patch.object(self.kv, "decrease_refs", side_effect=partial):
            with self.assertRaises(IncompleteRelease):
                held.release()
        self.assertTrue(all(self.kv.exist([self.ref.key, self.stray.key])))
        self.assertEqual(sum(self.kv.references.values()), 1)
        held.release()
        self.assertFalse(any(self.kv.references.values()))
        self.source.finish_handoff("two")
        self.p.purge_handoffs_offline(["two"])
        self.assertFalse(self.kv.values)

    def test_snapshot_fence_mismatch_rejects_adoption(self):
        claim = self.claim()
        key = self.source.store._fence_key
        saved = self.kv.values[key]
        self.kv.values[key] = b'{"state":"sealed"}'
        with self.assertRaises(CommitConflict):
            claim.adopt()
        self.assertFalse(claim.adoption_pending)
        self.kv.values[key] = saved
        claim.abort()
        self.source.finish_handoff("ticket")

    def test_adoption_fails_closed_before_decision(self):
        claim = self.claim()
        self.kv.values.pop(self.ref.key)
        with self.assertRaises(PrefixUnavailableError):
            claim.adopt()
        self.assertFalse(claim.adoption_pending)
        self.assertEqual(self.p.handoff_status("ticket"), "claimed")
        self.assertFalse(any(self.kv.references.values()))
        self.kv.values[self.ref.key] = b"abcd"
        claim.abort()
        with self.assertRaises(CommitConflict):
            claim.adopt()
        self.source.finish_handoff("ticket")
        self.p.purge_handoffs_offline(["ticket"])
        self.assertFalse(self.kv.values)

    def test_receiver_authority_cannot_be_inherited_or_reopened(self):
        claim = self.claim()
        with patch.object(claim._registry, "_pid", -1):
            for action in (claim.adopt, claim.abort, lambda: self.d.claim_handoff("ticket", "D")):
                with self.assertRaisesRegex(RuntimeError, "fork"):
                    action()
        held = claim.adopt()
        with patch.object(claim._registry, "_pid", -1):
            with self.assertRaisesRegex(RuntimeError, "fork"):
                held.release()
        held.release()
        with self.assertRaises(CommitConflict):
            claim.adopt()

    def test_concurrent_adopt_and_receiver_first_release(self):
        claim = self.claim()
        with ThreadPoolExecutor(4) as pool:
            handles = list(pool.map(lambda _: claim.adopt(), range(8)))
            self.assertEqual(len(set(handles)), 1)
            self.assertEqual(self.kv.references[self.ref.key], 1)
            list(pool.map(lambda held: held.release(), handles))
        self.assertFalse(any(self.kv.references.values()))
        self.source.finish_handoff("ticket")
        self.p.purge_handoffs_offline(["ticket"])
        self.assertFalse(self.kv.values)

    def test_pending_private_read_blocks_release(self):
        held = self.claim().adopt()
        started, resume = threading.Event(), threading.Event()
        self.kv.delay_reads = started, resume
        with ThreadPoolExecutor(1) as pool:
            read = pool.submit(held.store.acquire_read, self.ref)
            try:
                self.assertTrue(started.wait(3))
                self.source.finish_handoff("ticket")
                with self.assertRaises(BufferError):
                    held.release()
            finally:
                resume.set()
            read.result(timeout=3).release()
        held.release()

    def test_worker_prepare_is_limited_to_claim_and_drained_on_release(self):
        kv = PackedKV()
        kv.supports_exact_packed_intervals = lambda: True
        kv.supports_worker_read = lambda: True
        kv.prepare_worker_intervals = Mock()
        kv.release_worker_intervals = Mock()
        root = HiSparseStore(kv, 16, worker_read={"preauthorize": True}, integrity_mode="standard")
        req = root.private_request()
        ref, other = req.put("x", b"abc"), req.put("y", b"def")
        req.seal_handoff("worker", {"kv": ref}, {})
        claim = root.claim_handoff("worker", "decode")
        read = claim.store
        self.assertTrue(read.worker_read_enabled and read.worker_preauthorize)
        for operation in (read.prepare_worker_reads, read.release_worker_reads):
            with self.assertRaises(ValueError):
                operation([ref, other])
        self.assertEqual(read.prepare_worker_reads([ref]), 1)
        extra = root.put("public", b"abc")
        self.assertEqual(root.prepare_worker_reads([extra]), 1)
        held = claim.adopt()
        req.finish_handoff("worker")
        held.release()
        kv.release_worker_intervals.assert_called_once_with([ref.key])
        self.assertEqual(root.worker_read_stats()["live_keys"], 1)
        root.release_worker_reads()
        with self.assertRaises(ValueError):
            read.prepare_worker_reads([ref])


class HiSparseTest(unittest.TestCase):
    def setUp(self):
        self.kv = MemoryKV()
        self.store = HiSparseStore(self.kv, 8)

    def test_registered_host_fill_uses_existing_slab_and_scoped_ref(self):
        provider = HostCacheProvider(self.kv)
        store = HiSparseStore(self.kv, 8, host_cache_provider=provider, profile=True)
        slab = bytearray(b"........")
        registration = store.register_host_cache(slab)
        self.assertIs(provider.slab, slab)
        self.assertEqual(registration.capacity_bytes, len(slab))
        req = store.private_request()
        ref = req.put("tail", b"KV")
        with self.assertRaises(ValueError):
            store.read_into_host_cache(ref, registration, 2)
        other_store = HiSparseStore(self.kv, 8, host_cache_provider=provider)
        with self.assertRaisesRegex(ValueError, "another session"):
            other_store.read_into_host_cache(ref, registration, 2)
        self.assertEqual(req.store.read_into_host_cache(ref, registration, 2), 2)
        self.assertEqual(slab, b"..KV....")
        self.assertEqual(store.profile_snapshot()["host_cache_registered_bytes"], 2)
        self.assertNotIn("materializations", store.profile_snapshot())
        self.assertEqual(self.kv.reads, [])
        self.assertEqual(store.window_used, 0)
        registration.close()
        registration.close()
        provider.handle.close.assert_called_once()
        with self.assertRaisesRegex(RuntimeError, "closed"):
            req.store.read_into_host_cache(ref, registration, 2)
        req.close()

    def test_registered_host_stats_are_sanitized_and_closed_registration_is_acknowledged(self):
        provider = HostCacheProvider(self.kv)
        store = HiSparseStore(self.kv, 8, host_cache_provider=provider)
        reg = store.register_host_cache(bytearray(8))
        raw = dict(registered_rails=2, registered_segments=1, unexpected_descriptor=b"x", registrations=1, unregisters=1,
                   owner_fill_calls=2, owner_fill_rpc_ns=100, owner_zero_length_cqes=1,
                   quarantined=False, rail_profile={"rail_0": {"posted_wrs": 2, "cookie": 123}, "eth0": {}})
        provider.handle.stats = Mock(return_value=raw)
        reg.close()
        observed = reg.stats()
        self.assertEqual(observed, dict(registered_rails=2, registered_segments=1, registrations=1, unregisters=1, quarantined=False,
                                        owner_fill_calls=2, owner_fill_rpc_ns=100, owner_zero_length_cqes=1,
                                        rail_profile={"rail_0": {"posted_wrs": 2}}))
        observed["rail_profile"]["rail_0"].clear()
        self.assertEqual(reg.stats()["rail_profile"]["rail_0"]["posted_wrs"], 2)
        reg = store.register_host_cache(bytearray(8))
        provider.handle.close.return_value = False
        with self.assertRaises(HostCacheDrainError):
            reg.close()
        with self.assertRaises(HostCacheDrainError):
            reg.close()
        provider.handle.close.assert_called_once()

    def test_registered_host_slot_rejects_unverified_results_and_releases_budget(self):
        provider = HostCacheProvider(self.kv)
        store = HiSparseStore(self.kv, 4, host_cache_provider=provider, profile=True)
        with self.assertRaises(NotImplementedError):
            self.store.register_host_cache(bytearray(4))
        for bad_slab in (b"1234", bytearray()):
            with self.assertRaises(ValueError):
                store.register_host_cache(bad_slab)
        ref = store.put("a", b"abc")
        reg = store.register_host_cache(bytearray(9))
        with self.assertRaises(ValueError):
            store.read_into_host_cache(ref, reg, -1)
        with self.assertRaises(ValueError):
            store.read_into_host_cache(ref, reg, 7)
        for visible in (1, 3):
            with self.subTest(visible=visible), patch.object(provider.handle, "fill", return_value=visible):
                with self.assertRaisesRegex(ValueError, "length or checksum"):
                    store.read_into_host_cache(ref, reg, 3)
            self.assertEqual(store.window_used, 0)
        with patch.object(provider.handle, "fill", side_effect=KeyError("verified source unavailable")):
            with self.assertRaises(KeyError):
                store.read_into_host_cache(ref, reg, 3)
        self.assertEqual(store.read_into_host_cache(ref, reg, 6), 3)
        self.assertEqual(store.profile_snapshot()["host_cache_registered_failures"], 3)
        reg.close()

    def test_registered_host_fill_holds_slot_window_and_snapshot(self):
        provider = HostCacheProvider(self.kv)
        store = HiSparseStore(self.kv, 4, host_cache_provider=provider)
        req = store.private_request()
        allowed, other = req.put("keep", b"KV"), req.put("outside", b"no")
        req.seal_handoff("testreg", {"kv": allowed}, {})
        claim = store.claim_handoff("testreg", "local")
        registration = store.register_host_cache(bytearray(8))
        with self.assertRaisesRegex(ValueError, "outside claimed"):
            claim.store.read_into_host_cache(other, registration, 0)
        started, resume = threading.Event(), threading.Event()
        def delayed(*args):
            started.set()
            if not resume.wait(5):
                raise TimeoutError("registered mock did not resume")
            return provider.fill(*args)
        with patch.object(provider.handle, "fill", side_effect=delayed), ThreadPoolExecutor(1) as pool:
            result = pool.submit(claim.store.read_into_host_cache, allowed, registration, 1)
            try:
                self.assertTrue(started.wait(2))
                with self.assertRaisesRegex(BufferError, "overlapping"):
                    claim.store.read_into_host_cache(allowed, registration, 2)
                with self.assertRaises(BufferError):
                    registration.close()
                with self.assertRaises(BufferError):
                    claim.ack()
                with claim.store.acquire_read(allowed):
                    self.assertEqual(store.window_used, 4)
                    with self.assertRaises(ReadWindowFull):
                        claim.store.read_into_host_cache(allowed, registration, 5)
            finally:
                resume.set()
            self.assertEqual(result.result(2), 2)
        self.assertEqual(store.window_used, 0)
        claim.ack()
        with self.assertRaises(ValueError):
            claim.store.read_into_host_cache(allowed, registration, 0)
        registration.close()
        req.finish_handoff("testreg")

    def test_uncertain_registered_write_retains_guard_slot_and_registration(self):
        provider = HostCacheProvider(self.kv)
        store = HiSparseStore(self.kv, 8, host_cache_provider=provider, profile=True)
        req = store.private_request()
        ref = req.put("a", b"abcd")
        reg = store.register_host_cache(bytearray(8))
        with patch.object(provider.handle, "fill", side_effect=HostCacheDrainError("missing terminal CQE")):
            with self.assertRaises(HostCacheDrainError):
                req.store.read_into_host_cache(ref, reg, 0)
        self.assertEqual(store.window_used, ref.size)
        self.assertEqual(store.profile_snapshot()["host_cache_registered_uncertain"], 1)
        with self.assertRaises(BufferError):
            req.close()
        with self.assertRaises(HostCacheDrainError):
            reg.close()
        with self.assertRaisesRegex(RuntimeError, "quarantined"):
            req.store.read_into_host_cache(ref, reg, 4)
        provider.handle.close.assert_not_called()

    def test_prefill_prefix_and_private_decode(self):
        first = self.store
        ref = first.put("layer-0", b"ABCDEFGH")
        written = first.publish_manifest("prefix", {"kv": ref}, op_id="prefill", required_roles=["kv"])
        second = HiSparseStore(self.kv, 8)
        self.assertEqual([written, None, written], second.resolve(["prefix", "other", "prefix"]))
        with second.retain("prefix") as active:
            self.assertEqual(written, active)
            self.assertEqual(self.kv.references[ref.key], 1)
        active.release()
        self.assertEqual(self.kv.references[ref.key], 0)
        self.assertIn({ref.key}, self.kv.dependencies.values())
        self.assertEqual(second.locations([ref] * 65), [(8, ["owner"])] * 65)
        self.assertEqual(self.kv.reads, [])
        with second.acquire_read(written["kv"]) as lease:
            self.assertEqual(bytes(lease.view[2:4]), b"CD")
            self.assertEqual(second.window_used, 8)
        private = second.private_request()
        tail = private.put("tail:1", b"IJ")
        with private.store.acquire_read(tail) as lease:
            self.assertEqual(bytes(lease.view), b"IJ")
            with self.assertRaises(BufferError):
                private.discard(tail)
        with self.assertRaises(ValueError):
            second.acquire_read(tail)
        with self.assertRaises(ValueError):
            second.publish_manifest("tail", {"kv": tail}, op_id="reject")
        with self.assertRaises(ValueError):
            private.store.publish_manifest("tail", {"kv": tail}, op_id="reject")
        private.close()
        self.assertFalse(self.kv.exist([tail.key])[0])
        self.assertTrue(self.kv.exist([ref.key])[0])
        self.assertEqual(second.window_used, 0)
        self.assertEqual(second.peak_window_bytes, 8)

    def test_cached_read_scope_and_lifetime_without_payload_reads(self):
        parent = self.store
        public = parent.put("prefix", b"logical")
        with parent.acquire_cached_read_guard(public):
            self.assertEqual(parent.window_used, 0)
        source = parent.private_request()
        ref = source.put("kv", b"KV")
        other = source.put("other", b"V")
        with self.assertRaises(ValueError):
            parent.acquire_cached_read_guard(ref)
        guard = source.store.acquire_cached_read_guard(ref)
        with self.assertRaises(BufferError):
            source.close()
        with self.assertRaises(BufferError):
            source.discard(ref)
        guard.release()
        guard.release()
        history_version = source.store.cached_read_version(ref)
        tail_version = source.store.cached_read_version(other)
        source.discard(other)
        self.assertNotEqual(source.store.cached_read_version(other), tail_version)
        self.assertEqual(source.store.cached_read_version(ref), history_version)
        source.seal_handoff("transfer", {"kv": ref}, {})
        with self.assertRaises(RuntimeError):
            source.store.acquire_cached_read_guard(ref)
        claim = parent.claim_handoff("transfer", "decode")
        with self.assertRaises(ValueError):
            claim.store.acquire_cached_read_guard(other)
        with claim.store.acquire_cached_read_guard(ref):
            with self.assertRaises(BufferError):
                claim.ack()
        claim.ack()
        with self.assertRaises(ValueError):
            claim.store.acquire_cached_read_guard(ref)
        self.assertEqual(self.kv.reads, [])

    def test_private_close_reuses_owner_intent_lookup_and_preserves_retry(self):
        for size in (1, 8):
            req = self.store.private_request()
            req.put("op", b"data")
            with patch.object(req.store, "_present", wraps=req.store._present) as lookups:
                self.kv.fail_delete = ".intent."
                with self.assertRaisesRegex(RuntimeError, "partial"):
                    req.close(batch_size=size)
                self.assertEqual([len(call.args[1]) for call in lookups.call_args_list], [1, 2])
            self.assertEqual(list(self.kv.values), [req.store._key("intent", "op")])
            req.close(batch_size=size)
            self.assertFalse(self.kv.values)

    def test_local_tail_requires_live_unsealed_private_scope(self):
        req = self.store.private_request()
        req.store.check_local_access()
        req.close()
        with self.assertRaisesRegex(ValueError, "closed"):
            req.store.check_local_access()
        req = self.store.private_request()
        ref = req.put("page", b"k")
        req.seal_handoff("ticket", {"kv": ref}, {})
        with self.assertRaisesRegex(RuntimeError, "sealed"):
            req.store.check_local_access()
        self.assertTrue(req.cancel_handoff("ticket"))
        req.finish_handoff("ticket")
        with self.assertRaisesRegex(ValueError, "closed"):
            req.store.check_local_access()

    def test_scoped_batch_coalesces_refs_without_crossing_lifetimes(self):
        left, right = self.store.private_request(), self.store.private_request()
        a, b = left.put("op", b"a"), right.put("op", b"b")
        public = self.store.put("op", b"c")
        alias = self.store.private_request(left.secret)
        items = [(left.store, a), (right.store, b), (self.store, public), (alias.store, a)]
        leases = left.store.acquire_scoped_reads(iter(items))
        self.assertEqual([bytes(lease.view) for lease in leases], [b"a", b"b", b"c", b"a"])
        self.assertEqual(self.kv.reads, [a.key, b.key, public.key])
        self.assertEqual(self.store.window_used, 3)
        for private in left, right, alias:
            with self.assertRaises(BufferError):
                private.close()
        leases[0].release()
        self.assertFalse(left.store._active)
        self.assertEqual(self.store.window_used, 3)
        with self.assertRaises(BufferError):
            alias.close()
        for lease in leases:
            lease.release()
        self.assertEqual(self.store.window_used, 0)
        alias.close()
        left.close()
        right.close()

    def test_scoped_batch_rejects_foreign_session_or_invalid_ref_before_fetch(self):
        left, right = self.store.private_request(), self.store.private_request()
        a, b = left.put("op", b"abcd"), right.put("op", b"efghi")
        foreign = HiSparseStore(self.kv, 8)
        for second, error in (((foreign, self.store.put("c", b"c")), ValueError),
                              ((right.store, a), ValueError), ((right.store, b), ReadWindowFull)):
            with self.assertRaises(error):
                left.store.acquire_scoped_reads([(left.store, a), second])
            self.assertEqual(self.store.window_used, 0)
            self.assertFalse(left.store._active)
            self.assertFalse(right.store._active)
        self.assertEqual(self.store.acquire_scoped_reads([]), [])
        right.close()
        with self.assertRaisesRegex(ValueError, "closed"):
            self.store.acquire_scoped_reads([(left.store, a), (right.store, b)])
        left.close()
        self.assertEqual(self.kv.reads, [])

    def test_scoped_batch_rejects_handoff_snapshot_and_required_reader(self):
        req = self.store.private_request()
        allowed, other = req.put("allowed", b"a"), req.put("other", b"b")
        req.seal_handoff("ticket", {"kv": allowed}, {})
        claim = self.store.claim_handoff("ticket", "consumer")
        with self.assertRaises(ValueError):
            self.store.acquire_scoped_reads([(claim.store, other)])
        with self.assertRaisesRegex(RuntimeError, "sealed"):
            self.store.acquire_scoped_reads([(req.store, allowed)])
        direct = HiSparseStore(self.kv, 8, rh2d_mode="required")
        with self.assertRaisesRegex(ValueError, "staged"):
            direct.acquire_scoped_reads([(direct, direct.put("direct", b"x"))])
        with self.assertRaisesRegex(ValueError, "staged"):
            direct.acquire_scoped_sparse_reads([(direct, direct.put("direct", b"x"), [(0, 1)])])
        with self.assertRaisesRegex(ValueError, "staged"):
            self.store.acquire_scoped_sparse_reads([(claim.store, allowed, [(0, 1)])])
        with self.assertRaisesRegex(RuntimeError, "sealed"):
            self.store.acquire_scoped_sparse_reads([(req.store, allowed, [(0, 1)])])
        self.assertFalse(self.kv.reads)
        claim.ack()
        req.finish_handoff("ticket")

    def test_scoped_batch_drops_all_readers_on_bad_payload_and_incomplete_reply(self):
        a, b = self.store.private_request(), self.store.private_request()
        group = [(a.store, a.put("A", b"abc")), (b.store, b.put("B", b"xyz"))]
        for result, error in (([Buffer(b"abc")], RuntimeError), ([Buffer(b"abc"), None], KeyError),
                              ([Buffer(b"abc"), Buffer(b"xzy")], ValueError)):
            with patch.object(self.kv, "get_read_only_buffers", return_value=result):
                with self.assertRaises(error):
                    self.store.acquire_scoped_reads(group)
            self.assertFalse(a.store._active)
            self.assertFalse(b.store._active)
            self.assertEqual(self.store.window_used, 0)
        a.close()
        b.close()

    def test_sync_reader_wakes_prefetch_and_cleans_up_failed_get(self):
        for fail in (False, True):
            req = self.store.private_request()
            row = req.put("r", b"abc")
            if fail:
                del self.kv.values[row.key]
            started, resume = threading.Event(), threading.Event()
            self.kv.delay_reads = (started, resume)
            with ThreadPoolExecutor(2) as pool:
                leader = pool.submit(req.store.acquire_read, row)
                self.assertTrue(started.wait(2))
                waiter = req.store.prefetch(row, executor=pool)
                resume.set()
                for ticket in leader, waiter:
                    if fail:
                        with self.assertRaises(KeyError):
                            ticket.result(timeout=2)
                    else:
                        with ticket.result(timeout=2) as lease:
                            self.assertEqual(bytes(lease.view), b"abc")
            req.close()
            self.assertEqual(self.store.window_used, 0)
        self.assertEqual(len(self.kv.reads), 2)

    def test_batch_reads_share_budget_and_keep_input_order(self):
        store = HiSparseStore(self.kv, 8, profile=True)
        a, b, c = [store.put(k, bytes(k, "ascii") * 3) for k in "abc"]
        get = self.kv.get_read_only_buffers
        with patch.object(self.kv, "get_read_only_buffers", wraps=get) as calls:
            held = store.acquire_read(a)
            with self.assertRaises(ReadWindowFull) as rejected:
                store.acquire_reads([a, c, b])
            self.assertTrue(rejected.exception.window_reservation_failed)
            self.assertEqual(store.window_used, 3)
            self.assertEqual(calls.call_count, 1)
            self.assertEqual(store.acquire_reads([]), [])
            leases = store.acquire_reads(iter([b, a, b]))
            self.assertEqual([bytes(lease.view) for lease in leases], [b"bbb", b"aaa", b"bbb"])
            self.assertEqual([call.args[0] for call in calls.call_args_list], [[a.key], [b.key]])
            self.assertEqual(store.window_used, 6)
            held.release()
            leases[0].release()
            self.assertEqual(store.window_used, 6)
            for lease in leases:
                lease.release()
            self.assertEqual(store.window_used, 0)
        self.assertEqual(store.profile_snapshot()["read_native_calls"], 2)
        self.assertEqual(store.profile_snapshot()["read_batch_reads"], 1)
        stats = store.profile_snapshot()
        self.assertEqual((stats["read_reservations"], stats["read_requested_refs"], stats["read_joined_refs"]),
                         (2, 4, 2))

    def test_profile_counts_prefetch_join_and_fresh_after_last_release(self):
        store = HiSparseStore(self.kv, 8, profile=True)
        ref = store.put("shard", b"kv")
        with store.prefetch(ref, executor=None).result(), store.prefetch(ref, executor=None).result():
            self.assertEqual(store.window_used, 2)
        with store.acquire_read(ref):
            self.assertEqual(store.window_used, 2)
        stats = store.profile_snapshot()
        self.assertEqual((stats["read_reservations"], stats["read_requested_refs"], stats["read_joined_refs"],
                          stats["read_native_calls"]), (3, 3, 1, 2))

    def test_call_scoped_batch_stats_exclude_existing_and_repeated_reads(self):
        store = HiSparseStore(self.kv, 16)
        a, b, c = [store.put(k, k.encode() * 3) for k in "abc"]
        with store.acquire_read(a), patch("yr.datasystem.hisparse._NATIVE_GET_LIMIT", 1):
            leases, stats = store.acquire_reads_with_stats([a, b, c, b])
            self.assertEqual([bytes(s.view) for s in leases], [b"aaa", b"bbb", b"ccc", b"bbb"])
            for lease in leases:
                lease.release()
            self.assertEqual((stats["native_calls"], stats["native_keys"], stats["materialized_bytes"]), (2, 2, 6))
            self.assertGreaterEqual(min(stats["native_ns"], stats["checksum_ns"]), 0)
            self.assertEqual(store.window_used, 3)
        self.assertEqual(store.window_used, 0)

    def test_batch_chunks_fit_native_get_limit(self):
        store = HiSparseStore(self.kv, 8, profile=True)
        shards = [store.put(str(n), bytes([n])) for n in range(5)]
        with patch("yr.datasystem.hisparse._NATIVE_GET_LIMIT", 2):
            leases = store.acquire_reads(shards)
        self.assertEqual([bytes(lease.view) for lease in leases], [bytes([n]) for n in range(5)])
        for lease in leases:
            lease.release()
        stats = store.profile_snapshot()
        self.assertEqual((stats["read_batches"], stats["read_native_keys"], stats["read_native_calls"]), (3, 5, 3))

    def test_private_failed_batch_preserves_concurrent_single_subscriber(self):
        private = self.store.private_request()
        valid = private.put("good", b"AB")
        missing = private.put("bad", b"CD")
        del self.kv.values[missing.key]
        started, resume = threading.Event(), threading.Event()
        self.kv.delay_reads = started, resume
        with ThreadPoolExecutor(2) as executor:
            failed = executor.submit(private.store.acquire_reads, [valid, missing, valid])
            self.assertTrue(started.wait(2))
            other = private.store.prefetch(valid, executor=executor)
            try:
                with self.assertRaises(BufferError):
                    private.close()
            finally:
                resume.set()
            with self.assertRaises(KeyError):
                failed.result(timeout=2)
            with other.result(timeout=2) as lease:
                self.assertEqual(bytes(lease.view), b"AB")
                self.assertEqual(self.store.window_used, valid.size)
                with self.assertRaises(BufferError):
                    private.discard(valid)
        self.assertEqual(self.kv.reads, [valid.key, missing.key])
        self.assertEqual(self.store.window_used, 0)
        private.close()

    def test_batch_integrity_and_incomplete_rpc_release_all_pins(self):
        private = self.store.private_request()
        a, b = private.put("a", b"one"), private.put("b", b"two")
        for result, kind in (([Buffer(b"one"), Buffer(b"bad")], ValueError),
                             ([Buffer(b"one")], RuntimeError), ([Buffer(b"one"), object()], AttributeError)):
            with self.subTest(kind), patch.object(self.kv, "get_read_only_buffers", return_value=result):
                with self.assertRaises(kind):
                    private.store.acquire_reads([a, b])
                self.assertEqual(private.store.window_used, 0)
        with self.assertRaises(ValueError):
            self.store.acquire_reads([a, b])
        private.close()

    def test_snapshot_batch_checks_all_shards_before_read(self):
        source = self.store.private_request()
        a, b = source.put("snapshot", b"one"), source.put("outside", b"two")
        source.seal_handoff("room-batch", {"kv": a}, {})
        claim = HiSparseStore(self.kv, 8).claim_handoff("room-batch", "consumer")
        with self.assertRaises(ValueError):
            claim.store.acquire_reads([a, b])
        with self.assertRaises(ValueError):
            claim.store.acquire_reads_with_stats([a, b])
        self.assertEqual(self.kv.reads, [])
        leases = claim.store.acquire_reads([a, a])
        leases[0].release()
        with self.assertRaises(BufferError):
            claim.ack()
        self.assertEqual(bytes(leases[1].view), b"one")
        leases[1].release()
        claim.ack()
        source.finish_handoff("room-batch")

    def test_commit_replay_lost_acks_and_immutability(self):
        self.kv.fail_write = ".data."
        with self.assertRaises(TimeoutError):
            self.store.put("fixed-op", b"data")
        self.assertIsNone(self.store.query_commit("fixed-op"))
        with self.assertRaises(CommitConflict):
            self.store.put("fixed-op", b"different"[:8])
        self.kv.fail_write = ".receipt."
        with self.assertRaises(TimeoutError):
            self.store.put("fixed-op", b"data")
        ref = self.store.query_commit("fixed-op")
        self.assertEqual(self.store.put("fixed-op", b"data"), ref)
        self.assertEqual(ObjectRef.from_dict(ref.to_dict()), ref)
        with self.assertRaises(ValueError):
            self.store.publish_manifest("page", {"kv": ref}, op_id="rejected", required_roles=["kv", "index"])
        with self.assertRaises(ValueError):
            self.store.publish_manifest("page", {"kv": replace(ref, size=1)}, op_id="bad")
        self.assertEqual(self.store.resolve(["page"]), [None])
        self.kv.fail_write = ".manifest."
        with self.assertRaises(TimeoutError):
            self.store.publish_manifest("page", {"kv": ref}, op_id="publish")
        accepted = self.store.publish_manifest("page", {"kv": ref}, op_id="publish")
        self.assertEqual(self.store.query_commit("publish"), accepted)

    def test_competing_manifests_and_durability(self):
        def publish(op):
            store = HiSparseStore(self.kv, 8, durable=True)
            ref = store.put(op, b"equal")
            return store.publish_manifest("page", {"kv": ref}, op_id="publish-" + op)
        with ThreadPoolExecutor(2) as executor:
            results = list(executor.map(publish, ["a", "b"]))
        self.assertEqual(results[0], results[1])
        self.assertEqual(self.kv.durable_keys, set(self.kv.values))
        store = HiSparseStore(self.kv, 8, durable=True)
        other = store.put("different", b"different"[:8])
        with self.assertRaises(CommitConflict):
            store.publish_manifest("page", {"kv": other}, op_id="conflict")
        self.assertEqual(self.store.resolve(["page"]), [None])
        with self.assertRaises(ValueError):
            HiSparseStore(self.kv, 8, namespace="other", durable=True).acquire_read(other)

    def test_prefix_candidates_elect_one_complete_writer(self):
        roles = ("kv", "index")
        for equal in (True, False):
            with self.subTest(equal=equal):
                barrier = threading.Barrier(2)
                key = str(equal)

                def publish(writer):
                    store = HiSparseStore(self.kv, 8, durable=True)
                    with store.prefix_candidate(key) as candidate:
                        refs = {role: store.put(candidate.shard_id(role), bytes([i + (0 if equal else writer)]))
                                for i, role in enumerate(roles)}
                        barrier.wait(5)
                        winner = candidate.publish(refs, required_roles=roles)
                        return refs, winner, candidate.matches

                with ThreadPoolExecutor(2) as executor:
                    a, b = executor.map(publish, (1, 2))
                self.assertEqual(a[1], b[1])
                self.assertIn(a[1], (a[0], b[0]))
                self.assertEqual(a[2] + b[2], 2 if equal else 1)
                store = HiSparseStore(self.kv, 8, durable=True)
                self.assertEqual(store.resolve([key]), [a[1]])
                op_id = store.prefix_candidate(key).publish_op_id
                self.assertEqual(store.query_commit(op_id), a[1])
                for refs, winner, _ in (a, b):
                    for role, ref in refs.items():
                        live = ref == winner[role]
                        self.assertEqual(store.query_commit(ref.op_id), ref if live else None)
                        self.assertEqual(ref.key in self.kv.values, live)
                        self.assertEqual(store._key("intent", ref.op_id) in self.kv.values, live)
                self.assertEqual(self.kv.dependencies[store._key("manifest", key)], {r.key for r in a[1].values()})

    def test_candidate_failure_before_manifest_and_lost_publish_reply(self):
        for stage in (".intent.", ".data.", ".receipt."):
            with self.subTest(stage=stage), self.assertRaises(TimeoutError):
                with self.store.prefix_candidate("partial") as candidate:
                    self.kv.fail_write = stage
                    ref_id = candidate.shard_id("kv")
                    self.store.put(ref_id, b"x")
            self.assertIsNone(self.store.query_commit(ref_id))
            self.assertEqual(self.store.resolve(["partial"]), [None])
            if stage == ".receipt.":
                self.assertFalse(self.kv.values)
            else:
                self.assertTrue(self.kv.values)
                self.store.reconcile_candidate_offline("partial", candidate.attempt_id, ["kv"])
            self.assertFalse(self.kv.values)
        with self.assertRaises(TimeoutError):
            with self.store.prefix_candidate("complete") as candidate:
                ref = self.store.put(candidate.shard_id("kv"), b"x")
                self.kv.fail_write = ".manifest."
                candidate.publish({"kv": ref}, required_roles=["kv"])
        self.assertEqual(self.store.query_commit(candidate.publish_op_id), {"kv": ref})
        self.assertEqual(self.store.query_commit(ref.op_id), ref)
        self.assertEqual(self.store.resolve(["complete"]), [{"kv": ref}])

    def test_unconfirmed_candidate_preserves_shards_until_reconciled(self):
        candidate = self.store.prefix_candidate("page")
        ref = self.store.put(candidate.shard_id("kv"), b"x")
        with self.assertRaises(IncompletePublication) as pending:
            with patch.object(self.store, "_select_manifest", side_effect=TimeoutError), candidate:
                candidate.publish({"kv": ref}, required_roles=["kv"])
        self.assertIs(pending.exception.candidate, candidate)
        self.assertEqual(self.store.query_commit(ref.op_id), ref)
        self.assertEqual(self.store.resolve(["page"]), [None])
        pending.exception.candidate.close()
        self.assertEqual(self.store.query_commit(candidate.publish_op_id), {"kv": ref})
        leftover = self.store.prefix_candidate("page")
        unselected = self.store.put(leftover.shard_id("kv"), b"y")
        self.store.reconcile_candidate_offline("page", leftover.attempt_id, ["kv"])
        self.store.reconcile_candidate_offline("page", candidate.attempt_id, ["kv"])
        self.assertIsNone(self.store.query_commit(unselected.op_id))
        self.assertEqual(self.store.query_commit(ref.op_id), ref)

    def test_candidate_reuses_only_published_shards(self):
        owner = self.store.private_request()
        with self.assertRaises(ValueError):
            owner.store.prefix_candidate("page")
        owner.close()
        with self.store.prefix_candidate("first") as first:
            ref = self.store.put(str(first.shard_id("kv")), b"x")
            with self.assertRaisesRegex(ValueError, "role mismatch"):
                first.publish({"other": ref}, required_roles=["other"])
            with self.store.prefix_candidate("other") as other, self.assertRaises(ValueError):
                other.publish({"kv": ref}, required_roles=["kv"])
            with self.assertRaises(ValueError):
                self.store.publish_manifest("legacy", {"kv": ref}, op_id="legacy")
            first.publish({"kv": ref}, required_roles=["kv"])
        with self.store.prefix_candidate("other") as other:
            self.assertEqual(other.publish({"kv": ref}, required_roles=["kv"]), {"kv": ref})
            self.assertTrue(other.matches)
        legacy = self.store.put("prefix-shard/foo", b"x")
        self.store.publish_manifest("legacy", {"kv": legacy}, op_id="old-publish")
        with self.store.prefix_candidate("legacy") as other:
            mine = self.store.put(other.shard_id("kv"), b"x")
            self.assertEqual(other.publish({"kv": mine}, required_roles=["kv"]), {"kv": legacy})
            self.assertTrue(other.matches)
        self.assertIsNone(self.store.query_commit(mine.op_id))
        self.assertEqual(self.store.put(str(ref.op_id), b"x"), ref)
        old_name = f"prefix-shard/{'4' * 64}/{'3' * 32}/{'5' * 64}"
        old_ref = self.store.put(old_name, b"y")
        self.store.publish_manifest("old-shape", {"kv": old_ref}, op_id="old-shape")

    def test_candidate_journal_survives_writer_loss(self):
        roles = ("kv", "index")
        with tempfile.TemporaryDirectory() as directory:
            store = HiSparseStore(self.kv, 8, candidate_journal_dir=directory)
            def records():
                return list(Path(directory).glob("*.candidate.json"))

            with self.assertRaisesRegex(ValueError, "all candidate roles"):
                store.prefix_candidate("page").shard_id("kv")
            with store.prefix_candidate("page", roles=roles) as complete:
                key = complete.shard_id("kv")
                path, = records()
                self.assertEqual(path.stat().st_mode & 0o777, 0o600)
                self.assertEqual(json.loads(path.read_text())["roles"], ["index", "kv"])
                ours = {"kv": store.put(key, b"x"), "index": store.put(complete.shard_id("index"), b"i")}
                winner = complete.publish(ours, required_roles=roles)
            self.assertEqual(records(), [])
            abandoned = store.prefix_candidate("page", roles=roles)
            orphan = store.put(abandoned.shard_id("kv"), b"y")
            path, = records()
            wrong = HiSparseStore(self.kv, 8, namespace="other", candidate_journal_dir=directory)
            with self.assertRaisesRegex(ValueError, "another store"):
                wrong.reconcile_journal_offline(path)
            self.assertTrue(path.exists())
            recovered = HiSparseStore(self.kv, 8, candidate_journal_dir=directory)
            recovered.reconcile_journal_offline(path)
            recovered.reconcile_journal_offline(path)
            self.assertEqual(records(), [])
            self.assertIsNone(store.query_commit(orphan.op_id))
            self.assertEqual(store.resolve(["page"]), [winner])

    def test_memory_candidate_keeps_journal_on_incomplete_directory_lookup(self):
        with tempfile.TemporaryDirectory() as directory:
            store = HiSparseStore(self.kv, 8, candidate_journal_dir=directory)
            abandoned = store.prefix_candidate("page", roles=["kv"])
            ref = store.put(abandoned.shard_id("kv"), b"x")
            path, = Path(directory).glob("*.candidate.json")
            before = self.kv.values.copy()

            with patch.object(self.kv, "exist", return_value=[False, False]), \
                 patch.object(self.kv, "query_object_sizes", side_effect=TimeoutError("metadata owner unavailable")):
                with self.assertRaises(TimeoutError):
                    store.reconcile_journal_offline(path)
            self.assertEqual(self.kv.values, before)
            self.assertTrue(path.exists())

            store.reconcile_journal_offline(path)
            self.assertFalse(path.exists())
            self.assertIsNone(store.query_commit(ref.op_id))
            self.assertEqual(store.resolve(["page"]), [None])

    def test_journal_reconciles_after_manifest_before_receipt(self):
        with tempfile.TemporaryDirectory() as directory:
            store = HiSparseStore(self.kv, 8, candidate_journal_dir=directory)
            candidate = store.prefix_candidate("page", roles=["kv"])
            ref = store.put(candidate.shard_id("kv"), b"x")
            self.kv.fail_before_write = store._key("intent", candidate.publish_op_id)
            with self.assertRaises(TimeoutError):
                candidate.publish({"kv": ref}, required_roles=["kv"])
            self.assertIsNone(store.query_commit(candidate.publish_op_id))
            path, = Path(directory).glob("*.candidate.json")
            recovered = HiSparseStore(self.kv, 8, candidate_journal_dir=directory)
            recovered.reconcile_journal_offline(path)
            self.assertEqual(store.query_commit(candidate.publish_op_id), {"kv": ref})
            self.assertEqual(store.query_commit(ref.op_id), ref)
            self.assertFalse(path.exists())

    def test_journal_reconciles_late_shard_rpc_after_timeout(self):
        with tempfile.TemporaryDirectory() as directory:
            store = HiSparseStore(self.kv, 8, candidate_journal_dir=directory)
            delayed = []
            submit = self.kv.set_immutable

            def delay_payload(key, data, **kwargs):
                if ".data." in key:
                    delayed.append((key, bytes(data), kwargs))
                    raise TimeoutError("remote write still pending")
                submit(key, data, **kwargs)

            with self.assertRaises(TimeoutError), self.assertLogs("yr.datasystem.hisparse", level="WARNING"):
                with patch.object(self.kv, "set_immutable", side_effect=delay_payload):
                    with store.prefix_candidate("page", roles=["kv"]) as candidate:
                        store.put(candidate.shard_id("kv"), b"x")
            path, = Path(directory).glob("*.candidate.json")
            key, data, kwargs = delayed[0]
            submit(key, data, **kwargs)
            self.assertIn(key, self.kv.values)
            store.reconcile_journal_offline(path)
            self.assertFalse(self.kv.values)
            self.assertFalse(path.exists())

    def test_durable_directory_with_no_resident_worker(self):
        store = HiSparseStore(self.kv, 8, durable=True)
        ref = store.put("kv", b"1234")
        manifest = store.publish_manifest("prefix", {"kv": ref}, op_id="publish")
        with patch.object(self.kv, "exist", side_effect=AssertionError("resident-only lookup")):
            self.assertEqual(store.resolve(["absent", "prefix"]), [None, manifest])
            with store.retain("prefix") as active:
                with store.acquire_read(active["kv"]) as lease:
                    self.assertEqual(bytes(lease.view), b"1234")
            self.assertEqual(store.put("kv", b"1234"), ref)
            self.assertEqual(store.publish_manifest("prefix", {"kv": ref}, op_id="publish"), manifest)
            with self.assertRaises(CommitConflict):
                store.put("kv", b"5678")
            with patch.object(self.kv, "query_object_sizes", side_effect=TimeoutError):
                with self.assertRaises(TimeoutError):
                    store.resolve(["absent", "prefix"])
            store.purge_offline(["kv", "publish"])
            self.assertEqual(store.resolve(["prefix"]), [None])

    def test_resolve_snapshot_reuses_verified_manifest_not_logical_ref(self):
        store = HiSparseStore(self.kv, 8, profile=True)
        ref = store.put("shared", b"page")
        store.publish_manifest("a", {"kv": ref}, op_id="pub")
        with patch.object(self.kv, "get", wraps=self.kv.get) as get, \
                patch.object(store, "_present", wraps=store._present) as present, \
                patch.object(store, "_manifest_refs", wraps=store._manifest_refs) as parse:
            pages = store.resolve_snapshot(iter(("a", "missing", "a")))
            self.assertEqual(list(pages), ["a", "missing"])
            self.assertIsNone(pages["missing"])
            with self.assertRaises(TypeError):
                pages["a"]["kv"] = None
            with self.assertRaises(TypeError):
                pages["a"] = {}
            with self.assertRaises(PrefixUnavailableError):
                pages.retain("missing")
            with self.assertRaises(KeyError):
                pages.retain("other")
            with pages.retain("a") as first:
                with pages.retain("a") as second:
                    self.assertEqual(first["kv"], second["kv"])
                    self.assertEqual(self.kv.references[ref.key], 2)
                self.assertEqual(first["kv"], ref)
                self.assertEqual(self.kv.references[ref.key], 1)
            self.assertEqual(self.kv.references[ref.key], 0)
            self.assertEqual((get.call_count, parse.call_count, present.call_count), (1, 1, 3))
        stats = store.profile_snapshot()
        self.assertEqual((stats["resolve_calls"], stats["resolve_keys"], stats["resolve_unique_keys"],
                          stats["resolve_hits"]), (1, 3, 2, 1))
        self.assertGreaterEqual(stats["resolve_ns"], 0)
        self.assertEqual(self.kv.reads, [])
        first, second = store.resolve(["a", "a"])
        first.clear()
        self.assertEqual(second, {"kv": ref})

    def test_snapshot_admission_reduces_lookups_with_independent_request_references(self):
        keys = [f"page-{i}" for i in range(128)]
        for key in keys:
            refs = {f"kv{i}": self.store.put(f"{key}/{i}", b"12345678") for i in range(4)}
            self.store.publish_manifest(key, refs, op_id=f"publish/{key}")
        for snapshot, gets, lookups in ((False, 129, 257), (True, 1, 129)):
            with self.subTest(snapshot=snapshot), patch.object(self.kv, "get", wraps=self.kv.get) as get, \
                    patch.object(self.store, "_present", wraps=self.store._present) as present, \
                    patch.object(self.kv, "increase_refs", wraps=self.kv.increase_refs) as increase, \
                    patch.object(self.kv, "decrease_refs", wraps=self.kv.decrease_refs) as decrease:
                if snapshot:
                    retain = self.store.resolve_snapshot(keys).retain
                else:
                    self.store.resolve(keys)
                    retain = self.store.retain
                holds = [retain(key) for key in keys]
                for hold in holds:
                    hold.release()
                self.assertEqual((get.call_count, present.call_count), (gets, lookups))
                self.assertEqual((increase.call_count, decrease.call_count), (128, 128))
                self.assertFalse(any(self.kv.references.values()))
                self.assertFalse(self.kv.reads)

    def test_snapshot_concurrent_consumers_share_only_the_local_read(self):
        ref = self.store.put("shared", b"page")
        self.store.publish_manifest("page", {"kv": ref}, op_id="pub")
        remote = HiSparseStore(self.kv, 8)
        first = self.store.resolve_snapshot(["page"])
        second = remote.resolve_snapshot(["page"])
        active = threading.Barrier(4, timeout=5)
        leave = threading.Event()

        def read(store, pages):
            with pages.retain("page") as hold, store.acquire_read(hold["kv"]) as lease:
                active.wait()
                if not leave.wait(5):
                    raise TimeoutError("release not signalled")
                return bytes(lease.view)

        with ThreadPoolExecutor(max_workers=3) as pool:
            futures = [pool.submit(read, self.store, first), pool.submit(read, self.store, first),
                       pool.submit(read, remote, second)]
            try:
                active.wait()
                self.assertEqual(self.kv.references[ref.key], 3)
                self.assertEqual(self.kv.reads, [ref.key, ref.key])
                self.assertEqual((self.store.window_used, remote.window_used), (4, 4))
            finally:
                leave.set()
            self.assertEqual([task.result(timeout=5) for task in futures], [b"page"] * 3)
        self.assertEqual(self.kv.references[ref.key], 0)
        self.assertEqual((self.store.window_used, remote.window_used), (0, 0))

    def test_snapshot_manifest_check_respects_native_batch_limit(self):
        refs = {name: self.store.put(name, b"kv") for name in ("a", "b")}
        self.store.publish_manifest("page", refs, op_id="pub")
        snapshot = self.store.resolve_snapshot(["page"])
        with patch("yr.datasystem.hisparse._NATIVE_GET_LIMIT", 2), \
                patch.object(self.store, "_present", wraps=self.store._present) as present:
            with snapshot.retain("page") as held:
                self.assertEqual(dict(held), refs)
            self.assertEqual([len(call.args[1]) for call in present.call_args_list], [2, 1])

    def test_resolve_snapshot_rejects_lost_manifest_shard_and_retired_epoch(self):
        ref = self.store.put("shared", b"page")
        self.store.publish_manifest("a", {"kv": ref}, op_id="pub")
        pages = self.store.resolve_snapshot(["a"])
        for key in (ref.key, self.store._key("manifest", "a")):
            value = self.kv.values.pop(key)
            with self.assertRaises(PrefixUnavailableError):
                pages.retain("a")
            self.assertFalse(any(self.kv.references.values()))
            self.kv.values[key] = value
        with patch.object(self.store, "_present", return_value=[True]):
            with self.assertRaisesRegex(RuntimeError, "incomplete directory"):
                pages.retain("a")
            self.assertFalse(any(self.kv.references.values()))
        self.store.purge_offline([])
        with self.assertRaises(PrefixUnavailableError):
            pages.retain("a")
        self.assertFalse(any(self.kv.references.values()))

    def test_partial_reference_failure_and_release_retry(self):
        kv = self.store.put("kv", b"1234")
        index = self.store.put("index", b"ab")
        self.store.publish_manifest("page", {"kv": kv, "index": index}, op_id="pub")
        native_increase = self.kv.increase_refs
        native_decrease = self.kv.decrease_refs

        def partial_increase(keys):
            native_increase([kv.key])
            return [index.key]

        self.kv.increase_refs = partial_increase
        with self.assertRaises(PrefixUnavailableError) as unavailable:
            self.store.retain("page")
        self.assertEqual(unavailable.exception.args, ("page",))
        self.assertFalse(any(self.kv.references.values()))
        self.kv.decrease_refs = lambda keys: list(keys)
        with self.assertRaises(IncompleteRelease) as failure:
            self.store.retain("page")
        self.assertEqual(self.kv.references[kv.key], 1)
        self.kv.decrease_refs = native_decrease
        failure.exception.logical_ref.release()
        self.assertEqual(self.kv.references[kv.key], 0)
        self.kv.increase_refs = native_increase
        self.kv.values.pop(index.key)
        with self.assertRaises(PrefixUnavailableError):
            self.store.retain("page")
        with self.assertRaises(KeyError):
            self.store.publish_manifest("other", {"index": index}, op_id="bad")
        self.assertEqual(self.store.resolve(["other"]), [None])
        self.assertFalse(any(self.kv.references.values()))

    def test_retain_propagates_unconfirmed_reference_and_directory_results(self):
        kv = self.store.put("kv", b"1234")
        self.store.publish_manifest("page", {"kv": kv}, op_id="pub")
        with patch.object(self.kv, "increase_refs", side_effect=TimeoutError):
            with self.assertRaises(TimeoutError):
                self.store.retain("page")
        with patch.object(self.kv, "increase_refs", side_effect=list):
            with self.assertRaisesRegex(RuntimeError, "incomplete logical reference acquisition"):
                self.store.retain("page")
        with patch.object(self.store, "_present", side_effect=[[True], []]):
            with self.assertRaisesRegex(RuntimeError, "incomplete directory response"):
                self.store.retain("page")
        self.assertFalse(any(self.kv.references.values()))

    def test_authenticated_device_read_validates_ref_before_provider(self):
        provider = Mock()
        direct = HiSparseStore(self.kv, 8, rh2d_mode="required", device_read_provider=provider)
        ref = direct.put("layer", b"1234")
        wrong_scope = HiSparseStore(self.kv, 8, namespace="other").put("layer", b"1234")
        with self.assertRaises(ValueError):
            direct.acquire_device_read(wrong_scope)
        provider.acquire_verified_device_read.assert_not_called()
        provider.acquire_verified_device_read.side_effect = PermissionError("denied")
        with self.assertRaises(PermissionError):
            direct.acquire_device_read(ref)
        provider.acquire_verified_device_read.side_effect = None
        self.assertIs(direct.acquire_device_read(ref), provider.acquire_verified_device_read.return_value)
        provider.acquire_verified_device_read.assert_called_with(ref.key, ref.size, ref.digest)
        self.assertEqual(self.kv.reads, [])
        self.assertEqual(direct.window_used, 0)

        with patch.object(self.kv, "acquire_verified_device_read", create=True) as native:
            self.assertIs(HiSparseStore(self.kv, 8, rh2d_mode="auto").acquire_device_read(ref), native.return_value)
            with self.assertRaises(NotImplementedError):
                HiSparseStore(self.kv, 8).acquire_device_read(ref)
            native.assert_called_once_with(ref.key, ref.size, ref.digest)
        with self.assertRaises(NotImplementedError):
            HiSparseStore(self.kv, 8, rh2d_mode="required").acquire_device_read(ref)
        with self.assertRaises(ValueError):
            HiSparseStore(self.kv, 8, rh2d_mode="arbitrary")
        with self.assertRaises(TypeError):
            HiSparseStore(self.kv, 8, device_read_provider=object())

    def test_device_gather_batch_guards_snapshot_and_visibility(self):
        provider = Mock(device_gather_limit=2, integrity_mode="strict")
        store = HiSparseStore(self.kv, 8, rh2d_mode="required", device_read_provider=provider)
        source = store.private_request()
        a, b = source.put("a", b"abcd"), source.put("b", b"efgh")
        dst, stream = bytearray(8), object()
        items = [(a, ((1, 2, 2),)), (b, ((2, 5, 1), (0, 0, 2)))]

        def gather(batch, destination, *, stream):
            with self.assertRaises(BufferError):
                source.discard(a)
            with self.assertRaises(BufferError):
                source.discard(b)
            self.assertEqual(batch, [(ref.key, ref.size, ref.digest, spans) for ref, spans in items])
            for key, _, _, spans in batch:
                for src, offset, size in spans:
                    destination[offset:offset + size] = self.kv.values[key][src:src + size]
            return 5

        provider.gather_verified_device_batch.side_effect = gather
        self.assertEqual(source.store.device_gather_limit, 2)
        with patch.object(provider, "integrity_mode", "standard"), self.assertRaisesRegex(ValueError, "integrity"):
            source.store.gather_device_batch(items, dst, stream=stream)
        provider.gather_verified_device_batch.assert_not_called()
        self.assertEqual(source.store.gather_device_batch(items, dst, stream=stream), 5)
        self.assertEqual(dst, b"efbc\x00g\x00\x00")
        self.assertEqual(self.kv.reads, [])
        provider.acquire_verified_device_read.assert_not_called()
        source.seal_handoff("ticket", {"kv": a}, {})
        claim = store.claim_handoff("ticket", "next")
        self.assertEqual(claim.store.device_gather_limit, 2)
        with self.assertRaisesRegex(ValueError, "outside claimed snapshot"):
            claim.store.gather_device_batch(items, dst, stream=stream)
        self.assertEqual(provider.gather_verified_device_batch.call_count, 1)

        def gather_claim(batch, destination, *, stream):
            with self.assertRaises(BufferError):
                claim.ack()
            return 2

        provider.gather_verified_device_batch.side_effect = gather_claim
        self.assertEqual(claim.store.gather_device_batch(items[:1], dst, stream=stream), 2)
        claim.ack()
        with self.assertRaises(ValueError):
            claim.store.gather_device_batch(items[:1], dst, stream=stream)
        source.finish_handoff("ticket")

    def test_device_gather_batch_local_rejection_does_not_submit_or_leak(self):
        provider = Mock(device_gather_limit=2, integrity_mode="strict")
        store = HiSparseStore(self.kv, 8, rh2d_mode="required", device_read_provider=provider)
        source = store.private_request()
        ref = source.put("a", b"abcd")
        foreign = store.put("b", b"1234")
        dst = bytearray(8)
        ok = (ref, ((0, 0, 2),))
        for items in ([], [ok] * 3, [ok, (foreign, ((0, 2, 2),))], [ok, ok], [(ref, ())],
                      [(ref, ((-1, 0, 1),))], [(ref, ((3, 3, 2),))], [(ref, ((0, 7, 2),))],
                      [(ref, ((0, 0, 0),))], [(ref, ((True, 0, 1),))], [(ref, ((0, 0, 1.5),))]):
            with self.subTest(items=items), self.assertRaises(ValueError):
                source.store.gather_device_batch(items, dst, stream=None)
        for fallback in (self.store, HiSparseStore(self.kv, 8, rh2d_mode="required"),
                         HiSparseStore(self.kv, 8, rh2d_mode="auto", device_read_provider=Mock())):
            self.assertEqual(fallback.device_gather_limit, 0)
            with self.assertRaises(NotImplementedError):
                fallback.gather_device_batch([ok], dst, stream=None)
        provider.gather_verified_device_batch.assert_not_called()
        source.close()

    def test_device_gather_batch_uncertain_pins_sources_and_destination(self):
        for result in (None, True, 1, 3, TimeoutError("owner timeout")):
            with self.subTest(result=result), patch("yr.datasystem.hisparse._device_gather_quarantine", []) as held:
                provider = Mock(device_gather_limit=2, integrity_mode="strict")
                provider.gather_verified_device_batch.side_effect = [result]
                store = HiSparseStore(self.kv, 8, rh2d_mode="required", device_read_provider=provider)
                source = store.private_request()
                ref = source.put("a", b"abcd")
                dst, stream = bytearray(2), object()
                for _ in range(2):
                    with self.assertRaises(DeviceGatherDrainError):
                        source.store.gather_device_batch([(ref, ((0, 0, 2),))], dst, stream=stream)
                self.assertEqual(provider.gather_verified_device_batch.call_count, 1)
                self.assertEqual(len(held), 1)
                self.assertIs(held[0][-2], dst)
                self.assertIs(held[0][-1], stream)
                with self.assertRaises(BufferError):
                    source.close()
                with self.assertRaises(DeviceGatherDrainError):
                    source.store.acquire_device_read(ref)

    def test_device_plan_preflight_and_legacy_lease(self):
        provider = Mock()
        store = HiSparseStore(self.kv, 8, rh2d_mode="auto", device_read_provider=provider)
        private = store.private_request()
        ref = private.put("rows", b"abcd")
        dst, spans, stream = bytearray(4), ((0, 0, 4),), object()

        class PlannedLease:
            prepare_plan = Mock()
            prepare_destination = Mock()
            submit_gather = Mock()
            release = Mock()

        raw = PlannedLease()
        provider.acquire_verified_device_read.return_value = raw
        lease = private.store.acquire_device_read(ref)
        raw.prepare_plan.side_effect = PermissionError("target denied")
        with self.assertRaises(PermissionError):
            lease.prepare_plan(dst, spans, stream=stream)
        raw.prepare_plan.side_effect = None
        lease.prepare_plan(dst, spans, stream=stream)
        raw.prepare_plan.assert_called_with(dst, spans, stream=stream)
        raw.prepare_destination.assert_not_called()
        raw.submit_gather.assert_not_called()
        lease.release()
        with self.assertRaises(ValueError):
            lease.prepare_plan(dst, spans, stream=stream)

        for has_preflight in (True, False):
            with self.subTest(has_preflight=has_preflight):
                legacy = Mock(spec=["release", "prepare_destination"] if has_preflight else ["release"])
                provider.acquire_verified_device_read.return_value = legacy
                lease = private.store.acquire_device_read(ref)
                lease.prepare_plan(dst, spans, stream=stream)
                if has_preflight:
                    legacy.prepare_destination.assert_called_once_with(dst, stream=stream)
                lease.release()
                legacy.release.assert_called_once_with()
        private.close()

    def test_device_read_affinity_and_counters_follow_active_provider(self):
        class ProfiledReader(MemoryKV):
            supports_request_affinity = True
            acquire_verified_device_read = Mock()
            stats = Mock(return_value={"port0": {"completed_bytes": 8}})

        reader = ProfiledReader()
        for store in (HiSparseStore(reader, 8, rh2d_mode="required"),
                      HiSparseStore(self.kv, 8, rh2d_mode="auto", device_read_provider=reader)):
            self.assertTrue(store.supports_request_affinity)
            self.assertEqual(store.device_read_stats(), {"port0": {"completed_bytes": 8}})
            private = store.private_request()
            self.assertTrue(private.store.supports_request_affinity)
            self.assertEqual(private.store.device_read_stats(), store.device_read_stats())
            private.close()
        for store in (HiSparseStore(reader, 8), HiSparseStore(self.kv, 8, rh2d_mode="required")):
            self.assertFalse(store.supports_request_affinity)
            self.assertEqual(store.device_read_stats(), {})

    def test_device_read_pins_private_object_and_snapshot(self):
        provider = Mock()
        store = HiSparseStore(self.kv, 8, rh2d_mode="auto", device_read_provider=provider)
        source = store.private_request()
        ref = source.put("kv", b"1234")
        other = source.put("private", b"5678")
        with self.assertRaises(ValueError):
            store.acquire_device_read(ref)
        provider.acquire_verified_device_read.side_effect = TimeoutError("owner unavailable")
        with self.assertRaises(TimeoutError):
            source.store.acquire_device_read(ref)
        provider.acquire_verified_device_read.side_effect = None
        lease = source.store.acquire_device_read(ref)
        raw = provider.acquire_verified_device_read.return_value
        with self.assertRaises(BufferError):
            source.store.purge_offline([ref.op_id])
        with self.assertRaises(BufferError):
            source.discard(ref)
        raw.release.side_effect = [BufferError("delivery pending"), None]
        with self.assertRaises(BufferError):
            lease.release()
        with self.assertRaises(BufferError):
            source.close()
        lease.release()
        lease.release()
        self.assertEqual(raw.release.call_count, 2)
        with self.assertRaises(ValueError):
            lease.submit_gather(object(), (), stream=None)
        with self.assertRaises(ValueError):
            lease.prepare_destination(object(), stream=None)

        source.seal_handoff("ticket", {"kv": ref}, {})
        claim = store.claim_handoff("ticket", "consumer")
        self.assertEqual(claim.store.rh2d_mode, "auto")
        self.assertFalse(claim.store.supports_request_affinity)
        provider.supports_request_affinity = True
        self.assertTrue(claim.store.supports_request_affinity)
        with self.assertRaises(ValueError):
            claim.store.acquire_device_read(other)
        raw.release.side_effect = None
        claimed = claim.store.acquire_device_read(ref)
        dst, spans, stream = bytearray(2), ((0, 0, 2),), object()
        raw.prepare_destination.side_effect = PermissionError("allocation denied")
        with self.assertRaises(PermissionError):
            claimed.prepare_destination(dst, stream=stream)
        raw.prepare_destination.assert_called_once_with(dst, stream=stream)
        raw.prepare_destination.side_effect = NotImplementedError("unsupported allocation")
        with self.assertRaises(NotImplementedError):
            claimed.prepare_destination(dst, stream=stream)
        raw.prepare_destination.side_effect = None
        claimed.prepare_destination(dst, stream=stream)
        del raw.prepare_destination
        claimed.prepare_destination(dst, stream=stream)
        raw.submit_gather.assert_not_called()
        done = claimed.submit_gather(dst, spans, stream=stream)
        raw.submit_gather.assert_called_once_with(dst, spans, stream=stream)
        self.assertIs(done, raw.submit_gather.return_value)
        with self.assertRaises(BufferError):
            claim.ack()
        done.wait_visible()
        claimed.release()
        claim.ack()
        with self.assertRaises(ValueError):
            claim.store.acquire_device_read(ref)
        source.finish_handoff("ticket")

    def test_physical_budget_single_flight_cancel_and_corruption(self):
        ref = self.store.put("full", b"12345678")
        started, resume = threading.Event(), threading.Event()
        self.kv.delay_reads = started, resume
        with ThreadPoolExecutor(2) as executor:
            a = self.store.prefetch(ref, executor=executor)
            self.assertTrue(started.wait(5))
            b = self.store.prefetch(ref, executor=executor)
            cancelled = self.store.prefetch(ref, executor=executor)
            self.assertTrue(cancelled.cancel())
            with self.assertRaises(BufferError):
                self.store.begin_write("other", 1)
            resume.set()
            first, second = a.result(5), b.result(5)
            first.release()
            first.release()
            self.assertEqual(self.store.window_used, 8)
            self.assertEqual(bytes(second.view), b"12345678")
            second.release()
            self.assertEqual(self.store.window_used, 0)
        self.assertEqual(self.kv.reads, [ref.key])
        self.kv.values[ref.key] = b"bad"
        with self.assertRaisesRegex(ValueError, "checksum"):
            self.store.acquire_read(ref)
        self.assertEqual(self.store.window_used, 0)

    def test_purge_batches_payloads_before_intents_and_retries(self):
        ops = [f"o-{i}" for i in range(10)]
        refs = [self.store.put(op, b"data") for op in ops]
        self.store.publish_manifest("page", {"a": refs[0], "b": refs[1]}, op_id="pub")
        self.kv.fail_delete = refs[3].key
        inventory = [*ops, "pub", ops[0]]
        with self.assertRaises(RuntimeError):
            self.store.purge_offline(inventory)
        self.assertTrue(all(self.store._key("intent", op) in self.kv.values for op in ops))
        self.assertNotIn(self.store._key("manifest", "page"), self.kv.values)
        with patch.object(self.kv, "delete", wraps=self.kv.delete) as delete:
            self.store.purge_offline(inventory)
            self.assertEqual(delete.call_count, 2)
            self.assertTrue(all(".intent." in key for key in delete.call_args.args[0]))
        self.assertFalse(self.kv.values)

    def test_purge_rejects_another_operations_intent_before_deleting_batch(self):
        self.store.put("first", b"a")
        self.store.put("second", b"b")
        self.kv.values[self.store._key("intent", "second")] = self.kv.values[self.store._key("intent", "first")]
        before = self.kv.values.copy()
        with self.assertRaisesRegex(ValueError, "misaddressed"):
            self.store.purge_offline(["first", "second"])
        self.assertEqual(before, self.kv.values)

    def test_offline_inventory_replays_partial_cleanup(self):
        ref = self.store.put("shard", b"1234")
        self.store.publish_manifest("prefix", {"kv": ref}, op_id="publish")
        inventory = ["publish", "shard"]
        self.kv.fail_delete = ".receipt."
        with self.assertRaises(RuntimeError):
            self.store.purge_offline(inventory)
        self.store.purge_offline(inventory)
        self.store.purge_offline(inventory)
        self.assertEqual(self.kv.values, {})

    def test_put_batch_is_bounded_ordered_and_durable(self):
        owner = MemoryKV()
        store = HiSparseStore(self.kv, 8, owner_client=owner, durable=True, profile=True)
        data = bytearray(b"abcd")

        def items():
            yield "a", data
            data[:] = b"efgh"
            yield "b", data
            yield "c", b"ij"

        with patch.object(owner, "get", wraps=owner.get) as read:
            refs = store.put_batch(items())
            self.assertEqual([len(c.args[0]) for c in read.call_args_list], [2, 2, 1, 1])
        self.assertEqual([owner.values[r.key] for r in refs], [b"abcd", b"efgh", b"ij"])
        self.assertEqual(owner.durable_keys, set(owner.values))
        self.assertFalse(self.kv.values)
        self.assertEqual(store.peak_window_bytes, 8)
        self.assertEqual(store.window_used, 0)
        self.assertEqual(store.profile_snapshot()["write_batch_verify_calls"], 4)
        self.assertEqual(store.put_batch([]), [])
        with self.assertRaises(ValueError):
            store.put_batch([("empty", b"")])
        with self.assertRaises(ReadWindowFull):
            store.put_batch([("large", b"123456789")])
        self.assertEqual(store.window_used, 0)

    def test_batch_conflicts_stop_at_intent_and_retry_preserves_order(self):
        old = self.store.put("dup", b"old")
        with self.assertRaises(CommitConflict):
            self.store.put_batch([("dup", b"new"), ("next", b"next")])
        self.assertEqual([k for k in self.kv.values if ".data." in k], [old.key])
        self.assertIsNone(self.store.query_commit("next"))
        refs = self.store.put_batch([("dup", b"old"), ("next", b"next"), ("dup", b"old")])
        self.assertEqual(refs, [old, self.store.query_commit("next"), old])
        with patch.object(self.kv, "get", return_value=[]), self.assertRaisesRegex(RuntimeError, "incomplete"):
            self.store.put_batch([("missing", b"x")])
        self.assertIsNone(self.store.query_commit("missing"))
        self.assertEqual(self.store.window_used, 0)

    def test_batch_partial_failure_drains_before_retry_and_retirement(self):
        req = self.store.private_request()
        records = [("a", b"abc"), ("b", b"xy")]
        for error in (".intent.", ".data.", ".receipt."):
            self.kv.fail_write = error
            with ThreadPoolExecutor(2) as pool, self.assertRaises(TimeoutError):
                req.put_batch(records, executor=pool)
            self.assertEqual(self.store.window_used, 0)
            self.assertFalse(req.store._active)
        refs = req.put_batch(records)
        self.assertEqual([req.store.query_commit(op_id) for op_id, _ in records], refs)
        with self.assertRaises(ValueError):
            req.put_batch([("c", b"c"), ("", b"invalid")])
        self.assertFalse(req.store._active)
        lease = req.store.acquire_read(refs[0])
        with self.assertRaises(BufferError):
            req.close(batch_size=2)
        lease.release()
        self.kv.fail_delete = ".receipt."
        with self.assertRaisesRegex(RuntimeError, "partial"):
            req.close(batch_size=2)
        self.assertEqual(sum(".intent." in key for key in self.kv.values), 2)
        req.close(batch_size=2)
        req.close(batch_size=2)
        self.assertFalse(self.kv.values)
        with self.assertRaises(ValueError):
            req.put_batch(records)

    def test_private_batch_reuses_resizable_input_and_retires_on_owner(self):
        for batch_size in (1, 2):
            with self.subTest(batch_size=batch_size):
                owner = MemoryKV()
                req = HiSparseStore(self.kv, 8, owner_client=owner).private_request()

                def items():
                    buf = bytearray(b"ab")
                    yield "a", buf
                    buf.extend(b"cd")
                    yield "b", buf
                    buf.clear()

                refs = req.put_batch(items())
                self.assertEqual([owner.values[r.key] for r in refs], [b"ab", b"abcd"])
                self.assertEqual(len(owner.values), 6)
                self.assertFalse(self.kv.values)
                req.close(batch_size=batch_size)
                self.assertFalse(owner.values)

    def test_discard_rejects_wrong_private_intent_before_deleting(self):
        owner = MemoryKV()
        req = HiSparseStore(self.kv, 8, owner_client=owner).private_request()
        a, b = req.put_batch([("a", b"one"), ("b", b"two")])
        key = req.store._key("intent", "a")
        original = owner.values[key]
        for record in ({"type": "manifest"}, {"type": "object", "ref": b.to_dict()}):
            owner.values[key] = json.dumps(record).encode()
            for close in (lambda: req.discard(a), lambda: req.close(batch_size=2)):
                with self.assertRaises(CommitConflict):
                    close()
                self.assertEqual(len(owner.values), 6)
        owner.values[key] = original
        req.discard(a)
        self.assertNotIn(a.key, owner.values)
        self.assertIn(b.key, owner.values)
        req.close()
        self.assertFalse(owner.values)

    def test_close_groups_reconcile_partial_intent_deletion_on_owner(self):
        owner = MemoryKV()
        req = HiSparseStore(self.kv, 8, owner_client=owner).private_request()
        req.put_batch([("a", b"one"), ("b", b"two")])
        owner.fail_delete = ".intent."
        with self.assertRaisesRegex(RuntimeError, "partial"):
            req.close(batch_size=2)
        self.assertTrue(all(".intent." in k for k in owner.values))
        req.close(batch_size=2)
        self.assertFalse(owner.values)
        self.assertFalse(self.kv.values)

    def test_group_cleanup_obeys_snapshot_fence_and_reopened_authority(self):
        req = self.store.private_request()
        a, b = req.put_batch([("a", b"abc"), ("b", b"xyz")])
        req.seal_handoff("sealed", {"a": a, "b": b}, {})
        alias = self.store.private_request(req.secret)
        for scope in (req, alias):
            with self.assertRaisesRegex(RuntimeError, "sealed"):
                scope.close(batch_size=2)
            with self.assertRaisesRegex(RuntimeError, "sealed"):
                scope.put_batch([("late", b"x")])
        self.assertEqual(req.store.query_commit("a"), a)
        self.assertTrue(req.cancel_handoff("sealed"))
        req.finish_handoff("sealed")
        self.assertNotIn(b.key, self.kv.values)

    def test_batch_submit_error_still_drains_and_blocks_close(self):
        req = self.store.private_request()
        started, resume = threading.Event(), threading.Event()
        write = self.kv.set_immutable

        def blocked(*args, **kwargs):
            started.set()
            if not resume.wait(3):
                raise TimeoutError("test write never resumed")
            write(*args, **kwargs)

        with ThreadPoolExecutor(2) as pool, patch.object(self.kv, "set_immutable", side_effect=blocked):
            submit = pool.submit
            def reject_second(*args, **kwargs):
                if started.is_set():
                    raise RuntimeError("queue rejected")
                result = submit(*args, **kwargs)
                self.assertTrue(started.wait(2))
                return result
            executor = Mock(submit=reject_second)
            batch = submit(req.put_batch, [("a", b"a"), ("b", b"b")], executor=executor)
            self.assertTrue(started.wait(2))
            try:
                self.assertEqual(self.store.window_used, 2)
                with self.assertRaises(BufferError):
                    req.close(batch_size=2)
            finally:
                resume.set()
            with self.assertRaisesRegex(RuntimeError, "queue rejected"):
                batch.result(timeout=3)
        self.assertEqual(self.store.window_used, 0)
        req.close(batch_size=2)
        self.assertFalse(self.kv.values)

    def test_optional_profile_counts_physical_fetches(self):
        self.assertEqual(self.store.profile_snapshot(), {})
        store = HiSparseStore(self.kv, 8, profile=True)
        private = store.private_request()
        ref = private.put("tail", b"abcd")
        with private.store.acquire_read(ref), private.store.acquire_read(ref):
            profile = store.profile_snapshot()
        self.assertEqual(profile["commits"], 1)
        self.assertEqual(profile["materializations"], 1)
        self.assertEqual(profile["materialized_bytes"], 4)
        self.assertGreaterEqual(profile["read_checksum_ns"], 0)
        private.close()

    def test_sealed_write_borrows_only_the_frozen_slice(self):
        self.assertFalse(hasattr(self.store, "begin_sealed_write"))
        for receipt in ("0", "1"):
            with patch.dict("os.environ", HISPARSE_PRIVATE_DATA_RECEIPT=receipt):
                store = HiSparseStore(self.kv, 8, profile=receipt == "1")
                req = store.private_request()
            backing = bytearray(b"..abcdefgh..")
            frozen = memoryview(backing)[2:10].toreadonly()
            lease = req.store.begin_sealed_write("page", frozen)
            self.assertIs(lease.view.obj, backing)
            self.assertTrue(lease.view.readonly)
            self.assertEqual(store.window_used, 8)
            with self.assertRaises(ReadWindowFull):
                req.store.begin_sealed_write("extra", frozen)
            with self.assertRaises(BufferError):
                req.close()
            with self.assertRaises(BufferError):
                req.seal_handoff("ticket", {}, {})
            ref = req.store.commit(lease)
            self.assertEqual(req.store.commit(lease), ref)
            self.assertEqual(req.store.abort(lease), ref)
            self.assertEqual(store.window_used, 0)
            self.assertEqual(bytes(frozen), b"abcdefgh")
            self.assertEqual(self.kv.values[ref.key], b"abcdefgh")
            self.assertEqual(req.store.query_commit("page"), ref)
            req.close()
            self.assertFalse(self.kv.values)
            with self.assertRaises(ValueError):
                req.store.begin_sealed_write("late", frozen)

    def test_sealed_write_unknown_completion_holds_window_until_abort(self):
        req = self.store.private_request()
        payload = memoryview(b"complete")
        lease = req.store.begin_sealed_write("page", payload)
        payload.release()
        self.kv.fail_write = ".data."
        with self.assertRaises(TimeoutError):
            req.store.commit(lease)
        self.assertEqual(self.store.window_used, 8)
        self.assertEqual(bytes(lease.view), b"complete")
        with self.assertRaises(BufferError):
            req.close()
        req.store.abort(lease)
        self.assertEqual(self.store.window_used, 0)
        with self.assertRaises(ValueError):
            req.store.commit(lease)
        retry = req.store.begin_sealed_write("page", memoryview(b"complete"))
        ref = req.store.commit(retry)
        self.assertEqual(req.store.query_commit("page"), ref)
        req.close()
        self.assertFalse(self.kv.values)

    def test_sealed_write_rejects_invalid_inputs_without_reserving(self):
        req = self.store.private_request()
        with self.assertRaises(TypeError):
            req.store.begin_sealed_write("raw", b"abc")
        for payload in (memoryview(bytearray(b"mutable")), memoryview(b""), memoryview(b"abcd")[::2],
                        memoryview(b"abcd").cast("I")):
            with self.assertRaises(ValueError):
                req.store.begin_sealed_write("invalid", payload)
        durable = HiSparseStore(self.kv, 8, durable=True).private_request()
        with self.assertRaisesRegex(ValueError, "non-durable"):
            durable.store.begin_sealed_write("durable", memoryview(b"abc"))
        self.assertEqual(self.store.window_used, 0)
        self.assertEqual(durable.store.window_used, 0)
        durable.close()
        req.close()
        self.assertFalse(self.kv.writes)

    def test_private_write_leases_and_cleanup_retry(self):
        private = self.store.private_request()
        write = private.store.begin_write("write", 8)
        write.view[:] = b"complete"
        with self.assertRaises(BufferError):
            private.close()
        ref = private.store.commit(write)
        self.assertEqual(private.store.commit(write), ref)
        abandoned = private.store.begin_write("abandoned", 1)
        private.store.abort(abandoned)
        with self.assertRaises(ValueError):
            private.store.commit(abandoned)
        self.kv.fail_delete = ".receipt."
        with self.assertRaisesRegex(RuntimeError, "partial"):
            private.close()
        private.close()
        private.discard(ref)
        self.assertFalse(self.kv.values)
        self.assertEqual(self.store.window_used, 0)
        with self.assertRaises(ValueError):
            private.store.begin_write("stale", 1)


    def test_pd_cancel_replays_exact_unconfirmed_fence_and_reservation(self):
        for fault in ("fail_before_write", "fail_write"):
            for record in (".handoff.", "handoff-owner"):
                with self.subTest(fault=fault, record=record):
                    source = self.store.private_request()
                    ref = source.put("row", b"abc")
                    ticket = fault + record
                    setattr(self.kv, fault, record)
                    with self.assertRaises(TimeoutError):
                        source.seal_handoff(ticket, {"r": ref}, {"n": 1})
                    with self.assertRaises(CommitConflict):
                        source.seal_handoff(ticket, {"r": ref}, {"n": 2})
                    with self.assertRaises(ValueError):
                        source.cancel_handoff("other")
                    with self.assertRaises(BufferError):
                        source.finish_handoff(ticket)
                    self.kv.fail_write = "handoff-gate"
                    with self.assertRaises(TimeoutError):
                        source.cancel_handoff(ticket)
                    self.assertTrue(source.cancel_handoff(ticket))
                    self.assertEqual(self.store.handoff_status(ticket), "cancelled")
                    source.finish_handoff(ticket)
                    self.store.purge_handoffs_offline([ticket])
                    self.assertFalse(self.kv.values)

    def test_pd_uncertain_fence_cannot_replace_reopened_writer(self):
        source = self.store.private_request()
        ref = source.put("row", b"abc")
        self.kv.fail_before_write = ".handoff."
        with self.assertRaises(TimeoutError):
            source.seal_handoff("old", {"r": ref}, {})
        reopened = self.store.private_request(source.secret)
        with self.assertRaises(CommitConflict):
            source.cancel_handoff("old")
        with self.assertRaises(BufferError):
            source.finish_handoff("old")
        self.assertEqual(self.store.handoff_status("old"), "missing")
        self.assertEqual(reopened.store.query_commit("row"), ref)
        self.assertEqual(json.loads(self.kv.values[source.store._fence_key]), {"state": "reopened"})
        reopened.store.purge_offline(["row"])

    def test_pd_cancel_does_not_revive_fence_after_recovered_cleanup(self):
        source = self.store.private_request()
        ref = source.put("row", b"abc")
        self.kv.fail_write = "handoff-owner"
        with self.assertRaises(TimeoutError):
            source.seal_handoff("old", {"row": ref}, {})
        resumed = self.store.private_request(source.secret)
        self.assertTrue(resumed.cancel_handoff("old"))
        resumed.finish_handoff("old")
        self.assertTrue(source.cancel_handoff("old"))
        source.finish_handoff("old")
        self.assertNotIn(source.store._fence_key, self.kv.values)
        self.store.purge_handoffs_offline(["old"])
        self.assertFalse(self.kv.values)

    def test_pd_child_requires_same_session_open_root_before_gate(self):
        root = self.store.private_request()
        child = self.store.private_request()
        ref = child.put("row", b"abc")
        with self.assertRaises(ValueError):
            child.seal_handoff("child", {"row": ref}, {}, parent_ticket="child")
        child.seal_handoff("child", {"row": ref}, {}, parent_ticket="request")
        root.seal_handoff("request", {}, {"child": "child"})
        reader = HiSparseStore(self.kv, 8)
        other = HiSparseStore(self.kv, 8)
        with self.assertRaises(CommitConflict):
            reader.claim_handoff("child", "D")
        with self.assertRaises(CommitConflict):
            reader.claim_handoff("child", "D", parent_ticket="request")
        request = reader.claim_handoff("request", "D")
        for session, nonce in ((other, "D"), (reader, "different")):
            with self.assertRaises(CommitConflict):
                session.claim_handoff("child", nonce, parent_ticket="request")
        self.assertEqual(self.store.handoff_status("child"), "offered")
        with patch.object(reader, "_owner_records", wraps=reader._owner_records) as calls:
            claim = reader.claim_handoff("child", "D", parent_ticket="request")
            self.assertEqual(calls.call_count, 1)
        self.assertIs(claim, reader.claim_handoff("child", "D", parent_ticket="request"))
        with self.assertRaises(CommitConflict):
            reader.claim_handoff("child", "D")
        held = claim.adopt()
        request.ack()
        root.finish_handoff("request")
        child.finish_handoff("child")
        with held.store.acquire_read(ref) as lease:
            self.assertEqual(bytes(lease.view), b"abc")
        held.release()
        self.store.purge_handoffs_offline(["child", "request"])
        self.assertFalse(self.kv.values)

    def test_pd_foreign_root_or_closed_root_cannot_claim_child(self):
        reader = HiSparseStore(self.kv, 8)
        roots = {}
        for name in ("real", "foreign"):
            roots[name] = self.store.private_request()
            roots[name].seal_handoff(name, {}, {})
        child = self.store.private_request()
        child.seal_handoff("child", {}, {}, parent_ticket="real")
        foreign = reader.claim_handoff("foreign", "D")
        with self.assertRaises(CommitConflict):
            reader.claim_handoff("child", "D", parent_ticket="foreign")
        reader.claim_handoff("real", "D").abort()
        with self.assertRaises(CommitConflict):
            reader.claim_handoff("child", "D", parent_ticket="real")
        self.assertEqual(self.store.handoff_status("child"), "offered")
        foreign.abort()
        for name, owner in roots.items():
            owner.finish_handoff(name)
        child.cancel_handoff("child")
        child.finish_handoff("child")
        self.store.purge_handoffs_offline(["real", "foreign", "child"])
        self.assertFalse(self.kv.values)

    def test_pd_snapshot_is_private_and_claimed_once(self):
        source = self.store.private_request()
        ref = source.put("last", b"1234")
        stray = source.put("not-offered", b"skip")
        source.seal_handoff("room-a", {"kv": ref}, {"rows": 4})
        source.seal_handoff("room-a", {"kv": ref}, {"rows": 4})
        self.assertEqual(self.store.handoff_status("room-a"), "offered")
        with self.assertRaises(RuntimeError):
            source.put("late", b"x")
        with self.assertRaises(RuntimeError):
            source.discard(ref)
        with self.assertRaises(RuntimeError):
            source.close()
        restarted_source = self.store.private_request(source.secret)
        with self.assertRaises(RuntimeError):
            restarted_source.store.purge_offline(["last"])
        with self.assertRaises(BufferError):
            restarted_source.finish_handoff("room-a")
        decoder = HiSparseStore(self.kv, 8)
        claim = decoder.claim_handoff("room-a", "generation-1")
        self.assertIs(decoder.claim_handoff("room-a", "generation-1"), claim)
        with self.assertRaises(CommitConflict):
            decoder.claim_handoff("room-a", "generation-2")
        with self.assertRaises(CommitConflict):
            HiSparseStore(self.kv, 8).claim_handoff("room-a", "generation-1")
        self.assertFalse(source.cancel_handoff("room-a"))
        self.assertEqual(claim.metadata, {"rows": 4})
        self.assertEqual(claim.shards, {"kv": ref})
        self.assertFalse(hasattr(claim.store, "put"))
        with self.assertRaises(ValueError):
            claim.store.acquire_read(stray)
        with claim.store.acquire_read(claim.shards["kv"]) as lease:
            self.assertEqual(bytes(lease.view), b"1234")
            with self.assertRaises(BufferError):
                claim.ack()
        self.kv.fail_write = "handoff-end"
        with self.assertRaises(TimeoutError):
            claim.ack()
        self.assertEqual(self.store.handoff_status("room-a"), "acked")
        with self.assertRaises(ValueError):
            claim.store.acquire_read(ref)
        claim.ack()
        self.kv.fail_delete = ref.key
        with self.assertRaises(RuntimeError):
            restarted_source.finish_handoff("room-a")
        restarted_source.finish_handoff("room-a")
        source.finish_handoff("room-a")
        self.assertEqual(self.store.handoff_status("room-a"), "acked")
        self.assertEqual(self.kv.exist([stray.key, ref.key]), [False, False])
        with self.assertRaises(CommitConflict):
            self.store.private_request().seal_handoff("room-a", {}, {})

    def test_pd_uncertain_offer_claim_and_abort(self):
        source = self.store.private_request()
        self.kv.fail_write = "handoff-offer"
        with self.assertRaises(TimeoutError):
            source.seal_handoff("room-b", {}, {"shared": []})
        source.seal_handoff("room-b", {}, {"shared": []})
        self.kv.fail_write = "handoff-gate"
        with self.assertRaises(TimeoutError):
            self.store.claim_handoff("room-b", "decode")
        claim = self.store.claim_handoff("room-b", "decode")
        self.assertEqual(claim.shards, {})
        self.assertEqual(self.store.handoff_status("room-b"), "claimed")
        with self.assertRaises(BufferError):
            source.finish_handoff("room-b")
        self.kv.fail_before_write = "handoff-end"
        with self.assertRaises(TimeoutError):
            claim.abort()
        self.assertEqual(self.store.handoff_status("room-b"), "claimed")
        self.assertIs(self.store.claim_handoff("room-b", "decode"), claim)
        claim.abort()
        source.seal_handoff("room-b", {}, {"shared": []})
        with self.assertRaises(CommitConflict):
            claim.ack()
        source.finish_handoff("room-b")
        self.assertEqual(self.store.handoff_status("room-b"), "aborted")

    def test_pd_claim_cancel_race_and_explicit_deadline(self):
        with ThreadPoolExecutor(max_workers=2) as pool:
            for i in range(12):
                ticket = f"race-{i}"
                source = self.store.private_request()
                ref = source.put("t", b"tail")
                source.seal_handoff(ticket, {"tail": ref}, {})
                barrier = threading.Barrier(2)

                def claim():
                    barrier.wait()
                    try:
                        return self.store.claim_handoff(ticket, "worker")
                    except CommitConflict:
                        return None

                def cancel():
                    barrier.wait()
                    return source.cancel_handoff(ticket)

                a, b = pool.submit(claim), pool.submit(cancel)
                claimed, cancelled = a.result(timeout=4), b.result(timeout=4)
                self.assertEqual(claimed is None, cancelled)
                if claimed is not None:
                    self.assertTrue(self.kv.exist([ref.key])[0])
                    claimed.abort()
                source.finish_handoff(ticket)
                self.assertFalse(self.kv.exist([ref.key])[0])
        late = self.store.private_request()
        late.seal_handoff("expired-room", {}, {})
        self.kv.fail_write = "handoff-gate"
        with self.assertRaises(TimeoutError):
            late.cancel_handoff("expired-room")
        self.assertTrue(late.cancel_handoff("expired-room"))
        with self.assertRaises(CommitConflict):
            self.store.claim_handoff("expired-room", "late-decode")
        late.finish_handoff("expired-room")


    def test_pd_source_capability_recovery_and_tombstone_gc(self):
        legacy = self.store.private_request()
        alias = self.store.private_request(legacy.secret)
        with self.assertRaises(CommitConflict):
            legacy.seal_handoff("exclusive", {}, {})
        alias.close()
        legacy.close()
        source = self.store.private_request()
        ref = source.put("row", b"1234")
        self.kv.fail_write = "handoff-owner"
        with self.assertRaises(TimeoutError):
            source.seal_handoff("restart", {"x": ref}, {})
        resumed = self.store.private_request(source.secret)
        with self.assertRaises(RuntimeError):
            resumed.store.acquire_read(ref)
        resumed.seal_handoff("restart", {"x": ref}, {})
        with self.assertRaises(BufferError):
            self.store.purge_handoffs_offline(["restart"])
        self.assertTrue(resumed.cancel_handoff("restart"))
        self.kv.fail_delete = resumed.store._fence_key
        with self.assertRaises(RuntimeError):
            resumed.finish_handoff("restart")
        resumed.finish_handoff("restart")
        resumed.close()
        self.kv.fail_delete = "handoff-gate"
        with self.assertRaises(RuntimeError):
            self.store.purge_handoffs_offline(["restart"])
        self.store.purge_handoffs_offline(["restart"])
        self.store.purge_handoffs_offline(["restart"])
        self.assertEqual(self.store.handoff_status("restart"), "missing")


    def test_pd_concurrent_decode_sessions_have_one_winner(self):
        owner = self.store.private_request()
        ref = owner.put("source", b"rows")
        with owner.store.acquire_read(ref):
            with self.assertRaises(BufferError):
                owner.seal_handoff("one", {"kv": ref}, {})
        owner.seal_handoff("one", {"kv": ref}, {})
        barrier = threading.Barrier(6)

        def try_claim(i):
            receiver = HiSparseStore(self.kv, 8)
            barrier.wait()
            try:
                return receiver.claim_handoff("one", str(i))
            except CommitConflict:
                return None

        with ThreadPoolExecutor(max_workers=6) as pool:
            winners = [claim for claim in pool.map(try_claim, range(6)) if claim is not None]
        self.assertEqual(len(winners), 1)
        with winners[0].store.acquire_read(ref) as lease:
            self.assertEqual(bytes(lease.view), b"rows")
        winners[0].ack()
        owner.finish_handoff("one")


if __name__ == "__main__":
    unittest.main()
