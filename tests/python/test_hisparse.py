# Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
# Licensed under the Apache License, Version 2.0.

import json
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
    HiSparseStore,
    HostCacheDrainError,
    IncompletePublication,
    IncompleteRelease,
    ObjectRef,
    PrefixUnavailableError,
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
