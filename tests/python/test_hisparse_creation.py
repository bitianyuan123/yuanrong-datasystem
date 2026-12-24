# Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
# Licensed under the Apache License, Version 2.0.

import hashlib
import os
import unittest
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from unittest.mock import patch

from test_hisparse import GrantKV
from yr.datasystem.hisparse import CommitConflict, HiSparseStore


class ConfirmedKV(GrantKV):
    supports_immutable_confirmed = True

    def supports_exact_packed_intervals(self):
        return True

    def __init__(self):
        super().__init__()
        self.unknown = False
        self.bad = None
        self.observed = []
        self.gets = []
        self.substitute = False

    def get(self, keys):
        self.gets.extend(keys)
        return super().get(keys)

    def set_immutable_batch_confirmed(self, entries, *, durable, frozen, trusted, grant_set):
        if not frozen or trusted != bool(grant_set) or durable:
            raise AssertionError("incorrect frozen or trust policy")
        out = []
        for key, data in entries:
            if not memoryview(data).readonly:
                raise AssertionError("mutable native submission")
            if ".m.data" in key:
                self.observed.append(memoryview(data).obj)
                if self.substitute:
                    self.values[key] = b"!" * len(data)
            fresh = key not in self.values and not self.unknown
            self.set_immutable(key, data, durable=False)
            installed = fresh and grant_set is not None and self.bind
            if installed:
                self.groups.setdefault(grant_set, set()).add(key)
            out.append((fresh, installed))
        return out if self.bad is None else self.bad


class CreationTest(unittest.TestCase):
    def make(self, mode="client", *, bind=False, integrity="standard", profile=True, kv=None):
        self.kv = ConfirmedKV() if kv is None else kv
        self.p = HiSparseStore(self.kv, 8192, extent_pages=8, native_read_mode=mode,
                               native_read_trusted=mode == "client", integrity_mode=integrity,
                               native_commit_bind=bind, profile=profile)
        self.owner = self.p.private_request()
        self.store = self.owner.store

    def test_extent_first_create_and_duplicate(self):
        for mode in ("client", "worker", "off"):
            self.make(mode)
            data = [b"a" * 1024, b"b" * 1024]
            lengths = []
            original = hashlib.sha256

            def record(value=b""):
                lengths.append(len(value))
                return original(value)

            with patch("hashlib.sha256", record):
                refs = self.owner.put_extent("a", data)
            self.assertEqual(lengths.count(2048), 1)
            self.assertFalse(self.kv.gets)
            stats = self.p.profile_snapshot()
            for stage in ("intent", "data", "receipt"):
                self.assertEqual(stats["write_" + stage + "_created_keys"], 1)
            self.assertEqual(stats["write_data_created_bytes"], 2048)
            self.assertEqual(self.store.query_commit("a"), refs[0].parent)
            self.assertEqual(self.owner.put_extent("a", data), refs)
            self.assertEqual(self.kv.reads, [refs[0].parent.key])
            with self.assertRaises(CommitConflict):
                self.owner.put_extent("a", data[::-1])
            self.owner.close()
            self.assertFalse(self.kv.values)

    def test_partial_batch_existing_and_fresh_in_order(self):
        for profile in (False, True):
            for batch in ("0", "1"):
                with patch.dict(os.environ, HISPARSE_NATIVE_NX_BATCH=batch):
                    self.make(profile=profile)
                    old = self.owner.put("b", b"old")
                    with ThreadPoolExecutor(2) as pool:
                        results = self.owner.put_batch([("a", b"aaa"), ("b", b"old"), ("c", b"ccc")], executor=pool)
                    self.assertEqual(results[1], old)
                    self.assertEqual(self.kv.reads, [old.key])
                    if profile:
                        self.assertEqual(self.p.profile_snapshot()["write_confirm_bytes"], 3)
                    self.owner.close()

    def test_failed_batch_drains_and_retries(self):
        self.make()
        self.kv.fail_write = ".m.data3."
        with ThreadPoolExecutor(2) as pool, self.assertRaises(TimeoutError):
            self.owner.put_batch([("a", b"a"), ("b", b"b")], executor=pool)
        self.assertEqual(self.p.window_used, 0)
        self.assertIsNone(self.store.query_commit("a"))
        self.owner.put_batch([("a", b"a"), ("b", b"b")])
        self.assertTrue(self.kv.reads)
        self.owner.close()
        self.assertFalse(self.kv.values)

    def test_old_or_untrusted_paths(self):
        for kv, integrity, enable in ((GrantKV(), "standard", "1"), (ConfirmedKV(), "sample", "1"),
                                      (ConfirmedKV(), "standard", "0")):
            with patch.dict(os.environ, HISPARSE_CONFIRM_CREATED=enable):
                self.make(integrity=integrity, kv=kv)
                self.assertFalse(self.store.confirm_created)
                self.assertEqual(self.owner.put("b", b"old").digest, hashlib.sha256(b"old").hexdigest())
                self.assertEqual(len(kv.reads), 1)
                self.owner.close()
        self.make()
        self.kv.unknown = True
        self.owner.put("unconfirmed", b"old")
        self.assertEqual(len(self.kv.reads), 1)
        self.assertEqual(len(self.kv.gets), 3)
        self.p.put("public", b"data")
        self.assertEqual(len(self.kv.reads), 2)
        self.owner.close()

    def test_no_success_on_wrong_payload_or_invalid_reply(self):
        self.make()
        self.kv.substitute = True
        with self.assertRaises(CommitConflict):
            self.owner.put("x", b"valid")
        self.assertIsNone(self.store.query_commit("x"))
        for reply in ([], [(1, False)], [(True, True)], [None]):
            self.kv.bad = reply
            with self.assertRaisesRegex(RuntimeError, "invalid immutable"):
                self.owner.put("bad", b"data")
        self.assertFalse(self.p.window_used)
        self.owner.close()

    def test_bind_outcome_and_borrow_lifetime(self):
        for bound in (False, True):
            self.make(bind=True)
            self.kv.bind = bound
            data = bytearray(b"frozen")
            lease = self.store.begin_sealed_write("a", memoryview(data).toreadonly())
            ref = self.store.commit(lease)
            self.assertIs(self.kv.observed[0], data)
            self.assertFalse(self.kv.reads)
            self.assertEqual(bool(self.kv.groups), bound)
            self.assertEqual(self.owner.put("a", data), ref)
            self.assertEqual(self.kv.reads, [ref.key])
            self.owner.close()
            self.assertFalse(self.kv.values or self.kv.groups)

    @patch.dict(os.environ, HISPARSE_DECODE_IDENTITY="1", HISPARSE_PRIVATE_DATA_RECEIPT="0")
    def test_terminal_decode_identity_and_visibility(self):
        for mode in ("client", "worker"):
            self.make(mode, bind=mode == "client")
            payload = memoryview(b"payload!")
            lease = self.store.begin_decode_write("seal", payload)
            with patch("hashlib.sha256", wraps=hashlib.sha256) as sha:
                ref = self.store.commit(lease)
                self.assertFalse(any(c.args and c.args[0] == payload for c in sha.call_args_list))
            self.assertIsNone(ref.digest)
            self.assertEqual(self.p.profile_snapshot()["write_decode_identity_bytes"], len(payload))
            self.assertFalse(self.kv.gets)
            self.assertEqual(self.store.query_commit("seal"), ref)
            with self.store.acquire_read(ref) as read:
                self.assertEqual(bytes(read.view), payload)
            leases, stats = self.store.acquire_sparse_reads([(ref, ((1, 2), (5, 1)))])
            self.assertEqual(stats["exact_bytes"], 3)
            self.assertEqual(bytes(leases[0].view), b"aya")
            leases[0].release()
            with self.assertRaises(ValueError):
                self.p.publish_request("unsupported", {"r": (self.store, ref)}, {})
            with self.assertRaises(ValueError):
                self.owner.seal_handoff("blocked", {"r": ref}, {})
            with self.assertRaises(ValueError):
                self.store.acquire_read(replace(ref, key=ref.key + "0"))
            other = self.store.begin_decode_write("seal", memoryview(b"another!"))
            with self.assertRaises(CommitConflict):
                self.store.commit(other)
            self.store.abort(other)
            self.assertEqual(self.store.query_commit("seal"), ref)
            self.owner.close(batch_size=64)
            self.assertFalse(self.kv.groups or self.kv.values or self.p.window_used)

    @patch.dict(os.environ, HISPARSE_DECODE_IDENTITY="1", HISPARSE_PRIVATE_DATA_RECEIPT="0")
    def test_terminal_ambiguous_and_lost_reply(self):
        self.make()
        self.kv.fail_write = ".m.data4."
        lease = self.store.begin_decode_write("op", memoryview(b"this"))
        with self.assertRaises(TimeoutError):
            self.store.commit(lease)
        self.assertIsNone(self.store.query_commit("op"))
        self.kv.values[lease.decode_ref.key] = b"that"
        with self.assertRaises(CommitConflict):
            self.store.commit(lease)
        self.assertIsNone(self.store.query_commit("op"))
        self.kv.values[lease.decode_ref.key] = b"this"
        self.kv.fail_write = ".receipt."
        with self.assertRaises(TimeoutError):
            self.store.commit(lease)
        self.assertEqual(self.store.query_commit("op"), lease.decode_ref)
        self.store.abort(lease)
        self.owner.close()
        self.assertFalse(self.kv.values or self.p.window_used)

    @patch.dict(os.environ, HISPARSE_DECODE_IDENTITY="1", HISPARSE_PRIVATE_DATA_RECEIPT="0")
    def test_disabled_read_policy_only_allows_offline_cleanup(self):
        self.make()
        lease = self.store.begin_decode_write("local", memoryview(b"sealed"))
        ref = self.store.commit(lease)
        with self.assertRaises(ValueError):
            self.store.acquire_read(replace(ref, durable=0))
        self.store._release_all_grants()
        with patch.dict(os.environ, HISPARSE_DECODE_IDENTITY="0"):
            restored = self.p.private_request(self.owner.secret)
            with self.assertRaises(ValueError):
                restored.store.query_commit("local")
            with self.assertRaises(ValueError):
                restored.store.acquire_read(ref)
            restored.store.purge_offline(["local"])
        self.assertFalse(self.kv.values)

    def test_misaddressed_receipt_rejected(self):
        self.make()
        self.owner.put("a", b"data")
        self.kv.values[self.store._key("receipt", "b")] = self.kv.values[self.store._key("receipt", "a")]
        with self.assertRaises(CommitConflict):
            self.store.query_commit("b")
        self.owner.close()
