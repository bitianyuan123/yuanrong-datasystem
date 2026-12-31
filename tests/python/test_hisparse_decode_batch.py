# Licensed under the Apache License, Version 2.0.
import os
import unittest
from unittest.mock import patch

from test_hisparse_creation import ConfirmedKV
from yr.datasystem.hisparse import HiSparseStore, CommitConflict


class Writer(ConfirmedKV):
    supports_immutable_groups = True
    lose = False

    def set_immutable_batch_confirmed(self, entries, *, grant_set, **kwargs):
        self.calls.append(len(entries))
        groups = grant_set or [None] * len(entries)
        if isinstance(groups, str):
            groups = [groups] * len(entries)
        replies = []
        for (key, value), group in zip(entries, groups):
            replies += super().set_immutable_batch_confirmed([(key, value)], grant_set=group, **kwargs)
            if self.lose and ".m.data" in key:
                self.lose = False
                raise RuntimeError("lost at owner")
        return replies


class DecodeBatchTest(unittest.TestCase):
    def open_pages(self, bind=True, receipt=False):
        self.kv = Writer()
        self.kv.calls = []
        with patch.dict(os.environ, HISPARSE_DECODE_IDENTITY="1", HISPARSE_PRIVATE_DATA_RECEIPT=str(int(receipt))):
            self.parent = HiSparseStore(self.kv, 8192, native_read_mode="client", native_read_trusted=True,
                                        native_commit_bind=bind, profile=True, integrity_mode="standard")
            self.a, self.b = self.parent.private_request(), self.parent.private_request()
        self.pages = [owner.store.begin_decode_write("same", memoryview(data))
                      for owner, data in zip((self.a, self.b), (b"first", b"second"))]
        self.commit = self.a.store.commit_decode_batch

    def test_separate_grants_and_reclaim(self):
        self.open_pages()
        a, b = self.commit(self.pages)
        self.assertEqual(self.kv.calls, [2, 2, 2])
        self.assertEqual(self.parent.window_used, 0)
        self.assertEqual(self.parent.profile_snapshot()["write_decode_batch_pages"], 2)
        self.assertEqual(len(self.kv.groups), 2)
        self.assertEqual(self.a.store.commit(self.pages[0]), a)
        self.assertFalse(self.kv.reads)
        self.a.close()
        self.assertNotIn(a.key, self.kv.values)
        self.assertEqual(self.kv.values[b.key], b"second")
        self.assertIn({b.key}, self.kv.groups.values())
        self.b.close()
        self.assertFalse(self.kv.values)

    def test_data_receipts_local_and_ambiguous_replay(self):
        self.open_pages(False, True)
        refs = self.commit(self.pages)
        self.assertEqual(self.kv.calls, [2, 2])
        self.assertEqual(self.a.store.query_commit("same"), refs[0])
        self.a.close()
        self.b.close()
        self.open_pages()
        self.kv.lose = True
        with self.assertRaises(RuntimeError):
            self.commit(self.pages)
        self.assertEqual(self.parent.window_used, 11)
        for page in self.pages:
            self.assertEqual(page.store.commit(page), page.decode_ref)
        self.assertEqual(self.parent.window_used, 0)
        self.a.close()
        self.b.close()
        self.assertFalse(self.kv.values)

    def test_decline_and_conflict(self):
        self.open_pages()
        with self.assertRaises(ValueError):
            self.commit(self.pages[:1] * 2)
        self.kv.supports_immutable_groups = False
        self.assertIs(self.commit(self.pages), NotImplemented)
        self.assertFalse(self.kv.calls)
        self.kv.supports_immutable_groups = True
        self.kv.values[self.pages[1].decode_ref.key] = b"BADBAD"
        with self.assertRaises(CommitConflict):
            self.commit(self.pages)
        for w in self.pages:
            self.assertEqual(w._state, "open")
            w.store.abort(w)
        self.a.close()
        self.b.close()

    @patch.dict(os.environ, HISPARSE_PRIVATE_DATA_RECEIPT="0", HISPARSE_DECODE_DATA_RECEIPT="1")
    def test_only_fresh_decode_requests_use_owner_data_receipts(self):
        kv = Writer()
        kv.calls = []
        parent = HiSparseStore(kv, 8192, native_read_mode="client", native_read_trusted=True,
                               native_commit_bind=True, profile=True, integrity_mode="standard")
        history = parent.private_request()
        self.assertFalse(history.secret.startswith("dr1-"))
        history.close()
        a, b = parent.private_decode_request(), parent.private_decode_request()
        self.assertTrue(a.secret.startswith("dr1-"))
        leases = [req.store.begin_decode_write("page", memoryview(data))
                  for req, data in ((a, b"first"), (b, b"other"))]
        refs = a.store.commit_decode_batch(leases)
        self.assertEqual(kv.calls, [2, 2])
        self.assertFalse(kv.reads)
        self.assertEqual(len(kv.groups), 2)
        stats = parent.profile_snapshot()
        self.assertEqual(stats["write_data_receipts"], 2)
        self.assertFalse(stats.get("write_receipt_set_keys"))
        self.assertEqual(a.store.query_commit("page"), refs[0])
        restored = parent.private_request(a.secret)
        self.assertEqual(restored.store.query_commit("page"), refs[0])
        a.close()
        self.assertNotIn(refs[0].key, kv.values)
        self.assertEqual(kv.values[refs[1].key], b"other")
        restored.store.purge_offline([])
        b.close()
        self.assertFalse(kv.values)

    @patch.dict(os.environ, HISPARSE_PRIVATE_DATA_RECEIPT="0", HISPARSE_DECODE_DATA_RECEIPT="1")
    def test_unconfirmed_or_strict_mode_preserves_old_receipts(self):
        kv = Writer()
        for mode, confirm in (("strict", "1"), ("standard", "0")):
            with patch.dict(os.environ, HISPARSE_CONFIRM_CREATED=confirm):
                parent = HiSparseStore(kv, 8192, integrity_mode=mode)
                req = parent.private_decode_request()
                self.assertFalse(req.secret.startswith("dr1-"))
                req.close()

    def test_parallel_policy_limits_the_target_phase_only(self):
        class RecordingWriter(Writer):
            def prepare_native_seals(self):
                self.ready = True

            def set_immutable_batch_confirmed(self, entries, *, parallel=True, **kwargs):
                self.parallel.append(parallel)
                return super().set_immutable_batch_confirmed(entries, **kwargs)

        for phase, expected in (("data", [False, True, False]), ("metadata", [True, False, True]),
                                ("all", [True, True, True])):
            kv = RecordingWriter()
            kv.calls, kv.parallel = [], []
            with patch.dict(os.environ, DS_NATIVE_SEAL_PHASE=phase, DS_NATIVE_SEAL_WRITERS="2",
                            HISPARSE_REUSE_PRIVATE_CONFIG="1", HISPARSE_PRIVATE_DATA_RECEIPT="0"):
                parent = HiSparseStore(kv, 8192, integrity_mode="standard")
                self.assertTrue(kv.ready)
                a, b = parent.private_request(), parent.private_request()
                pages = [owner.store.begin_decode_write("id", memoryview(b"kv")) for owner in (a, b)]
                refs = a.store.commit_decode_batch(pages)
                self.assertEqual(kv.parallel, expected)
                self.assertEqual(a.store.query_commit("id"), refs[0])
                self.assertEqual(b.store.query_commit("id"), refs[1])
                a.close()
                b.close()
                self.assertFalse(kv.values)

    @patch.dict(os.environ, HISPARSE_DECODE_DATA_RECEIPT="1", HISPARSE_REUSE_PRIVATE_CONFIG="1")
    def test_fresh_decode_failure_keeps_original_grant_identity_until_recovery(self):
        kv = Writer()
        kv.calls = []
        parent = HiSparseStore(kv, 8192, native_read_mode="client", native_read_trusted=True,
                               native_commit_bind=True, profile=True, integrity_mode="standard")
        a, b = parent.private_decode_request(), parent.private_decode_request()
        pages = [req.store.begin_decode_write("id", memoryview(data)) for req, data in ((a, b"123"), (b, b"456"))]
        kv.lose = True
        with self.assertRaisesRegex(RuntimeError, "lost at owner"):
            a.store.commit_decode_batch(pages)
        self.assertIsNone(b.store.query_commit("id"))
        previous = a.store.query_commit("id")
        self.assertIsNotNone(previous)
        self.assertEqual(parent.window_used, 6)
        refs = a.store.commit_decode_batch(pages)
        self.assertEqual(refs[0], previous)
        self.assertEqual(parent.window_used, 0)
        self.assertEqual(b.store.query_commit("id"), refs[1])
        a.close()
        b.close()
        self.assertFalse(kv.values)
        self.assertFalse(kv.groups)
