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
