"""Frozen HSP4 parent groups share calls, never a receipt or lifetime."""
import os
import unittest
from unittest.mock import patch

from test_hisparse_creation import ConfirmedKV
from yr.datasystem.hisparse import CommitConflict, HiSparseStore, ReadWindowFull


@patch.dict(os.environ, DS_NATIVE_PD_EXTENTS="4", DS_NATIVE_PD_PROFILE="1", HISPARSE_CONFIRM_CREATED="1")
class TestParents(unittest.TestCase):
    def store(self, window=512, **opts):
        self.kv = ConfirmedKV()
        self.p = HiSparseStore(self.kv, window, extent_pages=4, profile=True, integrity_mode="standard", **opts)
        self.owner = self.p.private_request()
        self.s = self.owner.store
        self.items = [("x", memoryview(b"abcd")), ("y", memoryview(b"123456"))]

    def test_visibility_replay_and_deletion(self):
        self.store()
        refs = self.owner.put_extents(self.items, 2)
        self.assertEqual(self.s._window.used, 0)
        self.assertEqual([r.offset for r in refs], [0, 2, 0, 2, 4])
        self.assertEqual(self.s.profile_snapshot()["pd_extent_groups"], 1)
        self.assertEqual(self.s.profile_snapshot()["write_data_set_calls"], 1)
        self.assertEqual(self.owner.put_extents(self.items, 2), refs)
        self.assertEqual(self.kv.observed[0], b"abcd")
        self.assertIs(self.kv.observed[0], self.items[0][1].obj)
        self.owner.discard(refs[0])
        with self.assertRaises(CommitConflict):
            self.owner.put_extents(self.items, 2)
        self.assertEqual(self.s._active, {})
        with self.s.acquire_read(refs[1]) as read:
            self.assertEqual(bytes(read.view), b"cd")
        self.owner.close()
        self.assertFalse(self.kv.values)
        self.assertGreater(self.p.profile_snapshot()["pd_delete_calls"], 0)

    def test_conflict_ambiguous_reply_retry(self):
        self.store()
        base = self.s._commit_group

        def delayed(pending, ex):
            base(pending, ex)
            raise TimeoutError

        with patch.object(self.s, "_commit_group", delayed):
            refs = self.owner.put_extents(self.items, 2)
        self.assertEqual(len(refs), 5)
        with self.assertRaises(CommitConflict):
            self.owner.put_extents([("x", memoryview(b"bad!"))], 2)
        self.assertEqual(self.s._window.used, 0)
        self.owner.close()

    def test_partial_failure_and_retry(self):
        self.store()
        original = self.s._commit_group

        def partial(pending, ex):
            original({"x": pending["x"]}, ex)
            raise TimeoutError

        with patch.object(self.s, "_commit_group", partial):
            with self.assertRaises(TimeoutError):
                self.owner.put_extents(self.items, 2)
        self.assertEqual((self.s._window.used, self.s._active, self.s._extents), (0, {}, {}))
        self.assertEqual(len(self.owner.put_extents(self.items, 2)), 5)
        self.owner.close()

    def test_limits(self):
        self.store(window=8)
        with self.assertRaises(ReadWindowFull):
            self.owner.put_extents(self.items, 2)
        for bad in [self.items * 2, [("x", memoryview(bytearray(4)))], [("x", memoryview(b"abc"))], []]:
            with self.assertRaises(ValueError):
                self.owner.put_extents(bad, 2)
        self.assertFalse(self.kv.values)
        self.assertEqual(self.s._window.used, 0)
        self.owner.close()
        self.store(request_index_format="hsp3")
        self.assertEqual(self.s.extent_batch, 0)
        with self.assertRaises(ValueError):
            self.owner.put_extents(self.items, 2)
        self.owner.close()
