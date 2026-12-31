# Licensed under the Apache License, Version 2.0.
import os
import unittest
from unittest.mock import patch

import test_hisparse_decode_batch as batch
from yr.datasystem.hisparse import CommitConflict


class PairWriter(batch.Writer):
    lost = unknown_data = unknown_receipt = conflict = False

    def _seal_pairs(self, entries, records, groups):
        self.order = []
        outcomes = []
        self.frozen_data = all(v.readonly for _, v in entries)
        for i, ((key, data), (name, rec)) in enumerate(zip(entries, records)):
            self.order.append("data")
            self.unknown = self.unknown_data
            fresh, installed = self.set_immutable_batch_confirmed(
                [(key, data)], grant_set=groups[i] if groups else None, trusted=bool(groups),
                frozen=True, durable=False)[0]
            self.unknown = False
            confirmed = False
            if fresh:
                self.order.append("receipt")
                if self.conflict:
                    self.values[name] = b"INVALID"
                self.unknown = self.unknown_receipt
                confirmed, _ = self.set_immutable_batch_confirmed(
                    [(name, rec)], grant_set=None, trusted=False, frozen=True, durable=False)[0]
                self.unknown = False
            if self.lost:
                self.lost = False
                raise TimeoutError
            outcomes.append((fresh, installed, confirmed, 10, 20))
        return outcomes


@patch.object(batch, "Writer", PairWriter)
@patch.dict(os.environ, DS_NATIVE_SEAL_PAIRS="1", DS_NATIVE_SEAL_PHASE="all")
class TestPair(unittest.TestCase):
    open_pages = batch.DecodeBatchTest.open_pages

    def test_fast_and_reconcile(self):
        for mode in ("fast", "unknown_data", "unknown_receipt"):
            for bind in (False, True):
                self.open_pages(bind)
                setattr(self.kv, mode, True)
                refs = self.commit(self.pages)
                self.assertTrue(self.kv.frozen_data)
                groups = self.parent.profile_snapshot()
                self.assertEqual(groups["write_pair_retry_keys"], 0 if mode == "fast" else 2)
                self.assertEqual(groups["write_pair_keys"], 2)
                self.assertEqual(self.kv.order, (["data"] if mode == "unknown_data" else ["data", "receipt"]) * 2)
                self.assertEqual(self.b.store.query_commit("same"), refs[1])
                self.a.close()
                self.b.close()
                self.assertFalse(self.kv.values)

    def test_partial_retry(self):
        self.open_pages()
        self.kv.lost = True
        with self.assertRaises(TimeoutError):
            self.commit(self.pages)
        self.assertEqual(self.parent.window_used, 11)
        self.assertIsNone(self.b.store.query_commit("same"))
        self.assertEqual(self.commit(self.pages), [w.decode_ref for w in self.pages])
        self.a.close()
        self.b.close()
        self.assertFalse(self.kv.groups)
        self.assertFalse(self.kv.values)

    def test_conflict_prevents_install(self):
        self.open_pages()
        self.kv.conflict = True
        with self.assertRaises(CommitConflict):
            self.commit(self.pages)
        self.assertEqual(self.parent.window_used, 11)
        for w in self.pages:
            w.store.abort(w)
        self.assertFalse(self.parent.window_used)
