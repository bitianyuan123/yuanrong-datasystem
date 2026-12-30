# Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
# Licensed under the Apache License, Version 2.0.

import os
from dataclasses import replace
import unittest
from unittest.mock import Mock, patch

from test_hisparse import GrantKV
from yr.datasystem.hisparse import HiSparseStore


class RowScopeTest(unittest.TestCase):
    def setUp(self):
        self.kv = GrantKV()
        self.backend = Mock()
        self.kv.supports_native_rows = lambda: True
        self.kv.native_row_backend = lambda: self.backend
        self.store = HiSparseStore(self.kv, 4096, native_read_mode="worker",
                                   integrity_mode="standard", extent_pages=4)
        self.req = self.store.private_request()
        self.owner = self.req.store
        self.index = self.store.new_row_index(4)
        self.scope = self.backend.NewRowDomain.return_value.scope.return_value
        self.grant = self.scope.parent.return_value
        self.table = self.backend.NewRowDomain.return_value.table.return_value

    def test_revoke_only_one_slice_and_guard_last_parent(self):
        x, y = self.req.put_extent("batch", [b"0123", b"4567"])
        self.assertTrue(self.index.set(0, self.owner, x, 15))
        self.assertTrue(self.index.set(1, self.owner, y, 3))
        self.scope.parent.assert_called_once_with(x.parent.key, 8, 4)
        self.table.set.assert_called_with(1, self.grant, 4, 3)
        self.assertFalse(self.index.set(2, self.owner, x.parent, 15))
        self.table.erase.assert_called_with(2)
        self.grant.retire.return_value = False
        self.req.discard(x)
        self.grant.revoke.assert_called_once_with(0)
        self.grant.retire.assert_not_called()
        with self.assertRaises(ValueError):
            self.index.set(0, self.owner, x, 15)
        self.table.erase.assert_called_with(0)
        self.assertTrue(self.index.set(1, self.owner, y, 15))
        with self.assertRaises(BufferError):
            self.req.discard(y)
        self.assertIn(y.parent.key, self.kv.values)
        self.grant.retire.return_value = True
        self.req.discard(y)
        self.assertNotIn(y.parent.key, self.kv.values)

    def test_failed_retirement_cannot_reinstall_an_index(self):
        ref = self.req.put("tail", b"0123")
        self.assertTrue(self.index.set(0, self.owner, ref, 15))
        with patch.object(self.owner, "_delete_existing", side_effect=TimeoutError):
            with self.assertRaises(TimeoutError):
                self.req.discard(ref)
        self.grant.retire.assert_called_once()
        with self.assertRaises(BufferError):
            self.index.set(0, self.owner, ref, 15)
        self.req.discard(ref)
        self.assertFalse(self.index.set(0, self.owner, ref, 15))
        self.grant.retire.assert_called_once()
        self.assertNotIn(ref.key, self.kv.values)

    def test_close_waits_for_native_scope_before_batch_cleanup(self):
        ref = self.req.put("tail", b"0123")
        self.assertTrue(self.index.set(0, self.owner, ref, 15))
        self.scope.close.return_value = False
        with self.assertRaises(BufferError):
            self.req.close(batch_size=4)
        self.assertIn(ref.key, self.kv.values)
        self.assertTrue(self.index.set(0, self.owner, ref, 15))
        self.scope.close.return_value = True
        self.req.close(batch_size=4)
        with self.assertRaises(ValueError):
            self.index.set(0, self.owner, ref, 15)
        self.assertNotIn(ref.key, self.kv.values)

    def test_offline_purge_can_retry_but_no_longer_admits_rows(self):
        ref = self.req.put("tail", b"0123")
        self.assertTrue(self.index.set(0, self.owner, ref, 15))
        self.scope.close.return_value = False
        with self.assertRaises(BufferError):
            self.owner.purge_offline(["tail"])
        self.assertTrue(self.index.set(0, self.owner, ref, 15))
        self.scope.close.return_value = True
        with patch.object(self.owner, "_delete_existing", side_effect=TimeoutError):
            with self.assertRaises(TimeoutError):
                self.owner.purge_offline(["tail"])
        with self.assertRaises(ValueError):
            self.index.set(0, self.owner, ref, 15)
        self.owner.purge_offline(["tail"])
        self.assertNotIn(ref.key, self.kv.values)

    def test_adopted_sources_can_share_an_operation_name(self):
        other = self.store.private_request()
        left = self.req.put("tail", b"abcd")
        right = other.put("tail", b"efgh")
        self.store.publish_request("req", {"a": (self.owner, left), "b": (other.store, right)}, {})
        claim = self.store.claim_request("req", "D")
        adopted = claim.adopt()
        claim.ack()
        self.store.finish_request("req")
        a, b = Mock(), Mock()
        self.scope.parent.side_effect = [a, b]
        self.assertTrue(self.index.set(0, adopted, left, 15))
        self.table.set.assert_called_with(0, a, 0, 15)
        self.assertTrue(self.index.set(1, adopted, right, 15))
        self.table.set.assert_called_with(1, b, 0, 15)
        adopted.close()

    def test_request_transfer_checks_permissions_and_drain(self):
        x, y = self.req.put_extent("batch", [b"0123", b"4567"])
        self.assertTrue(self.index.set(0, self.owner, x, 15))
        entries = {"layer/0": (self.owner, x)}
        self.scope.close.return_value = False
        with self.assertRaises(BufferError):
            self.store.publish_request("req", entries, {})
        self.scope.close.return_value = True
        self.store.publish_request("req", entries, {})
        with self.assertRaises(RuntimeError):
            self.index.set(0, self.owner, x, 15)
        claim = self.store.claim_request("req", "D")
        adopted = claim.adopt()
        claim.ack()
        self.store.finish_request("req")
        for bad in (x.parent, y, replace(x, digest="a" * 64)):
            with self.assertRaises(ValueError):
                self.index.set(1, adopted, bad, 15)
        self.assertTrue(self.index.set(0, adopted, x, 15))
        self.scope.close.return_value = False
        with self.assertRaises(BufferError):
            adopted.close()
        self.assertIn(x.parent.key, self.kv.values)
        self.scope.close.return_value = True
        adopted.close()
        with self.assertRaises(ValueError):
            self.index.set(0, adopted, x, 15)
        self.assertNotIn(x.parent.key, self.kv.values)


class NativeTicketTest(unittest.TestCase):
    def test_invalid_placement(self):
        for count, cpus in (("9", ""), ("2", "0,0"), ("2", "0"), ("1", "-1")):
            with patch.dict(os.environ, DS_NATIVE_READ_ASYNC_THREADS=count, DS_NATIVE_READ_ASYNC_CPUS=cpus):
                with self.assertRaises(ValueError):
                    HiSparseStore(GrantKV(), 4096)

    def test_bounded_retirement_and_error_drain(self):
        from yr.datasystem.hisparse import _IndexedTicket

        with patch.dict(os.environ, DS_NATIVE_READ_ASYNC_THREADS="2", DS_NATIVE_READ_ASYNC_CPUS="",
                        DS_NATIVE_READ_OWNER_RETIRE="1"):
            store = HiSparseStore(GrantKV(), 4096)
        pool = store._reads

        def ticket(job):
            pool.reserve_plan(16)
            batch, status = Mock(), Mock()
            status.is_error.return_value = False
            batch.plan.size = 16
            job.wait.return_value = ((batch, status, bytes(16), 2), 1, 8, 3)
            job.drain.return_value = (1, 2)
            return _IndexedTicket(pool, job, 16, False, False)

        owner, other = Mock(), Mock()
        t = ticket(owner)
        lease = t.result()
        t.close()
        owner.retire.assert_not_called()
        with self.assertRaises(RuntimeError):
            t.result()
        lease.release()
        lease.release()
        owner.retire.assert_called_once_with(True)
        owner.drain.assert_not_called()
        self.assertEqual(store.window_used, 16)
        owner.drain.side_effect = TimeoutError
        with self.assertRaises(TimeoutError):
            ticket(other).result().release()
        other.drain.assert_called_once()
        self.assertEqual(store.window_used, 0)
        t = ticket(Mock())
        t.close()
        t.close()
        self.assertEqual(store.window_used, 0)
