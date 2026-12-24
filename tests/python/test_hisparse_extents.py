# Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
# Licensed under the Apache License, Version 2.0.

from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
import unittest

from test_hisparse import GrantKV
from yr.datasystem.hisparse import HiSparseStore, PageSlice, _SliceTable


class ExtentTest(unittest.TestCase):
    def setUp(self):
        self.a, self.b = GrantKV(), GrantKV()
        self.a.values = self.b.values
        self.data = [bytes(range(i * 32, i * 32 + 32)) for i in range(6)]
        self.p = self.store()
        self.owner = self.p.private_request()
        self.pages = self.owner.put_extent("batch", self.data)
        self.parent = self.pages[0].parent

    def store(self, mode="client", **options):
        return HiSparseStore(self.a, 8192, owner_client=self.b, native_read_mode=mode,
                             native_read_trusted=mode == "client", integrity_mode="standard",
                             extent_pages=64, profile=True, **options)

    def publish(self, names=None):
        names = names or [f"source/L/{i}" for i in range(len(self.pages))]
        return self.p.publish_request("req", {k: (self.owner.store, ref)
                                              for k, ref in zip(names, self.pages)}, {"steps": 128})

    def test_both_routes(self):
        for mode in ("client", "worker"):
            self.setUp()
            offer = self.publish()
            d = self.store(mode, native_read_prebind="all", native_read_prebind_bytes=192)
            claim = d.claim_request("req", "D", expected_metadata={"steps": 128})
            self.assertEqual(list(claim.shards.values()), list(self.pages))
            self.assertTrue(self.b.values[offer._part(0)].startswith(b"HSP3"))
            adopted = claim.adopt()
            self.assertEqual(adopted.prepare_native_reads(["source/L/2", "source/L/4"]), 1)
            claim.ack()
            self.p.finish_request("req")
            active = self.a if mode == "worker" else self.b
            self.assertEqual(active.prepares, [(mode, [self.parent.key])])
            before = len(active.requests)
            reqs = [(adopted, self.pages[i], ((0, 3), (28, 4))) for i in (4, 2, 1)]
            leases, stats = d.acquire_scoped_sparse_reads(reqs)
            self.assertEqual((len(active.requests) - before, stats["native_keys"], stats["exact_bytes"]), (1, 1, 21))
            self.assertEqual(active.requests[-1], [(self.parent.key, start, n) for start, n in
                                                    ((32, 3), (60, 7), (92, 4), (128, 3), (156, 4))])
            for i, lease in zip((4, 2, 1), leases):
                self.assertEqual(bytes(lease.view), self.data[i][:3] + self.data[i][-4:])
                self.assertEqual(lease.ranges, ((0, 3), (28, 4)))
                with self.assertRaises(BufferError):
                    adopted.close()
                lease.release()
            self.assertEqual(d.window_used, 0)
            adopted.close()
            self.assertFalse(active.groups)
            self.assertNotIn(self.parent.key, self.b.values)

    def test_partial_scope_and_budget(self):
        self.publish(["7/kv0", "8/kv0", "9/kv0", "tail"])
        d = self.store(native_read_prebind="all", native_read_prebind_bytes=191)
        claim = d.claim_request("req", "D")
        self.assertEqual(claim.shards["9/kv0"], self.pages[2])
        self.assertEqual(claim.shards["tail"], self.pages[3])
        adopted = claim.adopt()
        with self.assertRaises(BufferError):
            adopted.prepare_native_reads(["tail"])
        for bad in (self.parent, self.pages[4], replace(self.pages[0], digest="0" * 64)):
            with self.assertRaises(ValueError):
                adopted.acquire_read(bad)
            with self.assertRaises(ValueError):
                d.acquire_scoped_sparse_reads([(adopted, bad, [(0, 2)])])
        for bad in (((31, 2),), ((0, -1),), ((-1, 1),)):
            with self.assertRaises(ValueError):
                adopted.acquire_sparse_reads([(self.pages[0], bad)])
        claim.abort()
        self.p.finish_request("req")
        self.assertNotIn(self.parent.key, self.b.values)

    def test_slice_lifetime(self):
        a = self.owner.store
        with ThreadPoolExecutor(1) as executor:
            with a.prefetch(self.pages[1], executor=executor).result() as lease:
                self.assertEqual(bytes(lease.view), self.data[1])
                for r in self.pages[:-1]:
                    self.owner.discard(r)
                with self.assertRaises(BufferError):
                    self.owner.discard(self.pages[-1])
        with self.assertRaises(ValueError):
            self.owner.discard(self.pages[0])
        with a.acquire_read(self.pages[-1]) as last:
            self.assertEqual(bytes(last.view), self.data[-1])
        self.owner.discard(self.pages[-1])
        self.assertNotIn(self.parent.key, self.b.values)

    def test_alias_and_mixed_requests(self):
        another = self.p.private_request()
        second = another.put_extent("batch", self.data[::-1])
        single = another.put("tail", b"tail")
        refs = [self.pages[0], self.pages[0], second[1], single]
        leases, stats = self.p.acquire_scoped_sparse_reads(
            [(self.owner.store if i < 2 else another.store, ref, ((i, 1),)) for i, ref in enumerate(refs)])
        self.assertEqual([bytes(buf.view) for buf in leases], [b"\0", b"\1", self.data[4][2:3], b"l"])
        for lease in leases:
            lease.release()
        self.assertEqual(stats["exact_bytes"], 4)
        self.assertEqual(self.p.window_used, 0)
        another.close()

    def test_digest_bounds_and_corruption(self):
        with self.assertRaises(ValueError):
            PageSlice(self.parent, 31, 32, self.pages[1].digest)
        with self.assertRaises(ValueError):
            self.owner.put_extent("bad", [b"x", b"xx"])
        with self.assertRaises(ValueError):
            self.owner.store.acquire_read(replace(self.pages[2], offset=0))
        index = self.publish()
        data = self.b.values[index._part(0)]
        for bad in (data[:9], data[:-1], data + b"."):
            with self.assertRaises(ValueError):
                _SliceTable.unpack(bad)

    def test_chunk_verification_and_short_response(self):
        store = HiSparseStore(self.b, 8192, sparse_chunk_bytes=8, native_read_mode="client",
                              native_read_trusted=True, extent_pages=4)
        owner = store.private_request()
        refs = owner.put_extent("batch", self.data[:4])
        key = refs[0].parent.key
        leases, _ = owner.store.acquire_sparse_reads([(refs[1], [(4, 1)])])
        with leases[0] as lease:
            self.assertEqual(bytes(lease.view), self.data[1][:8])
        self.b.values[key] = b"x" * 128
        with self.assertRaises(ValueError):
            owner.store.acquire_sparse_reads([(refs[2], [(5, 1)])])
        self.assertEqual(store.window_used, 0)
        self.b.fail = True
        with self.assertRaises(RuntimeError):
            owner.store.acquire_read(refs[1])
        self.assertEqual(store.window_used, 0)

    def test_split_and_reassembly(self):
        owner = self.p.private_request()
        pages = owner.put_extent("big", [self.data[i % 6] * 4 for i in range(32)])
        ranges = tuple((i * 8, 1) for i in range(12))
        leases, stats = owner.store.acquire_sparse_reads([(ref, ranges) for ref in pages])
        self.assertGreater(stats["sparse_split_plans"], 0)
        for i, lease in enumerate(leases):
            with lease:
                self.assertEqual(bytes(lease.view), (self.data[i % 6] * 4)[:96:8])
        self.assertEqual(self.p.window_used, 0)


    def test_commit_and_registration_are_one_operation(self):
        from threading import Event
        from unittest.mock import patch
        sealed, resume = Event(), Event()
        commit = self.owner.store.commit

        def hold(write):
            result = commit(write)
            sealed.set()
            if not resume.wait(5):
                raise TimeoutError("registration did not resume")
            return result

        with ThreadPoolExecutor(1) as executor, patch.object(self.owner.store, "commit", hold):
            future = executor.submit(self.owner.put_extent, "pending", self.data)
            try:
                self.assertTrue(sealed.wait(5))
                with self.assertRaises(BufferError):
                    self.owner.close()
                with self.assertRaises(BufferError):
                    self.publish()
            finally:
                resume.set()
            refs = future.result()
        with self.owner.store.acquire_read(refs[5]) as lease:
            self.assertEqual(lease.view, self.data[5])
        self.owner.close()

    def test_queued_prefetch_reserves_window_and_protects_reader(self):
        from threading import Event
        resume = Event()
        with ThreadPoolExecutor(1) as executor:
            executor.submit(resume.wait, 5)
            try:
                pending = self.owner.store.prefetch(self.pages[0], executor=executor)
                self.assertEqual(self.p.window_used, 32)
                self.assertTrue(pending.cancel())
                with self.assertRaises(BufferError):
                    self.owner.close()
            finally:
                resume.set()
        self.assertEqual(self.p.window_used, 0)
        self.owner.close()
