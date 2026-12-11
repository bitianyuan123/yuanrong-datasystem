# Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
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

"""Conformance cases for a page backend. Every implementation of the page and transfer interface runs the same cases.

A backend under test is a unittest.TestCase subclass of `BackendConformance` that returns the backend from
`make_backend()`; the backend closes itself in `close()`. The cases use only the adapter contract: resolve, prefetch,
leases, commit, conditional publication, row gather and block write. The native reference library runs them in
test_native_backend.py; the DataSystem worker and the NPU backend run the same cases before an adapter uses them.

    class WorkerBackendConformance(BackendConformance, unittest.TestCase):
        def make_backend(self):
            return WorkerBackend(...)
"""
from __future__ import annotations

import numpy as np

from yr.datasystem.hisparse_onload.contract import (
    Access, AckLevel, CommitState, GatherPlan, Locality, Manifest, ObjectRef, RowLayout, ShardRef, Status, Terminal,
    WriteIntent, WriteRange,
)

PAGE_ROWS, ROW_BYTES = 8, 16
PAGE_BYTES = PAGE_ROWS * ROW_BYTES


def page_bytes(seed: int) -> np.ndarray:
    return (np.arange(PAGE_BYTES, dtype=np.uint8) * np.uint8(seed + 1) + np.uint8(seed)).astype(np.uint8)


class BackendConformance:
    """Mixin above unittest.TestCase in a subclass; the mixin alone is never collected."""

    def make_backend(self):
        raise NotImplementedError

    def setUp(self) -> None:
        self.backend = self.make_backend()

    def tearDown(self) -> None:
        self.backend.close()

    def local(self, key: str) -> bool:
        return int(self.backend.locality(key)) == int(Locality.LOCAL)

    def put(self, key: str, payload: np.ndarray):
        status, lease = self.backend.begin_write(WriteIntent(key, key, "kv", int(payload.size), True, 0, 0))
        self.assertEqual(status, Status.OK)
        status, binding = self.backend.bind(lease, Access.WRITE)
        self.assertEqual(status, Status.OK)
        layout = RowLayout.linear(1, payload.size)
        completion = self.backend.write_blocks(binding, layout, layout, [WriteRange(0, 0, 0, 1)], payload)
        self.assertEqual(completion.terminal, Terminal.OK)
        status, receipt = self.backend.commit(lease, int(payload.size), 0, AckLevel.OWNER)
        self.assertEqual(status, Status.OK)
        return receipt

    def publish(self, key: str, version: int) -> None:
        status, receipt = self.backend.publish_manifest(
            Manifest(key, "conformance", PAGE_ROWS, (ShardRef(key, version, PAGE_BYTES, 0),)), AckLevel.OWNER)
        self.assertEqual(status, Status.OK)
        self.assertEqual(receipt.state, CommitState.COMMITTED)

    def bind_read(self, key: str, version: int):
        status, lease = self.backend.acquire_read(ObjectRef(key, version), version)
        self.assertEqual(status, Status.OK)
        status, binding = self.backend.bind(lease, Access.READ)
        self.assertEqual(status, Status.OK)
        return lease, binding

    def read(self, key: str, version: int) -> np.ndarray:
        lease, binding = self.bind_read(key, version)
        destination = np.full(PAGE_BYTES, 0xEE, dtype=np.uint8)
        layout = RowLayout.linear(1, PAGE_BYTES)
        completion = self.backend.gather_rows(binding, layout, layout, GatherPlan(0, np.zeros((1, 3), dtype=np.int64)),
                                             destination, 1)
        self.backend.release(lease)
        self.assertEqual(completion.terminal, Terminal.OK)
        return destination

    def test_written_page_is_local_and_visible_to_lookups_only_once_published(self):
        receipt = self.put("page.a", page_bytes(3))
        hint = self.backend.resolve(["page.a"])[0]
        self.assertTrue(self.local("page.a"))
        self.assertEqual(hint.content_version, receipt.content_version)
        self.assertLess(hint.manifest_version, 0)
        self.publish("page.a", receipt.content_version)
        self.assertGreaterEqual(self.backend.resolve(["page.a"])[0].manifest_version, 0)
        np.testing.assert_array_equal(self.read("page.a", receipt.content_version), page_bytes(3))

    def test_commit_is_idempotent_per_operation_and_refuses_another_digest(self):
        status, lease = self.backend.begin_write(WriteIntent("page.b", "page.b", "kv", PAGE_BYTES, True, 0, 0))
        _, binding = self.backend.bind(lease, Access.WRITE)
        layout = RowLayout.linear(1, PAGE_BYTES)
        self.backend.write_blocks(binding, layout, layout, [WriteRange(0, 0, 0, 1)], page_bytes(4))
        status, receipt = self.backend.commit(lease, PAGE_BYTES, 0, AckLevel.OWNER)
        self.assertEqual(status, Status.OK)
        status, again = self.backend.commit(lease, PAGE_BYTES, 0, AckLevel.OWNER)
        self.assertEqual((status, again.content_version), (Status.OK, receipt.content_version))
        status, _ = self.backend.commit(lease, PAGE_BYTES, 12345, AckLevel.OWNER)
        self.assertEqual(status, Status.CONFLICT)
        status, queried = self.backend.query_commit(lease.op_id)
        self.assertEqual((status, queried.state), (Status.OK, CommitState.COMMITTED))

    def test_lease_pins_the_page_and_eviction_respects_it(self):
        receipt = self.put("page.c", page_bytes(5))
        version = receipt.content_version
        lease, _ = self.bind_read("page.c", version)
        self.assertNotEqual(self.backend.evict("page.c"), Status.OK)
        self.assertEqual(self.backend.release(lease), Status.OK)
        self.assertEqual(self.backend.evict("page.c"), Status.OK)
        self.assertFalse(self.local("page.c"))
        results = self.backend.prefetch([ObjectRef("page.c", version)], PAGE_BYTES * 4)
        waiting = [reference for reference, status in results if status == Status.PENDING]
        for reference in waiting:
            self.backend.finish_transfer(reference.key, reference.content_version)
        statuses = self.backend.poll_prefetch(len(waiting)) if waiting else [status for _, status in results]
        self.assertEqual(statuses, [Status.OK])
        self.assertTrue(self.local("page.c"))
        np.testing.assert_array_equal(self.read("page.c", version), page_bytes(5))

    def test_published_page_is_never_replaced_in_place(self):
        receipt = self.put("page.d", page_bytes(6))
        self.publish("page.d", receipt.content_version)
        status, lease = self.backend.begin_write(WriteIntent("page.d", "page.d", "kv", PAGE_BYTES, True, 0, 0))
        self.assertEqual(status, Status.OK)
        _, binding = self.backend.bind(lease, Access.WRITE)
        layout = RowLayout.linear(1, PAGE_BYTES)
        self.backend.write_blocks(binding, layout, layout, [WriteRange(0, 0, 0, 1)], page_bytes(9))
        status, _ = self.backend.commit(lease, PAGE_BYTES, 0, AckLevel.OWNER)
        self.assertEqual(status, Status.CONFLICT)
        self.assertEqual(self.backend.abort(lease), Status.OK)
        np.testing.assert_array_equal(self.read("page.d", receipt.content_version), page_bytes(6))

    def test_gather_moves_the_selected_rows_and_rejects_a_plan_with_one_bad_entry(self):
        first = self.put("page.e0", page_bytes(1)).content_version
        second = self.put("page.e1", page_bytes(2)).content_version
        pages = [self.read("page.e0", first), self.read("page.e1", second)]
        layout = RowLayout.linear(PAGE_ROWS, ROW_BYTES)
        destination = np.full(24 * ROW_BYTES, 0xEE, dtype=np.uint8)
        expected = destination.copy()
        plans = [(("page.e0", first), np.array([[0, 1, 0], [0, 7, 23]])),
                 (("page.e1", second), np.array([[0, 7, 5], [0, 0, 17]]))]
        for index, ((key, version), entries) in enumerate(plans):
            for _, src_row, dst_row in entries:
                source = int(src_row) * ROW_BYTES
                target = int(dst_row) * ROW_BYTES
                expected[target:target + ROW_BYTES] = pages[index][source:source + ROW_BYTES]
            lease, binding = self.bind_read(key, version)
            completion = self.backend.gather_rows(binding, layout, layout, GatherPlan(0, entries), destination, 24)
            self.assertEqual((completion.terminal, completion.done), (Terminal.OK, len(entries)))
            self.backend.release(lease)
        np.testing.assert_array_equal(destination, expected)
        lease, binding = self.bind_read("page.e0", first)
        completion = self.backend.gather_rows(binding, layout, layout,
                                              GatherPlan(0, np.array([[0, 1, 0], [0, PAGE_ROWS, 1]])), destination, 24)
        self.backend.release(lease)
        self.assertNotEqual(completion.terminal, Terminal.OK)
        np.testing.assert_array_equal(destination, expected)

    def test_pending_prefetch_completes_only_through_its_transfer(self):
        receipt = self.put("page.f", page_bytes(7))
        version = receipt.content_version
        self.backend.evict("page.f")
        self.backend.defer_transfers(True)
        self.assertEqual(self.backend.prefetch([ObjectRef("page.f", version)], PAGE_BYTES)[0][1], Status.PENDING)
        self.assertFalse(self.local("page.f"))
        self.backend.finish_transfer("page.f", version)
        self.assertEqual(self.backend.poll_prefetch(1)[0], Status.OK)
        self.backend.defer_transfers(False)
        np.testing.assert_array_equal(self.read("page.f", version), page_bytes(7))

    def test_absent_objects_and_failed_transfers_are_never_readable(self):
        self.assertLess(self.backend.resolve(["absent"])[0].manifest_version, 0)
        status, _ = self.backend.acquire_read(ObjectRef("absent", 1), 1)
        self.assertNotEqual(status, Status.OK)
        version = self.put("page.g", page_bytes(8)).content_version
        self.backend.evict("page.g")
        self.backend.defer_transfers(True)
        self.backend.prefetch([ObjectRef("page.g", version)], PAGE_BYTES)
        self.backend.finish_transfer("page.g", version, False)
        self.assertNotEqual(self.backend.poll_prefetch(1)[0], Status.OK)
        self.assertFalse(self.local("page.g"))
        self.backend.defer_transfers(False)
