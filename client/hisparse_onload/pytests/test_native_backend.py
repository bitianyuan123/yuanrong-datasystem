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

"""Run with: python3 -m unittest discover -s client/hisparse_onload/pytests (build the native library first)."""
from __future__ import annotations

import sys
import unittest
from pathlib import Path

import numpy as np

sys.path.insert(0, str(Path(__file__).resolve().parents[3] / "python"))


def _ensure_sdk() -> None:
    """The wheel generates _build_features at build time; a source checkout does not have it yet."""
    try:
        import yr.datasystem  # noqa: F401
    except ModuleNotFoundError as error:
        if error.name != "yr.datasystem._build_features":
            raise
        import types
        features = types.ModuleType("yr.datasystem._build_features")
        features.STREAM_EXPORTS = []
        sys.modules["yr.datasystem._build_features"] = features


_ensure_sdk()

from conformance import BackendConformance  # noqa: E402
from yr.datasystem.hisparse_onload.contract import (  # noqa: E402
    Access, AckLevel, CommitState, GatherPlan, Locality, Manifest, ObjectRef, RowLayout, ShardRef, Status, Terminal,
    WriteIntent, WriteRange,
)
from yr.datasystem.hisparse_onload.native_backend import NativeBackend, digest_bytes  # noqa: E402
from yr.datasystem.hisparse_onload.reference_ops import PlanError, reference_compact_by_reach, reference_gather_rows  # noqa: E402
from yr.datasystem.hisparse_onload.reference_ops import reference_write_blocks  # noqa: E402

PAGE_ROWS = 8
ROW_BYTES = 16
C4_BYTES = 37440


def linear_pages(count: int, seed: int) -> list:
    generator = np.random.default_rng(seed)
    return [generator.integers(0, 256, size=PAGE_ROWS * ROW_BYTES, dtype=np.uint8) for _ in range(count)]


class OperatorParity(unittest.TestCase):
    def setUp(self):
        self.native = NativeBackend(budget_bytes=1 << 20)

    def tearDown(self):
        self.native.close()

    def test_gather_matches_numpy_reference(self):
        pages = linear_pages(3, seed=7)
        layout = RowLayout.linear(PAGE_ROWS, ROW_BYTES)
        hot = np.full(2 * PAGE_ROWS * ROW_BYTES, 0xEE, dtype=np.uint8)
        expected = hot.copy()
        entries = np.array([[0, 1, 9], [2, 7, 3], [1, 0, 4], [2, 7, 14], [0, 7, 0]])
        reference_gather_rows(pages, layout, layout, entries, expected, 2 * PAGE_ROWS)
        completion = self.native.gather_rows(_Binding(pages), layout, layout, GatherPlan(1, entries), hot, 2 * PAGE_ROWS)
        self.assertEqual(completion.status, Status.OK)
        self.assertEqual(completion.done, 5)
        np.testing.assert_array_equal(hot, expected)

    def test_gather_on_compressed_pages(self):
        layout = RowLayout.deepseek_v4_c4()
        generator = np.random.default_rng(11)
        page = generator.integers(0, 256, size=C4_BYTES, dtype=np.uint8)
        hot = np.full(2 * C4_BYTES, 0xEE, dtype=np.uint8)
        expected = hot.copy()
        entries = np.array([[0, 0, 5], [0, 63, 0]])
        reference_gather_rows([page], layout, layout, entries, expected, 128)
        completion = self.native.gather_rows(_Binding([page]), layout, layout, GatherPlan(1, entries), hot, 128)
        self.assertEqual(completion.status, Status.OK)
        np.testing.assert_array_equal(hot, expected)
        np.testing.assert_array_equal(hot[36864:36872], page[36864 + 8 * 63:36864 + 8 * 64])
        np.testing.assert_array_equal(hot[5 * 576:6 * 576], page[:576])

    def test_gather_rejects_the_same_plans_as_the_reference(self):
        pages = linear_pages(2, seed=3)
        layout = RowLayout.linear(PAGE_ROWS, ROW_BYTES)
        hot = np.full(PAGE_ROWS * ROW_BYTES, 0xEE, dtype=np.uint8)
        conflicting = np.array([[0, 0, 1], [1, 0, 1]])
        completion = self.native.gather_rows(_Binding(pages), layout, layout, GatherPlan(1, conflicting), hot,
                                             PAGE_ROWS)
        self.assertEqual(completion.status, Status.CONFLICT)
        self.assertEqual(completion.terminal, Terminal.FAILED)
        outside = np.array([[0, PAGE_ROWS, 1]])
        self.assertEqual(
            self.native.gather_rows(_Binding(pages), layout, layout, GatherPlan(1, outside), hot, PAGE_ROWS).status,
            Status.INVALID_ARG)
        self.assertTrue(np.all(hot == 0xEE))

    def test_write_matches_numpy_reference(self):
        layout = RowLayout.linear(PAGE_ROWS, ROW_BYTES)
        generator = np.random.default_rng(5)
        source = generator.integers(0, 256, size=12 * ROW_BYTES, dtype=np.uint8)
        expected = [np.full(PAGE_ROWS * ROW_BYTES, 0xEE, dtype=np.uint8) for _ in range(2)]
        ranges = [WriteRange(1, 0, 1, 2), WriteRange(5, 1, 1, 3)]
        reference_write_blocks(source, layout, expected, layout, ranges)
        write_binding = _Binding([np.full(PAGE_ROWS * ROW_BYTES, 0xEE, dtype=np.uint8) for _ in range(2)], Access.WRITE)
        completion = self.native.write_blocks(write_binding, layout, layout, ranges, source)
        self.assertEqual(completion.status, Status.OK)
        self.assertEqual(completion.done, 5)
        for actual, wanted in zip(write_binding.pages_memory, expected):
            np.testing.assert_array_equal(actual, wanted)

    def test_compact_matches_numpy_reference(self):
        generator = np.random.default_rng(9)
        requests, width = 6, 12
        src = generator.integers(0, 48, size=(requests, width))
        dst = generator.integers(0, 64, size=(requests, width))
        counts = generator.integers(0, width + 1, size=requests)
        reach = (generator.random(6) > 0.4).astype(np.uint8)
        status, native = self.native.compact(src, dst, counts, reach, PAGE_ROWS)
        self.assertEqual(status, Status.OK)
        reference = reference_compact_by_reach(src, dst, counts, reach, PAGE_ROWS)
        for key, value in reference.items():
            np.testing.assert_array_equal(native[key], value)


class _Binding:
    def __init__(self, pages, access=Access.READ):
        size = pages[0].size
        self.memory = np.concatenate([np.ascontiguousarray(page, dtype=np.uint8) for page in pages])
        self.pages_memory = [self.memory[index * size:(index + 1) * size] for index in range(len(pages))]
        self.pages = tuple(_LocalPage(index, size) for index in range(len(pages)))
        self.access = access
        self.extent_generation = 1
        self.binding_id = 1


class _LocalPage:
    def __init__(self, index, size):
        self.index = index
        self.offset = index * size
        self.length = size
        self.valid_rows = 0


class StoreProtocol(unittest.TestCase):
    def setUp(self):
        self.backend = NativeBackend(budget_bytes=1 << 20)

    def tearDown(self):
        self.backend.close()

    def put(self, key: str, payload: np.ndarray, shared: bool = True, ack: AckLevel = AckLevel.OWNER):
        intent = WriteIntent(key, key, "kv", payload.size, shared, 1, 0)
        status, lease = self.backend.begin_write(intent)
        self.assertEqual(status, Status.OK)
        status, binding = self.backend.bind(lease, Access.WRITE)
        self.assertEqual(status, Status.OK)
        layout = RowLayout.linear(1, payload.size)
        completion = self.backend.write_blocks(binding, layout, layout, [WriteRange(0, 0, 0, 1)], payload)
        self.assertEqual(completion.status, Status.OK)
        status, receipt = self.backend.commit(lease, payload.size, digest_bytes(payload), ack)
        self.assertEqual(status, Status.OK)
        return receipt

    def test_write_publish_prefetch_and_gather(self):
        payload = np.arange(64, dtype=np.uint8) * 3
        receipt = self.put("page.kv", payload)
        self.assertEqual(receipt.state, CommitState.COMMITTED)
        self.assertEqual(receipt.content_version, 1)
        hint = self.backend.resolve(["page.kv", "absent"])[0]
        self.assertEqual((hint.locality, hint.manifest_version), (Locality.LOCAL, -1))
        status, published = self.backend.publish_manifest(
            Manifest("page.kv", "model-a", 64, (ShardRef("page.kv", 1, 64, digest_bytes(payload)),)),
            AckLevel.DURABLE)
        self.assertEqual((status, published.ack), (Status.OK, AckLevel.OWNER))
        self.assertEqual(self.backend.evict("page.kv"), Status.OK)
        self.assertEqual(self.backend.resolve(["page.kv"])[0].locality, Locality.REMOTE)
        self.assertEqual([(ref.key, st) for ref, st in self.backend.prefetch([ObjectRef("page.kv", 1)], 64)],
                         [("page.kv", Status.OK)])
        status, lease = self.backend.acquire_read(ObjectRef("page.kv", 1), 1)
        self.assertEqual(status, Status.OK)
        self.assertEqual(self.backend.evict("page.kv"), Status.NO_CAPACITY)
        status, binding = self.backend.bind(lease, Access.READ)
        self.assertEqual(status, Status.OK)
        np.testing.assert_array_equal(binding.memory, payload)
        hot = np.full(64, 0xEE, dtype=np.uint8)
        layout = RowLayout.linear(1, 64)
        completion = self.backend.gather_rows(binding, layout, layout, GatherPlan(1, np.array([[0, 0, 0]])), hot, 1)
        self.assertEqual(completion.status, Status.OK)
        np.testing.assert_array_equal(hot, payload)
        self.assertEqual(self.backend.release(lease), Status.OK)
        self.assertEqual(self.backend.evict("page.kv"), Status.OK)

    def test_commit_is_idempotent_and_conflicting_writes_are_rejected(self):
        payload = np.arange(32, dtype=np.uint8)
        layout = RowLayout.linear(1, 32)
        intent = WriteIntent("page.kv", "page.kv", "kv", 32, True, 1, 0)
        status, lease = self.backend.begin_write(intent)
        status, binding = self.backend.bind(lease, Access.WRITE)
        self.backend.write_blocks(binding, layout, layout, [WriteRange(0, 0, 0, 1)], payload)
        status, first = self.backend.commit(lease, 32, digest_bytes(payload), AckLevel.OWNER)
        self.assertEqual(status, Status.OK)
        status, again = self.backend.commit(lease, 32, digest_bytes(payload), AckLevel.OWNER)
        self.assertEqual((status, again.content_version), (Status.OK, first.content_version))
        status, _ = self.backend.commit(lease, 32, digest_bytes(payload + 1), AckLevel.OWNER)
        self.assertEqual(status, Status.CONFLICT)
        status, receipt = self.backend.query_commit(lease.op_id)
        self.assertEqual((status, receipt.state), (Status.OK, CommitState.COMMITTED))
        self.assertEqual(self.backend.query_commit(lease.op_id + 100)[0], Status.UNKNOWN_COMMIT)

        status, second = self.backend.begin_write(WriteIntent("page.kv", "page.kv", "kv", 32, True, 1, 1))
        self.assertEqual(status, Status.OK)
        status, binding = self.backend.bind(second, Access.WRITE)
        self.backend.write_blocks(binding, layout, layout, [WriteRange(0, 0, 0, 1)], payload)
        status, _ = self.backend.commit(second, 32, digest_bytes(payload), AckLevel.OWNER)
        self.assertEqual(status, Status.CONFLICT)
        self.assertEqual(self.backend.abort(second), Status.OK)

    def test_published_pages_cannot_be_overwritten(self):
        payload = np.zeros(16, dtype=np.uint8)
        self.put("published", payload, shared=False)
        status, _ = self.backend.publish_manifest(
            Manifest("published", "model-a", 16, (ShardRef("published", 1, 16, 0),)), AckLevel.OWNER)
        self.assertEqual(status, Status.OK)
        intent = WriteIntent("published", "published", "kv", 16, False, 1, 1)
        status, lease = self.backend.begin_write(intent)
        self.assertEqual(status, Status.OK)
        status, _ = self.backend.commit(lease, 16, 0, AckLevel.OWNER)
        self.assertEqual(status, Status.CONFLICT)
        self.assertEqual(self.backend.abort(lease), Status.OK)

    def test_deferred_transfer_and_cancellation(self):
        self.put("page.kv", np.arange(16, dtype=np.uint8))
        self.backend.evict("page.kv")
        self.backend.defer_transfers(True)
        self.backend.prefetch([ObjectRef("page.kv", 1)], 16)
        self.assertEqual(self.backend.poll_prefetch(1), [Status.PENDING])
        self.backend.prefetch([ObjectRef("page.kv", 1)], 16)
        self.assertEqual(self.backend.deferred_transfer_calls(), 1)
        self.backend.finish_transfer("page.kv", 1)
        self.assertEqual(self.backend.poll_prefetch(1), [Status.OK])
        self.assertEqual(self.backend.locality("page.kv"), Locality.LOCAL)
        self.backend.evict("page.kv")
        self.backend.prefetch([ObjectRef("page.kv", 1)], 16)
        self.assertEqual(self.backend.cancel_prefetch(), Status.OK)
        self.backend.finish_transfer("page.kv", 1)
        self.assertEqual(self.backend.locality("page.kv"), Locality.REMOTE)
        self.assertEqual(self.backend.local_bytes(), 0)

    def test_restart_keeps_durable_pages_only(self):
        durable = np.arange(16, dtype=np.uint8)
        volatile = np.arange(16, dtype=np.uint8) + 1
        self.put("durable", durable, ack=AckLevel.DURABLE)
        self.put("volatile", volatile, shared=False)
        before = self.backend.generation()
        self.backend.restart()
        self.assertGreater(self.backend.generation(), before)
        self.assertEqual(self.backend.locality("durable"), Locality.REMOTE)
        self.assertEqual(self.backend.locality("volatile"), Locality.MISSING)
        self.backend.prefetch([ObjectRef("durable", 1)], 16)
        self.assertEqual(self.backend.locality("durable"), Locality.LOCAL)


if __name__ == "__main__":
    unittest.main()


class NativeBackendConformance(BackendConformance, unittest.TestCase):
    """The reference library passes the same cases every other page backend must pass."""

    def make_backend(self):
        return NativeBackend(budget_bytes=1 << 20)
