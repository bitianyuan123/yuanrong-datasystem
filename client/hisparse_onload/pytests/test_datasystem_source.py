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

from yr.datasystem.hisparse_onload.contract import (  # noqa: E402
    Access, GatherPlan, Locality, ObjectRef, RowLayout, Status, WriteIntent, WriteRange,
)
from yr.datasystem.hisparse_onload.datasystem_source import DataSystemSource  # noqa: E402
from yr.datasystem.hisparse_onload.native_backend import NativeBackend  # noqa: E402

PAGE = 64


class Buffer:
    def __init__(self, data):
        self.data = data

    def immutable_data(self):
        return memoryview(self.data)

    def MutableData(self):
        return memoryview(self.data)


class FakeWorker:
    """The calls the source makes to a DataSystem worker, with the pages held in memory."""

    def __init__(self, pages=None):
        self.pages = dict(pages or {})
        self.reads = 0
        self.writes = 0
        self.down = False

    def exist(self, keys):
        return [key in self.pages for key in keys]

    def get_read_only_buffers(self, keys, timeout_ms=0):
        self.reads += 1
        if self.down:
            raise RuntimeError("worker unavailable")
        return [None if key not in self.pages else Buffer(self.pages[key]) for key in keys]

    def mset(self, keys, vals, write_mode=None, ttl_second=0, existence_opt=None):
        if self.down:
            raise RuntimeError("worker unavailable")
        self.writes += len(keys)
        for key, val in zip(keys, vals):
            self.pages.setdefault(key, bytes(val))
        return []

    def mcreate(self, keys, sizes, write_mode=None, ttl_second=0):
        if self.down:
            raise RuntimeError("worker unavailable")
        self.writes += len(keys)
        buffers = [Buffer(bytearray(size)) for size in sizes]
        for key, buffer in zip(keys, buffers):
            self.pages[key] = buffer.data
        return buffers

    def mset_buffer(self, buffers):
        return None


def page_bytes(index):
    return np.full(PAGE, index, dtype=np.uint8)


def read(backend, key, version=1):
    status, lease = backend.acquire_read(ObjectRef(key, version), version)
    assert status == Status.OK, status.name
    status, binding = backend.bind(lease, Access.READ)
    assert status == Status.OK, status.name
    destination = np.full(PAGE, 0xEE, dtype=np.uint8)
    layout = RowLayout.linear(1, PAGE)
    completion = backend.gather_rows(binding, layout, layout, GatherPlan(0, np.zeros((1, 3), dtype=np.int64)),
                                     destination, 1)
    backend.release(lease)
    assert completion.terminal == 0, completion.status.name
    return destination


class DataSystemSourceTests(unittest.TestCase):
    def setUp(self):
        self.backend = NativeBackend(budget_bytes=8 * PAGE, external_backing=True)
        self.worker = FakeWorker({f"page-{index}": page_bytes(index).tobytes() for index in range(16)})
        self.source = DataSystemSource(self.backend, self.worker, page_bytes=PAGE)

    def tearDown(self):
        self.backend.close()

    def fetch(self, keys, version=1):
        """The calls a page store makes: register what the store does not hold, ask once, complete, poll."""
        references = [ObjectRef(key, version) for key in keys]
        hints = self.backend.resolve(keys)
        self.source([reference for reference, hint in zip(references, hints)
                     if hint.locality == Locality.MISSING or hint.content_version != version])
        results = self.backend.prefetch(references, 8 * PAGE)
        self.source([reference for reference, status in results if status == Status.PENDING])
        return dict(zip(keys, self.backend.poll_prefetch(len(references))))

    def test_page_of_the_worker_is_registered_then_read_once_into_the_window(self):
        self.assertEqual(self.fetch(["page-3"]), {"page-3": Status.OK})
        np.testing.assert_array_equal(read(self.backend, "page-3"), page_bytes(3))
        hint = self.backend.resolve(["page-3"])[0]
        self.assertEqual((hint.locality, hint.size, hint.content_version), (Locality.LOCAL, PAGE, 1))
        self.assertGreaterEqual(hint.manifest_version, 0)
        self.assertEqual((self.worker.reads, self.backend.local_bytes()), (1, PAGE))

    def test_evicted_page_is_read_again_and_the_window_stays_within_its_budget(self):
        for first in range(0, 16, 8):
            wave = [f"page-{index}" for index in range(first, first + 8)]
            self.assertEqual(set(self.fetch(wave).values()), {Status.OK})
            self.assertLessEqual(self.backend.local_bytes(), 8 * PAGE)
            for key in wave:
                np.testing.assert_array_equal(read(self.backend, key), page_bytes(int(key[5:])))
                self.assertEqual(self.backend.evict(key), Status.OK)
        self.assertEqual((self.worker.reads, self.backend.local_bytes()), (16, 0))
        self.assertEqual(self.backend.resolve(["page-15"])[0].locality, Locality.REMOTE)

    def test_page_absent_from_the_worker_is_not_readable(self):
        self.assertEqual(self.fetch(["absent", "page-3"]), {"absent": Status.NOT_FOUND, "page-3": Status.OK})
        self.assertEqual(self.source.published(["absent", "page-3"]), [False, True])
        self.assertEqual(self.backend.resolve(["absent"])[0].locality, Locality.MISSING)

    def test_worker_failure_ends_the_pending_transfer_without_landing_bytes(self):
        self.assertEqual(self.fetch(["page-3"]), {"page-3": Status.OK})
        self.assertEqual(self.backend.evict("page-3"), Status.OK)
        results = self.backend.prefetch([ObjectRef("page-3", 1)], 8 * PAGE)
        self.assertEqual(results[0][1], Status.PENDING)
        self.worker.down = True
        self.source([ObjectRef("page-3", 1)])
        self.assertEqual(self.backend.poll_prefetch(1), [Status.TIMEOUT])
        self.assertEqual((self.backend.resolve(["page-3"])[0].locality, self.backend.local_bytes()),
                         (Locality.REMOTE, 0))

    def test_the_store_keeps_the_version_it_holds_and_the_worker_is_not_read_for_another_one(self):
        self.assertEqual(self.fetch(["page-3"]), {"page-3": Status.OK})
        self.source([ObjectRef("page-3", 2)])
        hint = self.backend.resolve(["page-3"])[0]
        self.assertEqual((hint.locality, hint.content_version), (Locality.LOCAL, 1))
        np.testing.assert_array_equal(read(self.backend, "page-3"), page_bytes(3))
        self.assertEqual(self.backend.prefetch([ObjectRef("page-3", 2)], 8 * PAGE)[0][1], Status.STALE)

    def test_finished_pages_go_to_the_worker_by_either_write_path(self):
        small, large = page_bytes(7), np.zeros(600 * 1024, dtype=np.uint8)
        self.assertTrue(self.source.write("small", small))
        self.assertTrue(self.source.write("large", large))
        self.assertEqual(self.worker.pages["small"], small.tobytes())
        np.testing.assert_array_equal(np.frombuffer(self.worker.pages["large"], dtype=np.uint8), large)
        self.worker.down = True
        self.assertFalse(self.source.write("small", small))


class StoreWithExternalBackingTests(unittest.TestCase):
    def test_a_shared_page_written_here_is_not_kept_beyond_the_window(self):
        backend = NativeBackend(budget_bytes=2 * PAGE, external_backing=True)
        try:
            status, lease = backend.begin_write(WriteIntent("page", "page", "kv", PAGE, True, 0, 0))
            self.assertEqual(status, Status.OK)
            status, binding = backend.bind(lease, Access.WRITE)
            layout = RowLayout.linear(1, PAGE)
            completion = backend.write_blocks(binding, layout, layout, [WriteRange(0, 0, 0, 1)], page_bytes(5))
            self.assertEqual(completion.status, Status.OK)
            status, receipt = backend.commit(lease, PAGE, 0, 0)
            self.assertEqual((status, receipt.content_version), (Status.OK, 1))
            self.assertEqual(backend.evict("page"), Status.OK)
            self.assertEqual(backend.prefetch([ObjectRef("page", 1)], PAGE)[0][1], Status.NOT_FOUND)
            self.assertEqual(backend.declare_remote("page", 1, PAGE), Status.OK)
            self.assertEqual(backend.resolve(["page"])[0].locality, Locality.REMOTE)
        finally:
            backend.close()


if __name__ == "__main__":
    unittest.main()
