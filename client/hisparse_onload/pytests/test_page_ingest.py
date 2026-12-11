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

from yr.datasystem.hisparse_onload.contract import Access, GatherPlan, RowLayout, Status, Terminal  # noqa: E402
from yr.datasystem.hisparse_onload.native_backend import NativeBackend  # noqa: E402
from yr.datasystem.hisparse_onload.page_directory import PageDirectory, shard_key  # noqa: E402
from yr.datasystem.hisparse_onload.page_ingest import PageIngestor  # noqa: E402

PAGE_TOKENS, ROW_BYTES = 4, 8


def rows(count: int, seed: int) -> np.ndarray:
    return ((np.arange(count * ROW_BYTES) * (seed + 3) + seed) % 251).astype(np.uint8)


class PageIngestTests(unittest.TestCase):
    def setUp(self):
        self.backend = NativeBackend(budget_bytes=1 << 16)
        self.directory = PageDirectory()

    def tearDown(self):
        self.backend.close()

    def ingestor(self, **options) -> PageIngestor:
        return PageIngestor(self.backend, self.directory, PAGE_TOKENS, ROW_BYTES, **options)

    def page_of(self, logical_page: int) -> np.ndarray:
        """Every row of the object a logical page points at."""
        reference = self.directory.reference(logical_page)
        status, lease = self.backend.acquire_read(reference, reference.content_version)
        self.assertEqual(status, Status.OK)
        status, binding = self.backend.bind(lease, Access.READ)
        self.assertEqual(status, Status.OK)
        size = binding.pages[0].length
        data = np.zeros(size, dtype=np.uint8)
        layout = RowLayout.linear(1, size)
        completion = self.backend.gather_rows(binding, layout, layout, GatherPlan(0, np.zeros((1, 3), dtype=np.int64)),
                                              data, 1)
        self.backend.release(lease)
        self.assertEqual(completion.terminal, Terminal.OK)
        return data

    def test_rows_append_in_order_and_the_page_follows_the_latest_version(self):
        page_hash = b"\x11\x22"
        ingestor = self.ingestor()
        self.assertEqual(ingestor.append(5, page_hash, 3, 0, rows(1, 1)), Status.OK)
        first = self.directory.reference(5).content_version
        self.assertEqual(ingestor.append(5, page_hash, 3, 1, rows(2, 2)), Status.OK)
        latest = self.directory.reference(5)
        self.assertEqual(latest.key, shard_key(page_hash, 3))
        self.assertGreater(latest.content_version, first)
        self.assertEqual(ingestor.watermarks[shard_key(page_hash, 3)], 3)
        np.testing.assert_array_equal(self.page_of(5), np.concatenate([rows(1, 1), rows(2, 2)]))

    def test_an_append_without_a_start_is_refused(self):
        self.assertEqual(self.ingestor().append(9, b"\x01", 0, 2, rows(1, 3)), Status.NOT_FOUND)
        self.assertEqual(self.ingestor().append(9, b"\x01", 0, 3, rows(2, 3)), Status.INVALID_ARG)

    def test_private_pages_of_successive_owners_never_share_bytes(self):
        ingestor = self.ingestor()
        self.assertEqual(ingestor.append(2, None, 0, 0, rows(2, 4)), Status.OK)
        owner = self.directory.reference(2).key
        self.assertEqual(ingestor.append(2, None, 0, 2, rows(1, 5)), Status.OK)
        self.assertEqual(self.directory.reference(2).key, owner)
        np.testing.assert_array_equal(self.page_of(2), np.concatenate([rows(2, 4), rows(1, 5)]))
        # The logical page is freed and its next owner starts again at row 0.
        self.assertEqual(ingestor.append(2, None, 0, 0, rows(2, 6)), Status.OK)
        self.assertNotEqual(self.directory.reference(2).key, owner)
        np.testing.assert_array_equal(self.page_of(2), rows(2, 6))

    def test_staged_pages_are_bounded_and_reload_their_prefix(self):
        ingestor = self.ingestor(capacity_pages=1)
        ingestor.append(0, b"\x0a", 0, 0, rows(2, 1))
        ingestor.append(1, b"\x0b", 0, 0, rows(2, 2))
        self.assertEqual(ingestor.staged_pages(), 1)
        self.assertEqual(ingestor.append(0, b"\x0a", 0, 2, rows(1, 3)), Status.OK)
        np.testing.assert_array_equal(self.page_of(0), np.concatenate([rows(2, 1), rows(1, 3)]))
        np.testing.assert_array_equal(self.page_of(1), rows(2, 2))

    def test_a_page_is_published_once_all_its_layer_shards_are_complete(self):
        page_hash = b"\x33"
        ingestor = self.ingestor(page_shards=2)
        self.assertEqual(ingestor.append(7, page_hash, 0, 0, rows(PAGE_TOKENS, 1)), Status.OK)
        self.assertLess(self.backend.resolve([page_hash.hex()])[0].manifest_version, 0)
        self.assertEqual(ingestor.append(7, page_hash, 1, 0, rows(PAGE_TOKENS, 2)), Status.OK)
        self.assertGreaterEqual(self.backend.resolve([page_hash.hex()])[0].manifest_version, 0)

    def test_rewriting_a_page_keeps_it_when_the_bytes_match_and_refuses_other_bytes(self):
        page_hash = b"\x44"
        ingestor = self.ingestor(page_shards=1)
        ingestor.append(7, page_hash, 0, 0, rows(PAGE_TOKENS, 1))
        published = self.directory.reference(7).content_version
        self.assertEqual(ingestor.append(7, page_hash, 0, 0, rows(PAGE_TOKENS, 1)), Status.OK)
        self.assertEqual(ingestor.append(7, page_hash, 0, 0, rows(PAGE_TOKENS, 9)), Status.CONFLICT)
        self.assertEqual(self.directory.reference(7).content_version, published)
        np.testing.assert_array_equal(self.page_of(7), rows(PAGE_TOKENS, 1))


if __name__ == "__main__":
    unittest.main()
