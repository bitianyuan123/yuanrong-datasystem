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

"""Rows of unfinished pages become DataSystem objects one append at a time.

A framework writes the page of a running request row by row. Every append commits the prefix written so far as a new
version of the page's layer shard and points the logical page at that version, so a reader always finds every row that
was written and never a row that was not. Staged buffers only cache a prefix between two appends; the store already
holds those bytes, so a staged page can be dropped at any time and reloaded on the next append.

Performance rules:
- one commit per append. This is the eager write path of the first version: the prefix is copied once per append and
  nothing is hashed in Python (the store computes the digest).
- the number of staged pages is bounded; the least recently appended page is dropped first.
- a page without a scheduler hash is private: its name carries the logical page and a serial that changes each time a
  write starts again at row 0, so two requests that successively own one logical page never share an object.
"""
from __future__ import annotations

from collections import OrderedDict
from typing import Dict, Optional, Set

import numpy as np

from yr.datasystem.hisparse_onload.contract import (
    Access, AckLevel, GatherPlan, Manifest, ObjectRef, RowLayout, ShardRef, Status, Terminal, WriteIntent, WriteRange,
)
from yr.datasystem.hisparse_onload.page_directory import PageDirectory, shard_key


class PageIngestor:
    def __init__(self, backend, directory: PageDirectory, page_tokens: int, row_bytes: int, capacity_pages: int = 256,
                 page_shards: int = 0, compatibility_id: str = "pages", ack: AckLevel = AckLevel.OWNER, source=None):
        self.backend = backend
        self.directory = directory
        self.page_tokens = page_tokens
        self.row_bytes = row_bytes
        self.capacity_pages = capacity_pages
        self.page_shards = page_shards
        self.compatibility_id = compatibility_id
        self.ack = ack
        self.source = source
        self.staged: "OrderedDict[str, np.ndarray]" = OrderedDict()
        self.watermarks: Dict[str, int] = {}
        self.versions: Dict[str, int] = {}
        self.complete: Dict[str, Set[int]] = {}
        self._private_keys: Dict[tuple, str] = {}
        self._serial = 0

    def append(self, logical_page: int, page_hash: Optional[bytes], shard: int, row_offset: int,
               payload: np.ndarray) -> Status:
        """Writes `payload` rows at `row_offset` and publishes the prefix that is now complete."""
        rows = payload.size // self.row_bytes
        if rows <= 0 or payload.size % self.row_bytes or row_offset < 0 or row_offset + rows > self.page_tokens:
            return Status.INVALID_ARG
        key = self._continue_key(logical_page, page_hash, shard, row_offset)
        status = self._stage(key, row_offset)
        if status != Status.OK:
            return status
        buffer = self.staged[key]
        start = row_offset * self.row_bytes
        buffer[start:start + payload.size] = np.asarray(payload, dtype=np.uint8).reshape(-1)
        if row_offset <= self.watermarks[key]:
            self.watermarks[key] = max(self.watermarks[key], row_offset + rows)
        status = self._commit(key, buffer[:self.watermarks[key] * self.row_bytes])
        if status != Status.OK:
            return status
        self.directory.bind(logical_page, key, self.versions[key])
        self._trim()
        if page_hash is None or self.watermarks[key] != self.page_tokens:
            return Status.OK
        # The finished shard becomes shared, so another host can fetch it under the page's manifest.
        if self.source is not None:
            return self._share(key, page_hash, shard)
        self.backend.set_remote_copy(key, self.versions[key], self.staged[key])
        return self._publish(page_hash, shard)

    def _share(self, key: str, page_hash: bytes, shard: int) -> Status:
        """The worker takes the finished shard first; only then does the store count on it beyond the window."""
        version = self.versions[key]
        if not self.source.write(key, self.staged[key]):
            return Status.INTERNAL
        status = self.backend.declare_remote(key, version, self.page_tokens * self.row_bytes)
        return status if status != Status.OK else self._publish(page_hash, shard)

    def _continue_key(self, logical_page: int, page_hash: Optional[bytes], shard: int, row_offset: int) -> str:
        """A hashed page is named by its hash. A private page keeps its name until a write starts again at row 0."""
        if page_hash is not None:
            return shard_key(page_hash, shard)
        owner = (int(logical_page), shard)
        key = self._private_keys.get(owner)
        if key is None or row_offset == 0:
            self._serial += 1
            key = f"private.{int(logical_page)}.{self._serial}.L{shard}"
            self._private_keys[owner] = key
        return key

    def _stage(self, key: str, row_offset: int) -> Status:
        """A write that starts at row 0 begins a new page; a later append continues the committed prefix."""
        if row_offset == 0:
            buffer = self.staged.pop(key, None)
            if buffer is None:
                buffer = np.zeros(self.page_tokens * self.row_bytes, dtype=np.uint8)
            else:
                buffer.fill(0)
            self.staged[key] = buffer
            self.watermarks[key] = 0
            return Status.OK
        if key in self.staged:
            self.staged.move_to_end(key)
            return Status.OK
        hint = self.backend.resolve([key])[0]
        if hint.content_version < 0:
            return Status.NOT_FOUND
        loaded, valid_bytes = self._reload(key, hint.content_version)
        if loaded is None:
            return Status.NOT_FOUND
        self.staged[key] = loaded
        self.watermarks[key] = valid_bytes // self.row_bytes
        return Status.OK

    def _reload(self, key: str, version: int):
        """The committed prefix of a page that is no longer staged, as (page buffer, valid bytes) or (None, 0)."""
        status, lease = self.backend.acquire_read(ObjectRef(key, version), version)
        if status != Status.OK:
            return None, 0
        status, binding = self.backend.bind(lease, Access.READ)
        if status != Status.OK:
            self.backend.release(lease)
            return None, 0
        size = binding.pages[0].length
        destination = np.zeros(size, dtype=np.uint8)
        layout = RowLayout.linear(1, size)
        completion = self.backend.gather_rows(binding, layout, layout, GatherPlan(0, np.zeros((1, 3), dtype=np.int64)),
                                              destination, 1)
        self.backend.release(lease)
        if completion.terminal != Terminal.OK:
            return None, 0
        buffer = np.zeros(self.page_tokens * self.row_bytes, dtype=np.uint8)
        buffer[:size] = destination
        return buffer, size

    def _commit(self, key: str, data: np.ndarray) -> Status:
        if data.size == 0:
            return Status.OK
        # Private until the page is complete: the store lets an unpublished private page grow version by version.
        status, lease = self.backend.begin_write(WriteIntent(key, key, "kv", int(data.size), False, 0, 0))
        if status != Status.OK:
            return status
        status, binding = self.backend.bind(lease, Access.WRITE)
        layout = RowLayout.linear(1, data.size)
        completion = None if status != Status.OK else self.backend.write_blocks(binding, layout, layout,
                                                                                [WriteRange(0, 0, 0, 1)], data)
        if completion is None or completion.terminal != Terminal.OK:
            self.backend.abort(lease)
            return status if completion is None else completion.status
        status, receipt = self.backend.commit(lease, int(data.size), 0, self.ack)
        if status != Status.OK:
            self.backend.abort(lease)
            if status == Status.CONFLICT:
                return self._keep_if_identical(key, data)
            return status
        self.versions[key] = receipt.content_version
        return Status.OK

    def _keep_if_identical(self, key: str, data: np.ndarray) -> Status:
        """A page the store refuses to replace is kept when it already holds exactly these bytes.

        That is a rewrite of a published or shared page. Other bytes under the same name, or a page a
        reader still leases, are reported as the conflict they are.
        """
        hint = self.backend.resolve([key])[0]
        if hint.content_version < 0:
            return Status.CONFLICT
        existing, valid_bytes = self._reload(key, hint.content_version)
        if existing is None or valid_bytes < data.size or not np.array_equal(existing[:data.size], data):
            return Status.CONFLICT
        self.versions[key] = hint.content_version
        return Status.OK

    def _trim(self) -> None:
        while len(self.staged) > self.capacity_pages:
            self.staged.popitem(last=False)

    def _publish(self, page_hash: bytes, shard: int) -> Status:
        if self.page_shards <= 0:
            return Status.OK
        done = self.complete.setdefault(page_hash.hex(), set())
        if self.watermarks.get(shard_key(page_hash, shard), 0) == self.page_tokens:
            done.add(shard)
        if len(done) < self.page_shards:
            return Status.OK
        shards = tuple(ShardRef(shard_key(page_hash, index), self.versions[shard_key(page_hash, index)],
                                self.page_tokens * self.row_bytes, 0) for index in sorted(done))
        status, _ = self.backend.publish_manifest(Manifest(page_hash.hex(), self.compatibility_id, self.page_tokens,
                                                           shards), self.ack)
        for reference in shards:
            self.versions.pop(reference.key, None)
        del self.complete[page_hash.hex()]
        return Status.OK if status in (Status.OK, Status.CONFLICT) else status

    def staged_pages(self) -> int:
        return len(self.staged)
