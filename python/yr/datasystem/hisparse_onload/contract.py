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

"""Objects and interface exchanged by the framework adapter, DataSystem and the transfer operators.

The adapter in an inference framework only depends on ``OnloadBackend``. DataSystem provides an
implementation; tests provide others. Nothing here imports a framework or a device library.
"""
from __future__ import annotations

from dataclasses import dataclass
from enum import IntEnum
from typing import Protocol, Sequence, Tuple

import numpy as np


class Status(IntEnum):
    OK = 0
    INVALID_ARG = 1
    NOT_FOUND = 2
    STALE = 3
    NO_CAPACITY = 4
    TIMEOUT = 5
    PENDING = 6
    UNSUPPORTED = 7
    CORRUPT = 8
    CONFLICT = 9
    UNKNOWN_COMMIT = 10
    CANCELLED = 11
    INTERNAL = 12


class Locality(IntEnum):
    LOCAL = 0
    REMOTE = 1
    NEEDS_RESTORE = 2
    MISSING = 3
    UNKNOWN = 4


class AckLevel(IntEnum):
    OWNER = 0
    DURABLE = 1


class Access(IntEnum):
    READ = 1
    WRITE = 2


class CommitState(IntEnum):
    COMMITTED = 0
    ABORTED = 1
    PENDING = 2


class Terminal(IntEnum):
    OK = 0
    FAILED = 1
    PENDING = 2


@dataclass(frozen=True)
class ObjectRef:
    key: str
    content_version: int


@dataclass(frozen=True)
class LocationHint:
    key: str
    content_version: int
    locality: Locality
    size: int
    manifest_version: int = -1

    def as_ref(self) -> ObjectRef:
        return ObjectRef(self.key, self.content_version)


@dataclass(frozen=True)
class ReadLease:
    lease_id: int
    key: str
    content_version: int
    extent_generation: int
    offset: int
    length: int


@dataclass(frozen=True)
class WriteIntent:
    object_key: str
    page_key: str
    shard: str
    size: int
    shared: bool
    request_epoch: int
    branch_epoch: int


@dataclass(frozen=True)
class WriteLease:
    op_id: int
    object_key: str
    offset: int
    length: int
    extent_generation: int


@dataclass(frozen=True)
class CommitReceipt:
    op_id: int
    key: str
    content_version: int
    valid_bytes: int
    ack: AckLevel
    state: CommitState


@dataclass(frozen=True)
class ShardRef:
    key: str
    content_version: int
    length: int
    digest: int


@dataclass(frozen=True)
class Manifest:
    page_key: str
    compatibility_id: str
    valid_tokens: int
    shards: Tuple[ShardRef, ...]


@dataclass(frozen=True)
class ManifestReceipt:
    page_key: str
    manifest_version: int
    ack: AckLevel
    state: CommitState


@dataclass(frozen=True)
class LogicalRef:
    page_key: str
    manifest_version: int
    request_epoch: int


@dataclass(frozen=True)
class Segment:
    offset: int
    token_stride: int
    bytes: int


@dataclass(frozen=True)
class RowLayout:
    """Byte layout of one side (source or destination) of a transfer.

    ``page_stride`` is the distance between neighbouring pages inside one contiguous buffer.
    ``block_pages`` pages form a block and consecutive blocks are ``block_stride`` bytes apart,
    which leaves room for the block tail padding of a hot tensor.
    """

    page_tokens: int
    page_bytes: int
    page_stride: int
    block_pages: int
    block_stride: int
    segments: Tuple[Segment, ...]

    @property
    def row_bytes(self) -> int:
        return sum(segment.bytes for segment in self.segments)

    @classmethod
    def linear(cls, page_tokens: int, row_bytes: int, block_pages: int = 1, block_stride: int = 0) -> "RowLayout":
        page_bytes = page_tokens * row_bytes
        return cls(page_tokens, page_bytes, page_bytes, block_pages, block_stride or page_bytes,
                   (Segment(0, row_bytes, row_bytes),))

    @classmethod
    def deepseek_v4_c4(cls, block_pages: int = 1, block_stride: int = 0) -> "RowLayout":
        """64 compressed rows: a 576 B value plane followed by a separate 8 B scale plane."""
        page_bytes = 37440
        return cls(64, page_bytes, page_bytes, block_pages, block_stride or page_bytes,
                   (Segment(0, 576, 576), Segment(36864, 8, 8)))

    def row_offset(self, row: int) -> int:
        return sum(segment.offset + row * segment.token_stride for segment in self.segments)

    def page_offset(self, page: int) -> int:
        return (page // self.block_pages) * self.block_stride + (page % self.block_pages) * self.page_stride


@dataclass(frozen=True)
class LocalPage:
    index: int
    offset: int
    length: int
    valid_rows: int


@dataclass
class Binding:
    binding_id: int
    access: Access
    extent_generation: int
    pages: Tuple[LocalPage, ...]
    memory: np.ndarray

    def page_base(self, page: int) -> int:
        return self.pages[page].offset


@dataclass
class GatherPlan:
    """Each row moves ``(binding page, row in page, destination physical row)``.

    ``positions`` maps every selected top-k position to a row so duplicates of one
    source row are read once and still get their own attention index.
    """

    epoch: int
    entries: np.ndarray
    positions: np.ndarray = None

    @property
    def count(self) -> int:
        return len(self.entries)


@dataclass(frozen=True)
class WriteRange:
    src_row: int
    dst_page: int
    dst_row: int
    rows: int


@dataclass
class Completion:
    op_id: int
    status: Status
    terminal: Terminal
    done: int
    failed: int


class OnloadBackend(Protocol):
    """Object, lease and transfer operations offered to the framework adapter."""

    def resolve(self, keys: Sequence[str]) -> list:
        ...

    def prefetch(self, refs: Sequence[ObjectRef], byte_budget: int) -> list:
        ...

    def acquire_read(self, ref: ObjectRef, expected_version: int, offset: int = 0, length: int = 0) -> Tuple[Status, object]:
        ...

    def release(self, lease: ReadLease) -> Status:
        ...

    def retain(self, page_key: str, manifest_version: int, request_epoch: int) -> Tuple[Status, object]:
        ...

    def drop_logical_ref(self, logical_ref: LogicalRef) -> Status:
        ...

    def begin_write(self, intent: WriteIntent) -> Tuple[Status, object]:
        ...

    def commit(self, lease: WriteLease, valid_bytes: int, digest: int, ack: AckLevel) -> CommitReceipt:
        ...

    def abort(self, lease: WriteLease) -> Status:
        ...

    def query_commit(self, op_id: int) -> CommitReceipt:
        ...

    def publish_manifest(self, manifest: Manifest, ack: AckLevel) -> ManifestReceipt:
        ...

    def bind(self, lease: object, access: Access) -> Tuple[Status, Binding]:
        ...

    def gather_rows(self, binding: Binding, src_layout: RowLayout, dst_layout: RowLayout, plan: GatherPlan,
                    dst: np.ndarray) -> Completion:
        ...

    def write_blocks(self, binding: Binding, src_layout: RowLayout, dst_layout: RowLayout,
                     ranges: Sequence[WriteRange], src: np.ndarray) -> Completion:
        ...
