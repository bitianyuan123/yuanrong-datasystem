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

"""Slow NumPy twin of the native operators. Tests compare both; the native library is the shipped reference."""
from __future__ import annotations

from typing import Sequence

import numpy as np

from yr.datasystem.hisparse_onload.contract import RowLayout, Status


class PlanError(Exception):
    def __init__(self, status: Status, message: str):
        super().__init__(message)
        self.status = status


def reference_gather_rows(pages: Sequence[np.ndarray], src_layout: RowLayout, dst_layout: RowLayout,
                          entries: np.ndarray, dst: np.ndarray, dst_rows: int) -> int:
    written: dict = {}
    for src_page, src_row, dst_row in np.asarray(entries, dtype=np.int64).reshape(-1, 3):
        if not 0 <= src_page < len(pages) or not 0 <= src_row < src_layout.page_tokens:
            raise PlanError(Status.INVALID_ARG, "source is outside the bound pages")
        if not 0 <= dst_row < dst_rows:
            raise PlanError(Status.INVALID_ARG, "destination row is outside the hot tensor")
        source_key = (int(src_page), int(src_row))
        if written.setdefault(int(dst_row), source_key) != source_key:
            raise PlanError(Status.CONFLICT, "two source rows target one destination row")
        base = dst_layout.page_offset(int(dst_row) // dst_layout.page_tokens)
        row_in_page = int(dst_row) % dst_layout.page_tokens
        for segment in src_layout.segments:
            source = segment.offset + int(src_row) * segment.token_stride
            target = base + segment.offset + row_in_page * segment.token_stride
            if source + segment.bytes > pages[src_page].size or target + segment.bytes > dst.size:
                raise PlanError(Status.INVALID_ARG, "row does not fit")
            dst[target:target + segment.bytes] = pages[src_page][source:source + segment.bytes]
    return len(written)


def reference_write_blocks(src: np.ndarray, src_layout: RowLayout, pages: Sequence[np.ndarray], dst_layout: RowLayout,
                           ranges: Sequence) -> int:
    rows = 0
    for write_range in ranges:
        if write_range.rows <= 0 or not 0 <= write_range.dst_page < len(pages):
            raise PlanError(Status.INVALID_ARG, "range is empty or targets no page")
        page = pages[write_range.dst_page]
        if write_range.dst_row + write_range.rows > dst_layout.page_tokens:
            raise PlanError(Status.INVALID_ARG, "range leaves the destination page")
        for step in range(write_range.rows):
            source_row = write_range.src_row + step
            base = src_layout.page_offset(source_row // src_layout.page_tokens)
            row_in_page = source_row % src_layout.page_tokens
            for index, segment in enumerate(src_layout.segments):
                target_segment = dst_layout.segments[index]
                source = base + segment.offset + row_in_page * segment.token_stride
                target = target_segment.offset + (write_range.dst_row + step) * target_segment.token_stride
                if source + segment.bytes > src.size or target + segment.bytes > page.size:
                    raise PlanError(Status.INVALID_ARG, "row does not fit")
                page[target:target + segment.bytes] = src[source:source + segment.bytes]
            rows += 1
    return rows


def reference_compact_by_reach(src_rows: np.ndarray, dst_rows: np.ndarray, counts: np.ndarray, reach: np.ndarray,
                               page_tokens: int) -> dict:
    ready_src, ready_dst, ready_positions, pending_src, pending_positions = [], [], [], [], []
    ready_counts, pending_counts = [], []
    for request in range(src_rows.shape[0]):
        ready, pending = 0, 0
        for column in range(int(counts[request]) if counts is not None else src_rows.shape[1]):
            src = int(src_rows[request, column])
            position = request * src_rows.shape[1] + column
            if reach[src // page_tokens]:
                ready_src.append(src)
                ready_dst.append(int(dst_rows[request, column]))
                ready_positions.append(position)
                ready += 1
            else:
                pending_src.append(src)
                pending_positions.append(position)
                pending += 1
        ready_counts.append(ready)
        pending_counts.append(pending)
    return {"ready_src": np.array(ready_src, dtype=np.int64), "ready_dst": np.array(ready_dst, dtype=np.int64),
            "ready_positions": np.array(ready_positions, dtype=np.int64),
            "pending_src": np.array(pending_src, dtype=np.int64),
            "pending_positions": np.array(pending_positions, dtype=np.int64),
            "ready_counts": np.array(ready_counts, dtype=np.int64),
            "pending_counts": np.array(pending_counts, dtype=np.int64)}
