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

"""ctypes binding of libhisparse_onload. Struct layouts mirror include/hisparse_onload/c_api.h."""
from __future__ import annotations

import ctypes
import os
from pathlib import Path

import numpy as np

from yr.datasystem.hisparse_onload.contract import RowLayout, Segment

INT64 = ctypes.c_int64
UINT64 = ctypes.c_uint64
INT32 = ctypes.c_int32
UINT8P = ctypes.POINTER(ctypes.c_uint8)
INT64P = ctypes.POINTER(INT64)
UINT64P = ctypes.POINTER(UINT64)
DEFAULT_LIBRARY = Path(__file__).resolve().parents[4] / "client" / "hisparse_onload" / "build" / "libhisparse_onload.so"


class CLayout(ctypes.Structure):
    _fields_ = [("pageTokens", INT64), ("pageBytes", INT64), ("pageStride", INT64), ("blockPages", INT64),
                ("blockStride", INT64), ("segmentCount", INT64), ("segments", INT64 * 12)]


class CHint(ctypes.Structure):
    _fields_ = [("version", INT64), ("locality", INT64), ("size", INT64), ("manifestVersion", INT64)]


class CLease(ctypes.Structure):
    _fields_ = [("opId", UINT64), ("offset", INT64), ("length", INT64), ("generation", INT64), ("version", INT64)]


class CReceipt(ctypes.Structure):
    _fields_ = [("opId", UINT64), ("version", INT64), ("validBytes", INT64), ("ack", INT64), ("state", INT64)]


class CReport(ctypes.Structure):
    _fields_ = [("status", INT64), ("rows", INT64), ("bytes", INT64), ("failedIndex", INT64)]


class CCompact(ctypes.Structure):
    _fields_ = [(name, INT64P) for name in ("readySrc", "readyDst", "readyPositions", "readyCounts", "pendingSrc",
                                            "pendingPositions", "pendingCounts")] + [
        ("readyCount", INT64), ("pendingCount", INT64), ("requests", INT64)]


def to_c_layout(layout: RowLayout) -> CLayout:
    segments = [s for s in layout.segments][:4]
    while len(segments) < 4:
        segments.append(Segment(0, 0, 0))
    flat = [value for segment in segments for value in (segment.offset, segment.token_stride, segment.bytes)]
    return CLayout(layout.page_tokens, layout.page_bytes, layout.page_stride, layout.block_pages,
                   layout.block_stride, len(layout.segments), (INT64 * 12)(*flat))


def load_library(path: str | None = None) -> ctypes.CDLL:
    candidates = [path, os.environ.get("HISPARSE_ONLOAD_LIB"), str(DEFAULT_LIBRARY)]
    for candidate in candidates:
        if candidate and Path(candidate).exists():
            return ctypes.CDLL(candidate)
    raise FileNotFoundError("libhisparse_onload.so not found; build client/hisparse_onload or set HISPARSE_ONLOAD_LIB")


def bind(library: ctypes.CDLL) -> None:
    store = ctypes.c_void_p
    signatures = {
        "hisparse_onload_store_create": ([INT64, INT32, INT32], store),
        "hisparse_onload_store_destroy": ([store], None),
        "hisparse_onload_resolve": ([store, ctypes.POINTER(ctypes.c_char_p), INT64, ctypes.POINTER(CHint)], INT32),
        "hisparse_onload_prefetch": ([store, ctypes.POINTER(ctypes.c_char_p), INT64P, INT64, INT64,
                                     ctypes.POINTER(UINT64), ctypes.POINTER(INT32)], INT32),
        "hisparse_onload_prefetch_poll": ([store, UINT64, ctypes.POINTER(INT32), INT64, INT64P], INT32),
        "hisparse_onload_prefetch_cancel": ([store, UINT64], INT32),
        "hisparse_onload_acquire_read": ([store, ctypes.c_char_p, INT64, INT64, INT64, ctypes.POINTER(CLease)], INT32),
        "hisparse_onload_release": ([store, UINT64], INT32),
        "hisparse_onload_read_region": ([store, UINT64, ctypes.POINTER(UINT8P), INT64P], INT32),
        "hisparse_onload_retain": ([store, ctypes.c_char_p, INT64, UINT64, INT64P], INT32),
        "hisparse_onload_drop_logical_ref": ([store, ctypes.c_char_p, INT64], INT32),
        "hisparse_onload_begin_write": ([store, ctypes.c_char_p, ctypes.c_char_p, INT32, INT64, INT64, INT64,
                                         ctypes.POINTER(CLease)], INT32),
        "hisparse_onload_write_region": ([store, UINT64, ctypes.POINTER(UINT8P), INT64P], INT32),
        "hisparse_onload_commit": ([store, UINT64, INT64, INT64, UINT64, INT32, ctypes.POINTER(CReceipt)], INT32),
        "hisparse_onload_abort": ([store, UINT64, INT64], INT32),
        "hisparse_onload_query_commit": ([store, UINT64, ctypes.POINTER(CReceipt)], INT32),
        "hisparse_onload_publish_manifest": ([store, ctypes.c_char_p, ctypes.c_char_p, INT64,
                                              ctypes.POINTER(ctypes.c_char_p), INT64P, INT64P, UINT64P, INT64, INT32,
                                              INT64P, ctypes.POINTER(INT32)], INT32),
        "hisparse_onload_expire": ([store, ctypes.c_char_p, INT64], INT32),
        "hisparse_onload_evict": ([store, ctypes.c_char_p], INT32),
        "hisparse_onload_spill": ([store, ctypes.c_char_p], INT32),
        "hisparse_onload_set_remote_copy": ([store, ctypes.c_char_p, INT64, UINT8P, INT64], INT32),
        "hisparse_onload_declare_remote": ([store, ctypes.c_char_p, INT64, INT64], INT32),
        "hisparse_onload_complete_transfer": ([store, ctypes.c_char_p, INT64, UINT8P, INT64], INT32),
        "hisparse_onload_finish_transfer": ([store, ctypes.c_char_p, INT64, INT32], INT32),
        "hisparse_onload_defer_transfers": ([store, INT32], INT32),
        "hisparse_onload_deferred_transfer_calls": ([], INT64),
        "hisparse_onload_restart": ([store], None),
        "hisparse_onload_local_bytes": ([store], INT64),
        "hisparse_onload_generation": ([store], INT64),
        "hisparse_onload_locality": ([store, ctypes.c_char_p], INT32),
        "hisparse_onload_gather_rows": ([ctypes.POINTER(UINT64), INT64P, INT64P, INT64, INT32, INT64,
                                         ctypes.POINTER(CLayout), ctypes.POINTER(CLayout), INT64P, INT64, INT64,
                                         UINT8P, INT64, ctypes.POINTER(CReport)], INT32),
        "hisparse_onload_write_blocks": ([UINT8P, INT64, INT64, ctypes.POINTER(CLayout), ctypes.POINTER(UINT64), INT64P,
                                          INT64P, INT64, INT32, INT64, ctypes.POINTER(CLayout), INT64P, INT64,
                                          ctypes.POINTER(CReport)], INT32),
        "hisparse_onload_compact_by_reach": ([INT64P, INT64P, INT64P, INT64, INT64, UINT8P, INT64, INT64,
                                              ctypes.POINTER(CCompact)], INT32),
        "hisparse_onload_compact_by_mask": ([INT64P, INT64P, INT64P, INT64, INT64, UINT8P,
                                             ctypes.POINTER(CCompact)], INT32),
        "hisparse_onload_compact_free": ([ctypes.POINTER(CCompact)], None),
    }
    for name, (arguments, result) in signatures.items():
        function = getattr(library, name)
        function.argtypes = arguments
        function.restype = result


def as_bytes(pointer: int, length: int) -> np.ndarray:
    return np.ctypeslib.as_array(ctypes.cast(pointer, UINT8P), shape=(length,))


def int64s(values, columns: int | None = None) -> np.ndarray:
    array = np.ascontiguousarray(values, dtype=np.int64)
    return array.reshape(-1, columns) if columns else array
