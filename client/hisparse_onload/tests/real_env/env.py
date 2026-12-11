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

"""Shared setup of the real-environment tests: locate the workspace, make the DataSystem SDK importable.

Every script accepts ``--self-check`` and runs its CPU part with the reference library, so the script logic
itself is verified without a GPU, a second host or the URMA stack.
"""
from __future__ import annotations

import ctypes
import sys
import types
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
KERNELS = ROOT / "kernels"
KERNEL_LIBRARY = ROOT / "build" / "libhisparse_onload_kernels.so"
REFERENCE_LIBRARY = ROOT / "build" / "libhisparse_onload.so"


def ensure_sdk() -> None:
    root = ROOT.parents[1]
    sys.path.insert(0, str(root / "python"))
    try:
        import yr.datasystem  # noqa: F401
    except ModuleNotFoundError as error:
        if error.name != "yr.datasystem._build_features":
            raise
        features = types.ModuleType("yr.datasystem._build_features")
        features.STREAM_EXPORTS = []
        sys.modules["yr.datasystem._build_features"] = features


class Segment(ctypes.Structure):
    _fields_ = [("offset", ctypes.c_int64), ("token_stride", ctypes.c_int64), ("bytes", ctypes.c_int64)]


class RowLayout(ctypes.Structure):
    _fields_ = [
        ("page_tokens", ctypes.c_int64), ("page_bytes", ctypes.c_int64), ("page_stride", ctypes.c_int64),
        ("block_pages", ctypes.c_int64), ("block_stride", ctypes.c_int64), ("segment_count", ctypes.c_int32),
        ("segments", Segment * 4),
    ]


class DevicePage(ctypes.Structure):
    _fields_ = [("base", ctypes.c_void_p), ("length", ctypes.c_int64), ("valid_rows", ctypes.c_int64)]


class DeviceBinding(ctypes.Structure):
    _fields_ = [("pages", ctypes.POINTER(DevicePage)), ("page_count", ctypes.c_int64)]


class TransferStatus(ctypes.Structure):
    _fields_ = [("code", ctypes.c_int32), ("reserved", ctypes.c_int32), ("rows", ctypes.c_int64),
                ("bytes", ctypes.c_int64), ("failed_index", ctypes.c_int64)]


def to_layout(layout) -> RowLayout:
    result = RowLayout()
    for name in ("page_tokens", "page_bytes", "page_stride", "block_pages", "block_stride"):
        setattr(result, name, getattr(layout, name))
    result.segment_count = len(layout.segments)
    for index, segment in enumerate(layout.segments):
        result.segments[index] = Segment(segment.offset, segment.token_stride, segment.bytes)
    return result


def build_kernels(arch: str) -> Path:
    """Compiles the device operators if they are missing or older than their sources."""
    sources = sorted(KERNELS.glob("*.cu")) + sorted(KERNELS.glob("*.cuh")) + [KERNELS / "hisparse_onload_kernels.h"]
    newest = max(path.stat().st_mtime for path in sources)
    if KERNEL_LIBRARY.exists() and KERNEL_LIBRARY.stat().st_mtime >= newest:
        return KERNEL_LIBRARY
    KERNEL_LIBRARY.parent.mkdir(parents=True, exist_ok=True)
    command = ["nvcc", "-std=c++17", "-O3", "-shared", "-Xcompiler", "-fPIC", f"-arch={arch}", "-I", str(ROOT)]
    command += [str(path) for path in sorted(KERNELS.glob("*.cu"))] + ["-o", str(KERNEL_LIBRARY)]
    import subprocess

    subprocess.run(command, check=True)
    return KERNEL_LIBRARY


class KernelLibrary:
    def __init__(self, path: Path):
        self.library = ctypes.CDLL(str(path))
        pointer = ctypes.POINTER
        self.library.HisparseOnloadGatherRows.argtypes = [
            pointer(DeviceBinding), pointer(RowLayout), pointer(RowLayout), pointer(ctypes.c_int64), ctypes.c_int64,
            ctypes.c_void_p, ctypes.c_int64, ctypes.c_int64, pointer(TransferStatus), ctypes.c_void_p,
        ]
        self.library.HisparseOnloadGatherRows.restype = ctypes.c_int32
        self.library.HisparseOnloadWriteBlocks.argtypes = [
            ctypes.c_void_p, ctypes.c_int64, pointer(RowLayout), ctypes.c_int64, pointer(DeviceBinding),
            pointer(RowLayout), pointer(ctypes.c_int64), ctypes.c_int64, pointer(TransferStatus), ctypes.c_void_p,
        ]
        self.library.HisparseOnloadWriteBlocks.restype = ctypes.c_int32
        self.library.HisparseOnloadCompactByReach.argtypes = [
            pointer(ctypes.c_int64), pointer(ctypes.c_int64), pointer(ctypes.c_int64), ctypes.c_int64, ctypes.c_int64,
            ctypes.c_void_p, ctypes.c_int64, ctypes.c_int64, pointer(ctypes.c_int64), pointer(ctypes.c_int64),
            pointer(ctypes.c_int64), pointer(ctypes.c_int64), pointer(ctypes.c_int64), pointer(ctypes.c_int32),
            ctypes.c_void_p,
        ]
        self.library.HisparseOnloadCompactByReach.restype = ctypes.c_int32
