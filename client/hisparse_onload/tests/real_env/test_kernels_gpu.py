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

"""Device operators against the byte reference, then against a plain host-to-device copy.

    python3 test_kernels_gpu.py --self-check          # no GPU: binding sizes and the reference oracle
    python3 test_kernels_gpu.py --mode diff           # one GPU: every path, byte for byte
    python3 test_kernels_gpu.py --mode bench          # one GPU: gather throughput and the copy baseline

The differential cases are the ones the inference adapters produce: 656 B linear rows, the 64-row
compressed page with its scale plane, a hot tensor whose blocks are padded, a page that starts one byte off
a 16-byte boundary, and a plan with one entry outside its page.
"""
from __future__ import annotations

import argparse
import ctypes
import json
import sys
from pathlib import Path

import numpy as np

sys.path.insert(0, str(Path(__file__).resolve().parent))
import env  # noqa: E402

env.ensure_sdk()

from yr.datasystem.hisparse_onload import native  # noqa: E402
from yr.datasystem.hisparse_onload.contract import (  # noqa: E402
    Access, Binding, GatherPlan, LocalPage, RowLayout as Layout, Segment,
)
from yr.datasystem.hisparse_onload.native_backend import NativeBackend  # noqa: E402

LINEAR = Layout.linear(64, 656)
COMPRESSED = Layout.deepseek_v4_c4()
POINTER_STATUS = ctypes.POINTER(env.TransferStatus)


def host_status(torch, status):
    """Reads the 32-byte device status as the C struct."""
    host = status.cpu().numpy()
    return ctypes.cast(host.ctypes.data, POINTER_STATUS).contents


def page_bytes(layout: Layout, pages: int, seed: int, shift: int = 0) -> np.ndarray:
    """Back-to-back pages of a deterministic pattern; `shift` bytes of lead-in before the first page."""
    generator = np.random.default_rng(seed)
    data = generator.integers(0, 256, size=shift + pages * layout.page_bytes, dtype=np.uint8)
    return data


def reference_gather(data: np.ndarray, layout: Layout, pages: int, valid_rows: int, entries: np.ndarray, dst_layout: Layout,
                     dst_rows: int, shift: int = 0):
    """The C++ reference: one binding over `pages` consecutive pages of `data` starting at `shift`."""
    backend = NativeBackend(library=env.REFERENCE_LIBRARY)
    try:
        binding = Binding(0, Access.READ, 0,
                          tuple(LocalPage(page, shift + page * layout.page_bytes, layout.page_bytes, valid_rows)
                                for page in range(pages)), data)
        destination = np.full((dst_rows // dst_layout.page_tokens) * dst_layout.block_stride
                              + (dst_rows % dst_layout.page_tokens) * dst_layout.row_bytes + dst_layout.row_bytes, 0xEE,
                              dtype=np.uint8)
        completion = backend.gather_rows(binding, layout, dst_layout, GatherPlan(0, entries), destination, dst_rows)
        return destination, completion
    finally:
        backend.close()


def cases():
    """(name, source layout, pages, valid rows, entries, destination layout, destination rows, lead-in bytes)."""
    padded = Layout(64, 64 * 656, 64 * 656, 1, 80 * 656, (Segment(0, 656, 656),))
    return [
        ("linear-656", LINEAR, 3, 64, np.array([[0, 5, 3], [2, 63, 130], [1, 0, 70]], dtype=np.int64),
         Layout.linear(64, 656), 192, 0),
        ("compressed-c4", COMPRESSED, 2, 64, np.array([[0, 0, 0], [1, 63, 9], [0, 31, 64]], dtype=np.int64),
         COMPRESSED, 128, 0),
        ("padded-destination", LINEAR, 2, 64, np.array([[0, 1, 1], [1, 2, 66], [0, 7, 135]], dtype=np.int64),
         padded, 160, 0),
        ("unaligned-source", LINEAR, 2, 64, np.array([[0, 9, 4], [1, 10, 77]], dtype=np.int64),
         Layout.linear(64, 656), 128, 1),
        ("partial-page-watermark", LINEAR, 2, 16, np.array([[0, 15, 0], [1, 16, 1]], dtype=np.int64),
         Layout.linear(64, 656), 128, 0),
    ]


def self_check() -> int:
    reference = native.load_library(env.REFERENCE_LIBRARY)
    native.bind(reference)
    assert ctypes.sizeof(env.RowLayout) == ctypes.sizeof(native.CLayout), "kernel layout ABI differs from the reference"
    assert ctypes.sizeof(env.DevicePage) == 24 and ctypes.sizeof(env.TransferStatus) == 32
    failures = 0
    for name, layout, pages, valid, entries, dst_layout, dst_rows, shift in cases():
        data = page_bytes(layout, pages, seed=len(name))
        expected, completion = reference_gather(data, layout, pages, valid, entries, dst_layout, dst_rows, shift)
        rejected = name == "partial-page-watermark"
        if rejected:
            failures += completion.status.name != "INVALID_ARG"
            continue
        oracle = np.full_like(expected, 0xEE)
        for src_page, src_row, dst_row in entries:
            source = shift + int(src_page) * layout.page_bytes
            target = (int(dst_row) // dst_layout.page_tokens) * dst_layout.block_stride
            for segment, target_segment in zip(layout.segments, dst_layout.segments):
                count = segment.bytes
                oracle[target + target_segment.offset + (int(dst_row) % dst_layout.page_tokens) * target_segment.token_stride:][:count] = \
                    data[source + segment.offset + int(src_row) * segment.token_stride:][:count]
        failures += not np.array_equal(expected, oracle)
        failures += completion.done != (0 if rejected else len(entries))
    print(json.dumps({"self_check": "kernel differential oracle", "cases": len(cases()), "failures": failures}))
    return 1 if failures else 0


def run_diff(torch, kernels) -> int:
    report = {"mode": "diff", "cases": []}
    failures = 0
    for name, layout, pages, valid, entries, dst_layout, dst_rows, shift in cases():
        data = page_bytes(layout, pages, seed=len(name))
        source = torch.from_numpy(data).to("cuda")
        table = torch.tensor([[source.data_ptr() + shift + page * layout.page_bytes, layout.page_bytes, valid]
                              for page in range(pages)], dtype=torch.int64, device="cuda")
        plan = torch.from_numpy(entries).to("cuda").contiguous().view(-1)
        destination = torch.full((dst_rows * dst_layout.row_bytes + dst_layout.block_stride,), 0xEE, dtype=torch.uint8,
                                 device="cuda")
        status = torch.zeros(8, dtype=torch.int32, device="cuda")
        binding = env.DeviceBinding(env.DevicePage.from_address(table.data_ptr()), pages)
        src, dst = env.to_layout(layout), env.to_layout(dst_layout)
        code = kernels.HisparseOnloadGatherRows(ctypes.byref(binding), ctypes.byref(src), ctypes.byref(dst),
                                                ctypes.c_void_p(plan.data_ptr()), len(entries),
                                                ctypes.c_void_p(destination.data_ptr()), dst_rows,
                                                destination.numel(), ctypes.cast(status.data_ptr(), POINTER_STATUS),
                                                ctypes.c_void_p(torch.cuda.current_stream().cuda_stream))
        torch.cuda.synchronize()
        result = host_status(torch, status)
        expected, completion = reference_gather(data, layout, pages, valid, entries, dst_layout, dst_rows, shift)
        rejected = name == "partial-page-watermark"
        same = rejected or np.array_equal(destination.cpu().numpy()[:expected.size], expected)
        failures += not (code == 0 and same and (rejected or result.rows == len(entries)))
        report["cases"].append({"case": name, "return": code, "rows": int(result.rows), "bytes": int(result.bytes),
                                "failed_index": int(result.failed_index), "reference_status": completion.status.name,
                                "bytes_equal": bool(same)})
    print(json.dumps(report, indent=2))
    return 1 if failures else 0


def run_bench(torch, kernels) -> int:
    report = {"mode": "bench", "row_bytes": LINEAR.row_bytes, "results": []}
    for rows in (2048, 8192, 32768):
        entries = np.column_stack((np.zeros(rows, dtype=np.int64), np.arange(rows, dtype=np.int64) % 64,
                                   np.arange(rows, dtype=np.int64)))
        entries[:, 0] = np.arange(rows) // 64
        data = page_bytes(LINEAR, rows // 64 + 1, seed=rows)
        source = torch.from_numpy(data).to("cuda")
        count = rows // 64 + 1
        table = torch.tensor([[source.data_ptr() + page * LINEAR.page_bytes, LINEAR.page_bytes, 64]
                              for page in range(count)], dtype=torch.int64, device="cuda")
        plan = torch.from_numpy(entries).to("cuda").contiguous().view(-1)
        destination = torch.empty(rows * LINEAR.row_bytes, dtype=torch.uint8, device="cuda")
        status = torch.zeros(8, dtype=torch.int32, device="cuda")
        binding = env.DeviceBinding(env.DevicePage.from_address(table.data_ptr()), count)
        src, dst = env.to_layout(LINEAR), env.to_layout(LINEAR)
        stream = ctypes.c_void_p(torch.cuda.current_stream().cuda_stream)

        def gather() -> None:
            kernels.HisparseOnloadGatherRows(ctypes.byref(binding), ctypes.byref(src), ctypes.byref(dst),
                                             ctypes.c_void_p(plan.data_ptr()), rows, ctypes.c_void_p(destination.data_ptr()),
                                             rows, destination.numel(),
                                             ctypes.cast(status.data_ptr(), POINTER_STATUS), stream)

        def copy() -> None:
            destination.copy_(host_view, non_blocking=True)

        host = torch.from_numpy(data[: rows * LINEAR.row_bytes]).pin_memory()
        host_view = host.view(-1)
        timings = {}
        for label, operation in (("gather", gather), ("contiguous_copy", copy)):
            operation()
            torch.cuda.synchronize()
            start, end = torch.cuda.Event(enable_timing=True), torch.cuda.Event(enable_timing=True)
            start.record()
            for _ in range(30):
                operation()
            end.record()
            torch.cuda.synchronize()
            timings[label] = start.elapsed_time(end) / 30 * 1e-3
        moved = rows * LINEAR.row_bytes
        report["results"].append({"rows": rows, "gather_ms": timings["gather"] * 1e3,
                                  "gather_gbps": moved / timings["gather"] / 1e9, "copy_gbps": moved / timings["copy"] / 1e9})
    print(json.dumps(report, indent=2))
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--self-check", action="store_true")
    parser.add_argument("--mode", choices=("diff", "bench"), default="diff")
    parser.add_argument("--arch", default="sm_89", help="4090D is sm_89")
    args = parser.parse_args()
    if args.self_check:
        return self_check()
    import torch  # noqa: F401

    kernels = env.KernelLibrary(env.build_kernels(args.arch))
    return run_diff(torch, kernels) if args.mode == "diff" else run_bench(torch, kernels)


if __name__ == "__main__":
    sys.exit(main())
