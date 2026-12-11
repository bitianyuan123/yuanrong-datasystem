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

"""vLLM pooled gather against the native host-pool gather, with synthetic KV pages.

    python3 test_vllm_pooled_path.py --self-check        # CPU: plan and delivery on the reference store
    python3 test_vllm_pooled_path.py --mode diff         # GPU: same plan through both gathers, byte for byte
    python3 test_vllm_pooled_path.py --mode timing       # GPU: per-layer cost of each gather

The model itself cannot run on a 24 GB card, so the pages are synthetic: 656-byte rows, 64 rows per page,
a hot tensor whose blocks carry tail padding like the real one. The plan is what the residency resolver
hands to the compact gather: logical host rows, absolute hot rows and a count per request.

The pooled path goes through the adapter proxy; its DataSystem backend reads pinned host pages with the
device operator, so the bytes cross PCIe exactly as they will in the product. The native path is
``hisparse_gather_compact`` on a full pinned host pool. Both must leave the same bytes in the hot tensor.
"""
from __future__ import annotations

import argparse
import ctypes
import importlib
import json
import sys
import time
import types
from pathlib import Path

import numpy as np

sys.path.insert(0, str(Path(__file__).resolve().parent))
import env  # noqa: E402

env.ensure_sdk()

from yr.datasystem.hisparse_onload.contract import (  # noqa: E402
    Access, AckLevel, Binding, Completion, LocalPage, Manifest, RowLayout, ShardRef, Status, Terminal, WriteIntent,
    WriteRange,
)
from yr.datasystem.hisparse_onload.native_backend import NativeBackend  # noqa: E402

WORKSPACE = env.ROOT.parents[2]
PAGE_TOKENS, ROW_BYTES, PAGES, REQUESTS, TOP_K, BLOCK_TOKENS = 64, 656, 96, 8, 2048, 128
PAGE_BYTES = PAGE_TOKENS * ROW_BYTES
CACHE = 0x1000


def adapter_module(name: str):
    """Imports a torch-free adapter module without importing the vLLM package."""
    for package, relative in (("vllm", "vllm/vllm"), ("vllm.v1", "vllm/vllm/v1"),
                              ("vllm.v1.hisparse", "vllm/vllm/v1/hisparse"),
                              ("vllm.v1.hisparse.onload", "vllm/vllm/v1/hisparse/onload")):
        if package not in sys.modules:
            module = types.ModuleType(package)
            module.__path__ = [str(WORKSPACE / relative)]
            sys.modules[package] = module
    return importlib.import_module(f"vllm.v1.hisparse.onload.{name}")


pooled_store = adapter_module("pooled_store")


def synthetic_pages(seed: int = 7) -> np.ndarray:
    return np.random.default_rng(seed).integers(0, 256, size=(PAGES, PAGE_BYTES), dtype=np.uint8)


def publish(store, backend: NativeBackend, pages: np.ndarray, local: int) -> None:
    """Every page is written and published once; pages at or after `local` are evicted to the remote tier."""
    layout = RowLayout.linear(1, PAGE_BYTES)
    for index in range(PAGES):
        key = f"model-a.p.{index}"
        status, lease = backend.begin_write(WriteIntent(key, key, "kv", PAGE_BYTES, True, 0, 0))
        assert status == Status.OK, status.name
        _, binding = backend.bind(lease, Access.WRITE)
        completion = backend.write_blocks(binding, layout, layout, [WriteRange(0, 0, 0, 1)], pages[index])
        assert completion.terminal == Terminal.OK, completion.status.name
        status, receipt = backend.commit(lease, PAGE_BYTES, 0, AckLevel.OWNER)
        assert status == Status.OK, status.name
        backend.publish_manifest(Manifest(key, "model-a", 0, (ShardRef(key, receipt.content_version, PAGE_BYTES, 0),)),
                                 AckLevel.OWNER)
        if index >= local:
            assert backend.evict(key) == Status.OK
        store.bind_page(CACHE, index, key, 1)


def plan(seed: int = 11):
    """Logical host rows and hot rows of one decode layer; every request selects TOP_K distinct rows."""
    generator = np.random.default_rng(seed)
    source = np.empty((REQUESTS, TOP_K), dtype=np.int64)
    for request in range(REQUESTS):
        source[request] = generator.choice(PAGES * PAGE_TOKENS, size=TOP_K, replace=False)
    return source, np.arange(REQUESTS * TOP_K, dtype=np.int64).reshape(REQUESTS, TOP_K), np.full(REQUESTS, TOP_K, dtype=np.int64)


def hot_layout() -> RowLayout:
    """Hot blocks of 128 token rows followed by 64 rows of tail padding, as the vLLM hot tensor has."""
    return pooled_store.strided_layout(BLOCK_TOKENS, ROW_BYTES, (BLOCK_TOKENS + 64) * ROW_BYTES)


def oracle(pages: np.ndarray, source: np.ndarray, hot: np.ndarray, layout: RowLayout) -> np.ndarray:
    blocks = int(hot.max()) // layout.page_tokens + 1
    destination = np.full((blocks * layout.block_stride,), 0xEE, dtype=np.uint8)
    for request, column in zip(*np.nonzero(source >= 0)):
        row, target = int(source[request, column]), int(hot[request, column])
        offset = target // layout.page_tokens * layout.block_stride + target % layout.page_tokens * layout.row_bytes
        page = pages[row // PAGE_TOKENS]
        destination[offset:offset + ROW_BYTES] = page[row % PAGE_TOKENS * ROW_BYTES:][:ROW_BYTES]
    return destination


def run_cpu() -> dict:
    pages = synthetic_pages()
    backend = NativeBackend(budget_bytes=PAGE_BYTES * 24)
    store = pooled_store.PooledPageStore(backend, byte_budget=PAGE_BYTES * 24)
    publish(store, backend, pages, local=24)
    source, hot, counts = plan()
    layout, destination_layout = RowLayout.linear(PAGE_TOKENS, ROW_BYTES), hot_layout()
    destination = np.full((int(hot.max()) // BLOCK_TOKENS * destination_layout.block_stride + destination_layout.block_stride,),
                          0xEE, dtype=np.uint8)
    expected = oracle(pages, source, hot, destination_layout)
    pairs = pooled_store.compact_pairs(source, hot, counts)
    begin = time.perf_counter()
    status = store.deliver(CACHE, pairs, layout, destination, destination_layout, int(hot.max()) + 1, None)
    elapsed = time.perf_counter() - begin
    backend.close()
    return {"mode": "cpu", "rows": int(pairs.shape[0]), "remote_pages": PAGES - 24, "status": status.name,
            "bytes_equal": bool(np.array_equal(destination[:expected.size], expected)),
            "host_reference_ms": elapsed * 1e3}


class PinnedGatherBackend(NativeBackend):
    """Reference store whose pages are mirrored in pinned memory and read by the device operator."""

    def __init__(self, torch, kernels, pinned, stream_handle):
        super().__init__(budget_bytes=PAGE_BYTES * PAGES)
        self.torch = torch
        self.kernels = kernels
        self.pinned = pinned
        self.stream = stream_handle
        self.entry_stage = None

    def bind(self, lease, access):
        if access != Access.READ:
            return super().bind(lease, access)
        index = int(lease.key.rsplit(".", 1)[1])
        base = self.pinned.data_ptr() + index * PAGE_BYTES
        return Status.OK, Binding(0, access, 0, (LocalPage(0, 0, PAGE_BYTES, PAGE_TOKENS),),
                                  self.pinned.numpy()[index])

    def gather_rows(self, binding, src_layout, dst_layout, plan, destination, dst_rows=0):
        self.entry_stage = torch_from_numpy(plan.entries)
        source, target = env.to_layout(src_layout), env.to_layout(dst_layout)
        table = self.table_from_binding(binding)
        status = self.torch.zeros(8, dtype=self.torch.int32)
        pointer = ctypes.POINTER(env.TransferStatus)
        code = self.kernels.HisparseOnloadGatherRows(ctypes.byref(table), ctypes.byref(source), ctypes.byref(target),
                                                     ctypes.c_void_p(self.entry_stage.data_ptr()), len(plan.entries),
                                                     ctypes.c_void_p(destination.data_ptr()), dst_rows,
                                                     destination_extent(destination),
                                                     ctypes.cast(status.data_ptr(), pointer), self.stream)
        assert code == 0, code
        return Completion(plan.epoch, Status.OK, Terminal.OK, len(plan.entries), 0)

    def table_from_binding(self, binding):
        row = binding.pages[0]
        address = binding.memory.ctypes.data
        return env.DeviceBinding(env.DevicePage(ctypes.c_void_p(address), row.length, row.valid_rows), 1)


def destination_extent(tensor) -> int:
    spans = sum((size - 1) * stride for size, stride in zip(tensor.shape, tensor.stride()))
    return (spans + 1) * tensor.element_size()


def torch_from_numpy(array):
    import torch

    return torch.from_numpy(np.ascontiguousarray(array, dtype=np.int64)).pin_memory()


def hot_view(torch, slab, blocks: int):
    stride = (BLOCK_TOKENS + 64) * ROW_BYTES
    return torch.as_strided(slab, size=(blocks, BLOCK_TOKENS, ROW_BYTES), stride=(stride, ROW_BYTES, 1))


def run_gpu(torch, mode: str) -> dict:
    from vllm.v1.hisparse.onload.pooled_backend import _PooledCacheOps

    kernels = env.KernelLibrary(env.build_kernels("sm_89"))
    pages = synthetic_pages()
    pinned = torch.from_numpy(pages.copy()).pin_memory()
    backend = PinnedGatherBackend(torch, kernels, pinned, ctypes.c_void_p(torch.cuda.current_stream().cuda_stream))
    store = pooled_store.PooledPageStore(backend, byte_budget=PAGE_BYTES * PAGES)
    publish(store, backend, pages, local=PAGES)
    source, hot, counts = plan()
    blocks = REQUESTS * TOP_K // BLOCK_TOKENS
    slab = torch.full((blocks * (BLOCK_TOKENS + 64) * ROW_BYTES,), 0xEE, dtype=torch.uint8, device="cuda")
    hot_cache = hot_view(torch, slab, blocks)
    host_cache = torch.empty((PAGES * PAGE_TOKENS, ROW_BYTES), dtype=torch.int8, device="cpu")
    device_plan = [torch.from_numpy(array.astype(np.int32)).to("cuda") for array in (source, hot, counts)]
    ops = _PooledCacheOps(torch.ops._C_cache_ops, store)

    pooled_begin, pooled_end = (torch.cuda.Event(enable_timing=True) for _ in range(2))
    pooled_begin.record()
    ops.hisparse_gather_compact(host_cache, hot_cache, *device_plan)
    pooled_end.record()
    torch.cuda.synchronize()

    native_slab = torch.full_like(slab, 0xEE)
    native_hot = hot_view(torch, native_slab, blocks)
    full_host = torch.from_numpy(pages.reshape(-1, ROW_BYTES).copy()).pin_memory()
    native_begin, native_end = (torch.cuda.Event(enable_timing=True) for _ in range(2))
    native_begin.record()
    torch.ops._C_cache_ops.hisparse_gather_compact(full_host, native_hot, *device_plan)
    native_end.record()
    torch.cuda.synchronize()
    backend.close()
    return {"mode": mode, "rows": int(source.size), "bytes_equal": bool(torch.equal(hot_cache, native_hot)),
            "pooled_ms": pooled_begin.elapsed_time(pooled_end), "native_ms": native_begin.elapsed_time(native_end)}


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--self-check", action="store_true")
    parser.add_argument("--mode", choices=("diff", "timing"), default="diff")
    args = parser.parse_args()
    if args.self_check:
        report = run_cpu()
        report["failures"] = int(report["status"] != "OK") + int(not report["bytes_equal"])
        print(json.dumps(report, indent=2))
        return 1 if report["failures"] else 0
    import torch

    report = run_gpu(torch, args.mode)
    print(json.dumps(report, indent=2))
    return 0 if report["bytes_equal"] else 1


if __name__ == "__main__":
    sys.exit(main())
