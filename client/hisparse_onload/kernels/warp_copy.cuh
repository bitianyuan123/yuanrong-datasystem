/**
 * Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

/**
 * Description: Warp-level row copy and launch helpers shared by the transfer kernels.
 *
 * NOT COMPILED in the development environment (no CUDA toolkit).
 */
#ifndef DATASYSTEM_CLIENT_HISPARSE_ONLOAD_KERNELS_WARP_COPY_CUH
#define DATASYSTEM_CLIENT_HISPARSE_ONLOAD_KERNELS_WARP_COPY_CUH

#include <cuda_runtime.h>
#include <cstdint>

#include "kernels/addressing.cuh"
#include "kernels/hisparse_onload_kernels.h"

namespace datasystem {
namespace hisparse_onload {
constexpr int32_t WARP_THREADS = 32;
constexpr int32_t WARPS_PER_BLOCK = 8;
constexpr int32_t BLOCK_THREADS = WARP_THREADS * WARPS_PER_BLOCK;
constexpr int64_t MAX_WARPS_PER_LAUNCH = 8192;

static_assert(sizeof(HisparseOnloadRowLayout) == sizeof(RowLayout), "row layout ABI differs");
static_assert(sizeof(HisparseOnloadDevicePage) == sizeof(DevicePage), "page ABI differs");
static_assert(sizeof(HisparseOnloadTransferStatus) == sizeof(TransferStatus), "status ABI differs");
static_assert(sizeof(HisparseOnloadSegment) == sizeof(Segment), "segment ABI differs");

// Every lane of one warp copies its share of one row segment: 16-byte vectors, then words, then bytes.
__device__ void CopyRowWarp(int32_t lane, const uint8_t *__restrict__ from, uint8_t *__restrict__ to, int64_t bytes)
{
    int64_t copied = 0;
    const uintptr_t alignment = reinterpret_cast<uintptr_t>(from) | reinterpret_cast<uintptr_t>(to);
    if ((alignment & 15) == 0) {
        const int64_t vectors = bytes / 16;
        const uint4 *source = reinterpret_cast<const uint4 *>(from);
        uint4 *target = reinterpret_cast<uint4 *>(to);
        for (int64_t i = lane; i < vectors; i += WARP_THREADS) {
            target[i] = source[i];
        }
        copied = vectors * 16;
    }
    if ((alignment & 3) == 0) {
        const int64_t words = (bytes - copied) / 4;
        const uint32_t *source = reinterpret_cast<const uint32_t *>(from + copied);
        uint32_t *target = reinterpret_cast<uint32_t *>(to + copied);
        for (int64_t i = lane; i < words; i += WARP_THREADS) {
            target[i] = source[i];
        }
        copied += words * 4;
    }
    for (int64_t i = copied + lane; i < bytes; i += WARP_THREADS) {
        to[i] = from[i];
    }
}

__device__ void AddMoved(TransferStatus *status, int64_t bytes)
{
    atomicAdd(reinterpret_cast<unsigned long long *>(&status->rows), 1ULL);
    atomicAdd(reinterpret_cast<unsigned long long *>(&status->bytes), static_cast<unsigned long long>(bytes));
}

inline RowLayout ToLayout(const HisparseOnloadRowLayout &layout)
{
    RowLayout result;
    result.pageTokens = layout.pageTokens;
    result.pageBytes = layout.pageBytes;
    result.pageStride = layout.pageStride;
    result.blockPages = layout.blockPages;
    result.blockStride = layout.blockStride;
    result.segmentCount = layout.segmentCount;
    for (int32_t i = 0; i < kMaxSegments; ++i) {
        result.segments[i].offset = layout.segments[i].offset;
        result.segments[i].tokenStride = layout.segments[i].tokenStride;
        result.segments[i].bytes = layout.segments[i].bytes;
    }
    return result;
}

inline int32_t ClearStatus(TransferStatus *status, void *stream)
{
    const cudaError_t cleared = cudaMemsetAsync(status, 0, sizeof(TransferStatus), static_cast<cudaStream_t>(stream));
    return cleared == cudaSuccess ? HISPARSE_ONLOAD_KERNEL_OK : HISPARSE_ONLOAD_KERNEL_LAUNCH_FAILED;
}

inline int32_t LaunchError()
{
    return static_cast<int32_t>(cudaGetLastError());
}
}  // namespace hisparse_onload
}  // namespace datasystem

#endif  // DATASYSTEM_CLIENT_HISPARSE_ONLOAD_KERNELS_WARP_COPY_CUH
