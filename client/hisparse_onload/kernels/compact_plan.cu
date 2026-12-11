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
 * Description: Same-step split of a segmented plan by page readiness, on the device. NOT COMPILED here.
 *
 * This is the device counterpart of CompactByReach: a residency resolver that already knows which source
 * pages are readable emits the transfer rows without a plan read-back. One block handles one request row
 * and keeps the column order, so the result equals the host reference. Output arrays keep the
 * [requests, width] shape with each row's pairs left-aligned and a per-row count.
 */
#include <cub/block/block_scan.cuh>

#include "kernels/warp_copy.cuh"

namespace datasystem {
namespace hisparse_onload {
namespace {
constexpr int32_t COMPACT_THREADS = 256;

__global__ void CompactByReachKernel(const int64_t *__restrict__ srcRows, const int64_t *__restrict__ dstRows,
                                     const int64_t *__restrict__ counts, int64_t width, const uint8_t *__restrict__ reach,
                                     int64_t reachPages, int64_t pageTokens, int64_t *__restrict__ readySrc,
                                     int64_t *__restrict__ readyDst, int64_t *__restrict__ readyCounts,
                                     int64_t *__restrict__ pendingSrc, int64_t *__restrict__ pendingCounts,
                                     int32_t *__restrict__ code)
{
    using BlockScan = cub::BlockScan<int32_t, COMPACT_THREADS>;
    __shared__ typename BlockScan::TempStorage scan;
    const int64_t request = blockIdx.x;
    const int64_t count = counts == nullptr ? width : counts[request];
    const int64_t validCount = count < 0 ? 0 : (count < width ? count : width);
    int32_t ready = 0;
    int32_t pending = 0;
    for (int64_t first = 0; first < validCount; first += COMPACT_THREADS) {
        const int64_t column = first + threadIdx.x;
        int32_t isReady = 0;
        int32_t isPending = 0;
        int32_t invalid = 0;
        int64_t srcRow = -1;
        if (column < validCount) {
            srcRow = srcRows[request * width + column];
            if (srcRow < 0 || srcRow / pageTokens >= reachPages) {
                invalid = 1;
            } else {
                isReady = reach[srcRow / pageTokens] != 0 ? 1 : 0;
                isPending = 1 - isReady;
            }
        }
        int32_t readyRank = 0;
        int32_t readyTotal = 0;
        int32_t pendingRank = 0;
        int32_t pendingTotal = 0;
        BlockScan(scan).ExclusiveSum(isReady, readyRank, readyTotal);
        __syncthreads();
        BlockScan(scan).ExclusiveSum(isPending, pendingRank, pendingTotal);
        const bool anyInvalid = __syncthreads_or(invalid) != 0;
        if (anyInvalid) {
            if (threadIdx.x == 0) {
                atomicExch(code, static_cast<int32_t>(StatusCode::K_INVALID_ARGUMENT));
            }
            return;
        }
        if (isReady) {
            readySrc[request * width + ready + readyRank] = srcRow;
            readyDst[request * width + ready + readyRank] = dstRows[request * width + column];
        }
        if (isPending) {
            pendingSrc[request * width + pending + pendingRank] = srcRow;
        }
        ready += readyTotal;
        pending += pendingTotal;
        __syncthreads();
    }
    if (threadIdx.x == 0) {
        readyCounts[request] = ready;
        pendingCounts[request] = pending;
    }
}
}  // namespace

int32_t HisparseOnloadCompactByReach(const int64_t *srcRows, const int64_t *dstRows, const int64_t *counts,
                                     int64_t requests, int64_t width, const uint8_t *reach, int64_t reachPages,
                                     int64_t pageTokens, int64_t *readySrc, int64_t *readyDst, int64_t *readyCounts,
                                     int64_t *pendingSrc, int64_t *pendingCounts, int32_t *code, void *stream)
{
    if (requests < 0 || width < 0 || pageTokens <= 0 || reachPages < 0 || code == nullptr || readyCounts == nullptr
        || pendingCounts == nullptr
        || (requests > 0 && (srcRows == nullptr || dstRows == nullptr || reach == nullptr || readySrc == nullptr
                             || readyDst == nullptr || pendingSrc == nullptr))) {
        return HISPARSE_ONLOAD_KERNEL_INVALID_ARGUMENT;
    }
    const cudaError_t cleared = cudaMemsetAsync(code, 0, sizeof(int32_t), static_cast<cudaStream_t>(stream));
    if (cleared != cudaSuccess) {
        return HISPARSE_ONLOAD_KERNEL_LAUNCH_FAILED;
    }
    if (requests == 0 || width == 0) {
        return HISPARSE_ONLOAD_KERNEL_OK;
    }
    CompactByReachKernel<<<static_cast<unsigned int>(requests), COMPACT_THREADS, 0,
                           static_cast<cudaStream_t>(stream)>>>(srcRows, dstRows, counts, width, reach, reachPages,
                                                                pageTokens, readySrc, readyDst, readyCounts, pendingSrc,
                                                                pendingCounts, code);
    return LaunchError();
}
}  // namespace hisparse_onload
}  // namespace datasystem
