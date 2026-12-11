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
 * Description: Row gather from bound pages into a strided destination. NOT COMPILED here (no CUDA toolkit).
 *
 * One warp moves one row segment, so a row of a few hundred bytes (576 B or 656 B for MLA) keeps every
 * lane on the 16-byte path and no block launch is spent per row. The grid is bounded by the row count,
 * not by the device, so a captured launch keeps its geometry for any plan that fits the bound.
 * An entry is validated completely before any of its bytes moves; the host reference validates the whole
 * plan first, so a plan the host accepts produces the same bytes here.
 */
#include "kernels/warp_copy.cuh"

namespace datasystem {
namespace hisparse_onload {
namespace {
__global__ void GatherRowsKernel(DeviceBinding binding, RowLayout src, RowLayout dst, const int64_t *__restrict__ entries,
                                 int64_t count, uint8_t *__restrict__ dstBase, int64_t dstRows, int64_t dstBytes,
                                 TransferStatus *__restrict__ status)
{
    const int64_t warp = (blockIdx.x * BLOCK_THREADS + threadIdx.x) / WARP_THREADS;
    const int64_t warps = (gridDim.x * BLOCK_THREADS) / WARP_THREADS;
    const int32_t lane = threadIdx.x % WARP_THREADS;
    for (int64_t index = warp; index < count; index += warps) {
        const int64_t srcPage = entries[index * 3];
        const int64_t srcRow = entries[index * 3 + 1];
        const int64_t dstRow = entries[index * 3 + 2];
        bool valid = srcPage >= 0 && srcPage < binding.pageCount && srcRow >= 0 && dstRow >= 0 && dstRow < dstRows
                     && srcRow < DeviceUsableRows(binding.pages[srcPage], src);
        const uint8_t *from[kMaxSegments] = {};
        const uint8_t *to[kMaxSegments] = {};
        for (int32_t segment = 0; valid && segment < src.segmentCount; ++segment) {
            valid = src.segments[segment].bytes == dst.segments[segment].bytes
                    && DeviceBoundAddress(binding.pages[srcPage], src, srcRow, segment, &from[segment])
                    && DeviceLinearAddress(dst, dstRow / dst.pageTokens, dstRow % dst.pageTokens, segment, dstBytes,
                                           dstBase, &to[segment]);
        }
        if (valid) {
            for (int32_t segment = 0; segment < src.segmentCount; ++segment) {
                CopyRowWarp(lane, from[segment], to[segment], src.segments[segment].bytes);
            }
        }
        if (lane == 0) {
            if (valid) {
                AddMoved(status, src.RowBytes());
            } else {
                FailAt(status, index, StatusCode::K_INVALID_ARGUMENT);
            }
        }
    }
}
}  // namespace

int32_t HisparseOnloadGatherRows(const HisparseOnloadDeviceBinding *binding, const HisparseOnloadRowLayout *src,
                                 const HisparseOnloadRowLayout *dst, const int64_t *entries, int64_t count,
                                 uint8_t *dstBase, int64_t dstRows, int64_t dstBytes,
                                 HisparseOnloadTransferStatus *status, void *stream)
{
    if (binding == nullptr || src == nullptr || dst == nullptr || status == nullptr || count < 0 || dstRows < 0
        || dstBytes < 0 || (count > 0 && (entries == nullptr || binding->pages == nullptr || dstBase == nullptr))) {
        return HISPARSE_ONLOAD_KERNEL_INVALID_ARGUMENT;
    }
    const RowLayout source = ToLayout(*src);
    const RowLayout target = ToLayout(*dst);
    if (source.Validate().IsError() || target.Validate().IsError()
        || source.segmentCount != target.segmentCount) {
        return HISPARSE_ONLOAD_KERNEL_INVALID_ARGUMENT;
    }
    const int32_t cleared = ClearStatus(reinterpret_cast<TransferStatus *>(status), stream);
    if (cleared != HISPARSE_ONLOAD_KERNEL_OK || count == 0) {
        return cleared;
    }
    const DeviceBinding device{reinterpret_cast<const DevicePage *>(binding->pages), binding->pageCount};
    const int64_t warps = count < MAX_WARPS_PER_LAUNCH ? count : MAX_WARPS_PER_LAUNCH;
    const unsigned int blocks = static_cast<unsigned int>((warps + WARPS_PER_BLOCK - 1) / WARPS_PER_BLOCK);
    GatherRowsKernel<<<blocks, BLOCK_THREADS, 0, static_cast<cudaStream_t>(stream)>>>(
        device, source, target, entries, count, dstBase, dstRows, dstBytes, reinterpret_cast<TransferStatus *>(status));
    return LaunchError();
}
}  // namespace hisparse_onload
}  // namespace datasystem
