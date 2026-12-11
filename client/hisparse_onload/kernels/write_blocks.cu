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
 * Description: Consecutive source rows written into bound pages. NOT COMPILED here (no CUDA toolkit).
 *
 * Block x selects a range, the warps of the y column walk its rows. The grid is sized from an upper bound
 * on rows per range (the source row count), so no range length has to be read back to the host. Write-back
 * is not on the per-step path; correctness and a bounded grid matter more than full occupancy here.
 */
#include "kernels/warp_copy.cuh"

namespace datasystem {
namespace hisparse_onload {
namespace {
constexpr int64_t MAX_GRID_ROWS = 65535;

__global__ void WriteBlocksKernel(const uint8_t *__restrict__ srcBase, int64_t srcBytes, RowLayout src, int64_t srcRows,
                                  DeviceBinding binding, RowLayout dst, const int64_t *__restrict__ ranges,
                                  int64_t count, TransferStatus *__restrict__ status)
{
    const int64_t range = blockIdx.x;
    const int64_t firstRow = ranges[range * 4];
    const int64_t page = ranges[range * 4 + 1];
    const int64_t firstDestination = ranges[range * 4 + 2];
    const int64_t rows = ranges[range * 4 + 3];
    const int32_t lane = threadIdx.x % WARP_THREADS;
    const int64_t warp = blockIdx.y * WARPS_PER_BLOCK + threadIdx.x / WARP_THREADS;
    const int64_t warps = gridDim.y * WARPS_PER_BLOCK;
    for (int64_t row = warp; row < rows; row += warps) {
        const int64_t srcRow = firstRow + row;
        const int64_t dstRow = firstDestination + row;
        bool valid = page >= 0 && page < binding.pageCount && rows >= 0 && srcRow >= 0 && srcRow < srcRows && dstRow >= 0
                     && dstRow < DeviceUsableRows(binding.pages[page], dst);
        const uint8_t *from[kMaxSegments] = {};
        const uint8_t *to[kMaxSegments] = {};
        for (int32_t segment = 0; valid && segment < src.segmentCount; ++segment) {
            valid = src.segments[segment].bytes == dst.segments[segment].bytes
                    && DeviceLinearAddress(src, srcRow / src.pageTokens, srcRow % src.pageTokens, segment, srcBytes,
                                           srcBase, &from[segment])
                    && DeviceBoundAddress(binding.pages[page], dst, dstRow, segment, &to[segment]);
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
                FailAt(status, range, StatusCode::K_INVALID_ARGUMENT);
            }
        }
    }
}
}  // namespace

int32_t HisparseOnloadWriteBlocks(const uint8_t *srcBase, int64_t srcBytes, const HisparseOnloadRowLayout *src,
                                  int64_t srcRows, const HisparseOnloadDeviceBinding *binding,
                                  const HisparseOnloadRowLayout *dst, const int64_t *ranges, int64_t count,
                                  HisparseOnloadTransferStatus *status, void *stream)
{
    if (src == nullptr || binding == nullptr || dst == nullptr || status == nullptr || count < 0 || srcRows < 0
        || srcBytes < 0 || (count > 0 && (srcBase == nullptr || ranges == nullptr || binding->pages == nullptr))) {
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
    const int64_t columns = (srcRows + WARPS_PER_BLOCK - 1) / WARPS_PER_BLOCK;
    dim3 grid(static_cast<unsigned int>(count), static_cast<unsigned int>(columns < MAX_GRID_ROWS ? columns : MAX_GRID_ROWS));
    WriteBlocksKernel<<<grid, BLOCK_THREADS, 0, static_cast<cudaStream_t>(stream)>>>(
        srcBase, srcBytes, source, srcRows, device, target, ranges, count,
        reinterpret_cast<TransferStatus *>(status));
    return LaunchError();
}
}  // namespace hisparse_onload
}  // namespace datasystem
