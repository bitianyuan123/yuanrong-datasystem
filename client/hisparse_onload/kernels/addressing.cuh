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
 * Description: Device address arithmetic shared with the host reference through layout.h.
 *
 * NOT COMPILED in the development environment, which has no CUDA toolkit. The single-host GPU acceptance
 * step builds every kernel in this directory and compares each path with the byte reference in transfer.cc.
 *
 * Performance rules:
 * - Row addresses are computed from the same RowLayout arithmetic as the host reference; nothing is
 *   precomputed per row on the host.
 * - A binding is a table of pages in device memory with stable addresses, so a launch can be captured.
 * - A plan is validated per entry on the device. An invalid entry stops counting as moved and is reported;
 *   the host reference rejects the whole plan instead, so a plan that passes here moves identical bytes.
 */
#ifndef DATASYSTEM_CLIENT_HISPARSE_ONLOAD_KERNELS_ADDRESSING_CUH
#define DATASYSTEM_CLIENT_HISPARSE_ONLOAD_KERNELS_ADDRESSING_CUH

#include <cstdint>

#include "hisparse_onload/layout.h"
#include "hisparse_onload/status.h"

namespace datasystem {
namespace hisparse_onload {
constexpr int64_t K_UNBOUNDED_BYTES = INT64_MAX;

struct DevicePage {
    const uint8_t *base = nullptr;
    int64_t length = 0;
    int64_t validRows = 0;
};

struct DeviceBinding {
    const DevicePage *pages = nullptr;
    int64_t pageCount = 0;
};

struct TransferStatus {
    int32_t code = 0;
    int32_t reserved = 0;
    int64_t rows = 0;
    int64_t bytes = 0;
    int64_t failedIndex = -1;
};

HISPARSE_ONLOAD_HI int64_t DeviceUsableRows(const DevicePage &page, const RowLayout &layout)
{
    return page.validRows > 0 ? (page.validRows < layout.pageTokens ? page.validRows : layout.pageTokens)
                              : layout.pageTokens;
}

// Offset of one segment of one row of one page in a buffer with page and block strides.
HISPARSE_ONLOAD_HI int64_t DeviceLinearOffset(const RowLayout &layout, int64_t page, int64_t row, int32_t segment)
{
    const int64_t pageOffset =
        (page / layout.blockPages) * layout.blockStride + (page % layout.blockPages) * layout.pageStride;
    const Segment &part = layout.segments[segment];
    return pageOffset + part.offset + row * part.tokenStride;
}

// Same test as RowLayout::LinearAddress: the segment must end inside `limit` bytes.
HISPARSE_ONLOAD_HI bool DeviceLinearAddress(const RowLayout &layout, int64_t page, int64_t row, int32_t segment,
                                            int64_t limit, const uint8_t *base, const uint8_t **address)
{
    if (page < 0 || row < 0 || row >= layout.pageTokens || segment < 0 || segment >= layout.segmentCount) {
        return false;
    }
    const Segment &part = layout.segments[segment];
    const int64_t offset = DeviceLinearOffset(layout, page, row, segment);
    if (offset < 0 || offset > limit || part.bytes > limit - offset) {
        return false;
    }
    *address = base + offset;
    return true;
}

// Same test as RowLayout::BoundAddress: the segment must end inside the bound page.
HISPARSE_ONLOAD_HI bool DeviceBoundAddress(const DevicePage &page, const RowLayout &layout, int64_t row,
                                           int32_t segment, const uint8_t **address)
{
    if (row < 0 || row >= layout.pageTokens || segment < 0 || segment >= layout.segmentCount) {
        return false;
    }
    const Segment &part = layout.segments[segment];
    const int64_t end = part.offset + row * part.tokenStride + part.bytes;
    if (end > page.length) {
        return false;
    }
    *address = page.base + part.offset + row * part.tokenStride;
    return true;
}

HISPARSE_ONLOAD_HI void FailAt(TransferStatus *status, int64_t index, StatusCode code)
{
    status->code = static_cast<int32_t>(code);
    status->failedIndex = index;
}
}  // namespace hisparse_onload
}  // namespace datasystem

#endif  // DATASYSTEM_CLIENT_HISPARSE_ONLOAD_KERNELS_ADDRESSING_CUH
