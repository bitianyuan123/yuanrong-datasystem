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
 * Description: Byte layout of one side of a row transfer. The arithmetic part is shared with device kernels.
 */
#ifndef DATASYSTEM_CLIENT_HISPARSE_ONLOAD_INCLUDE_HISPARSE_ONLOAD_LAYOUT_H
#define DATASYSTEM_CLIENT_HISPARSE_ONLOAD_INCLUDE_HISPARSE_ONLOAD_LAYOUT_H

#include "hisparse_onload/status.h"

#if defined(__CUDACC__)
#define HISPARSE_ONLOAD_HD __host__ __device__
#define HISPARSE_ONLOAD_HI __host__ __device__ __forceinline__
#else
#define HISPARSE_ONLOAD_HD
#define HISPARSE_ONLOAD_HI inline
#endif

namespace datasystem {
namespace hisparse_onload {
constexpr int32_t kMaxSegments = 4;

struct Segment {
    int64_t offset = 0;
    int64_t tokenStride = 0;
    int64_t bytes = 0;
};

struct RowLayout {
    int64_t pageTokens = 0;
    int64_t pageBytes = 0;
    int64_t pageStride = 0;
    int64_t blockPages = 1;
    int64_t blockStride = 0;
    int32_t segmentCount = 0;
    Segment segments[kMaxSegments];

    HISPARSE_ONLOAD_HI int64_t RowBytes() const
    {
        int64_t total = 0;
        for (int32_t i = 0; i < kMaxSegments; ++i) {
            total += segments[i].bytes;
        }
        return total;
    }

    // Offset of one row of one page inside a buffer whose pages and blocks are contiguous.
    HISPARSE_ONLOAD_HI int64_t PageOffset(int64_t page) const
    {
        return (page / blockPages) * blockStride + (page % blockPages) * pageStride;
    }

    HISPARSE_ONLOAD_HI int64_t SegmentAddress(int64_t pageOffset, int64_t row, int32_t segment) const
    {
        return pageOffset + segments[segment].offset + row * segments[segment].tokenStride;
    }

    HISPARSE_ONLOAD_HI int64_t RowOffset(int64_t row) const
    {
        int64_t offset = 0;
        for (int32_t i = 0; i < segmentCount; ++i) {
            offset += segments[i].offset + row * segments[i].tokenStride;
        }
        return offset;
    }

    Status Validate() const;
    // Address of one segment of one row in a contiguous buffer of `limit` bytes starting at `base`.
    Status LinearAddress(int64_t base, int64_t page, int64_t row, int32_t segment, int64_t limit, int64_t *address) const;
    // Address of one segment of one row in a bound page that starts at `pageBase` and spans `pageBytes`.
    Status BoundAddress(int64_t pageBase, int64_t pageLength, int64_t row, int32_t segment, int64_t *address) const;

    static RowLayout Linear(int64_t pageTokens, int64_t rowBytes);
    static RowLayout DeepSeekV4C4();
};
}  // namespace hisparse_onload
}  // namespace datasystem

#endif  // DATASYSTEM_CLIENT_HISPARSE_ONLOAD_INCLUDE_HISPARSE_ONLOAD_LAYOUT_H
