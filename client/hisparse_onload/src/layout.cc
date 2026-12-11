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

#include "hisparse_onload/layout.h"

#include <algorithm>
#include <array>

namespace datasystem {
namespace hisparse_onload {
namespace {
constexpr int64_t LAST_ROW_OFFSET = 1;

bool Add(int64_t a, int64_t b, int64_t *out)
{
    return __builtin_add_overflow(a, b, out);
}

bool Mul(int64_t a, int64_t b, int64_t *out)
{
    return __builtin_mul_overflow(a, b, out);
}

bool RowEnd(const Segment &segment, int64_t row, int64_t *end)
{
    int64_t span = 0;
    if (Mul(row, segment.tokenStride, &span) || Add(span, segment.offset, end) || Add(*end, segment.bytes, end)) {
        return false;
    }
    return true;
}
}  // namespace

RowLayout RowLayout::Linear(int64_t pageTokens, int64_t rowBytes)
{
    RowLayout layout;
    layout.pageTokens = pageTokens;
    layout.pageBytes = pageTokens * rowBytes;
    layout.pageStride = layout.pageBytes;
    layout.blockPages = 1;
    layout.blockStride = layout.pageBytes;
    layout.segmentCount = 1;
    layout.segments[0] = Segment{ 0, rowBytes, rowBytes };
    return layout;
}

RowLayout RowLayout::DeepSeekV4C4()
{
    RowLayout layout;
    layout.pageTokens = 64;
    layout.pageBytes = 37440;
    layout.pageStride = 37440;
    layout.blockPages = 1;
    layout.blockStride = 37440;
    layout.segmentCount = 2;
    layout.segments[0] = Segment{ 0, 576, 576 };
    layout.segments[1] = Segment{ 36864, 8, 8 };
    return layout;
}

Status RowLayout::Validate() const
{
    if (pageTokens <= 0 || pageBytes <= 0 || blockPages <= 0 || segmentCount <= 0 || segmentCount > kMaxSegments) {
        return Status(StatusCode::K_INVALID_ARGUMENT);
    }
    if (pageStride < pageBytes || pageStride < 0 || blockStride < 0 || (blockPages == 1 && pageStride != pageBytes)) {
        return Status(StatusCode::K_INVALID_ARGUMENT);
    }
    int64_t blockSpan = 0;
    if (Mul(pageStride, blockPages - LAST_ROW_OFFSET, &blockSpan) || Add(blockSpan, pageBytes, &blockSpan)
        || blockSpan > blockStride) {
        return Status(StatusCode::K_INVALID_ARGUMENT);
    }
    std::array<int32_t, kMaxSegments> order{};
    for (int32_t i = 0; i < segmentCount; ++i) {
        order[i] = i;
        const Segment &segment = segments[i];
        int64_t end = 0;
        if (segment.bytes <= 0 || segment.offset < 0 || segment.tokenStride < 0
            || !RowEnd(segment, pageTokens - LAST_ROW_OFFSET, &end) || end > pageBytes) {
            return Status(StatusCode::K_INVALID_ARGUMENT);
        }
    }
    std::sort(order.begin(), order.begin() + segmentCount,
              [this](int32_t a, int32_t b) { return segments[a].offset < segments[b].offset; });
    for (int32_t i = 1; i < segmentCount; ++i) {
        const Segment &previous = segments[order[i - 1]];
        const Segment &next = segments[order[i]];
        int64_t previousEnd = 0;
        int64_t nextStart = 0;
        int64_t lastRow = pageTokens - LAST_ROW_OFFSET;
        if (previous.offset + previous.bytes > next.offset || !RowEnd(previous, lastRow, &previousEnd)            || Mul(lastRow, next.tokenStride, &nextStart) || Add(nextStart, next.offset, &nextStart)
            || previousEnd > nextStart) {
            return Status(StatusCode::K_INVALID_ARGUMENT);
        }
    }
    return Status::OK();
}

Status RowLayout::LinearAddress(int64_t base, int64_t page, int64_t row, int32_t segment, int64_t limit,
                                int64_t *address) const
{
    if (base < 0 || limit < 0 || page < 0 || row < 0 || row >= pageTokens || segment < 0 || segment >= segmentCount) {
        return Status(StatusCode::K_INVALID_ARGUMENT);
    }
    int64_t block = 0;
    int64_t inBlock = 0;
    int64_t offset = 0;
    int64_t term = 0;
    int64_t end = 0;
    const Segment &part = segments[segment];
    block = page / blockPages;
    inBlock = page % blockPages;
    if (Mul(block, blockStride, &offset) || Mul(inBlock, pageStride, &term) || Add(offset, term, &offset)
        || Mul(row, part.tokenStride, &term) || Add(offset, part.offset, &offset) || Add(offset, term, &offset)
        || Add(offset, part.bytes, &end) || Add(base, end, &end) || end > limit) {
        return Status(StatusCode::K_INVALID_ARGUMENT);
    }
    *address = base + offset;
    return Status::OK();
}

Status RowLayout::BoundAddress(int64_t pageBase, int64_t pageLength, int64_t row, int32_t segment,
                               int64_t *address) const
{
    if (pageBase < 0 || pageLength < 0 || row < 0 || row >= pageTokens || segment < 0 || segment >= segmentCount) {
        return Status(StatusCode::K_INVALID_ARGUMENT);
    }
    const Segment &part = segments[segment];
    int64_t offset = 0;
    int64_t end = 0;
    if (Mul(row, part.tokenStride, &offset) || Add(offset, part.offset, &offset) || Add(offset, part.bytes, &end)
        || end > pageLength) {
        return Status(StatusCode::K_INVALID_ARGUMENT);
    }
    *address = pageBase + offset;
    return Status::OK();
}
}  // namespace hisparse_onload
}  // namespace datasystem
