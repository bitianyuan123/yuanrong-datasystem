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

#include "hisparse_onload/transfer.h"

#include <algorithm>
#include <cstring>
#include <numeric>
#include <vector>

namespace datasystem {
namespace hisparse_onload {
namespace {
constexpr int64_t kUnbounded = INT64_MAX;

int64_t UsableRows(const BoundPage &page, const RowLayout &layout)
{
    return page.validRows > 0 ? std::min(page.validRows, layout.pageTokens) : layout.pageTokens;
}

int64_t PageBase(const BoundPage &page)
{
    return reinterpret_cast<int64_t>(page.base);
}

Status GatherAddresses(const GatherEntry &entry, const Binding &binding, const RowLayout &src, const RowLayout &dst,
                       int64_t dstRows, int64_t dstBytes, int64_t *srcAddress, int64_t *dstOffset)
{
    if (entry.srcPage < 0 || entry.srcPage >= binding.pageCount || entry.dstRow < 0 || entry.dstRow >= dstRows) {
        return Status(StatusCode::K_INVALID_ARGUMENT);
    }
    const BoundPage &page = binding.pages[entry.srcPage];
    if (entry.srcRow < 0 || entry.srcRow >= UsableRows(page, src)) {
        return Status(StatusCode::K_INVALID_ARGUMENT);
    }
    for (int32_t segment = 0; segment < src.segmentCount; ++segment) {
        if (src.segments[segment].bytes != dst.segments[segment].bytes) {
            return Status(StatusCode::K_NOT_SUPPORTED);
        }
        int64_t from = 0;
        int64_t to = 0;
        Status status = src.BoundAddress(PageBase(page), page.length, entry.srcRow, segment, &from);
        if (status.IsError()) {
            return status;
        }
        status = dst.LinearAddress(0, entry.dstRow / dst.pageTokens, entry.dstRow % dst.pageTokens, segment, dstBytes,
                                   &to);
        if (status.IsError()) {
            return status;
        }
        srcAddress[segment] = from;
        dstOffset[segment] = to;
    }
    return Status::OK();
}

Status WriteAddresses(int64_t srcRow, const BoundPage &page, int64_t dstRow, int32_t segment, const RowLayout &src,
                      const RowLayout &dst, int64_t srcBytes, int64_t *srcOffset, int64_t *dstAddress)
{
    if (src.segments[segment].bytes != dst.segments[segment].bytes) {
        return Status(StatusCode::K_NOT_SUPPORTED);
    }
    int64_t from = 0;
    int64_t to = 0;
    Status status = src.LinearAddress(0, srcRow / src.pageTokens, srcRow % src.pageTokens, segment, srcBytes, &from);
    if (status.IsError()) {
        return status;
    }
    status = dst.BoundAddress(PageBase(page), page.length, dstRow, segment, &to);
    if (status.IsError()) {
        return status;
    }
    *srcOffset = from;
    *dstAddress = to - PageBase(page);
    return Status::OK();
}

Status CheckWriteRange(const WriteRange &range, const RowLayout &src, int64_t srcRows, const Binding &binding,
                       const RowLayout &dst, int64_t srcBytes)
{
    if (range.rows <= 0 || range.srcRow < 0 || range.dstRow < 0 || range.dstPage < 0
        || range.dstPage >= binding.pageCount || range.srcRow > srcRows - range.rows) {
        return Status(StatusCode::K_INVALID_ARGUMENT);
    }
    const BoundPage &page = binding.pages[range.dstPage];
    if (range.dstRow >= UsableRows(page, dst) - range.rows + 1) {
        return Status(StatusCode::K_INVALID_ARGUMENT);
    }
    for (int64_t row = 0; row < range.rows; ++row) {
        for (int32_t segment = 0; segment < src.segmentCount; ++segment) {
            int64_t from = 0;
            int64_t to = 0;
            Status status = WriteAddresses(range.srcRow + row, page, range.dstRow + row, segment, src, dst, srcBytes,
                                           &from, &to);
            if (status.IsError()) {
                return status;
            }
        }
    }
    return Status::OK();
}
}  // namespace

Status ValidateGatherPlan(const GatherPlan &plan, const Binding &binding, const RowLayout &src, const RowLayout &dst,
                          int64_t dstRows)
{
    Status status = src.Validate();
    if (status.IsError()) {
        return status;
    }
    status = dst.Validate();
    if (status.IsError()) {
        return status;
    }
    if (plan.count < 0 || dstRows < 0 || src.segmentCount != dst.segmentCount
        || (plan.count > 0 && (plan.entries == nullptr || binding.pages == nullptr))
        || (plan.count > 0 && (binding.access & ACCESS_READ) == 0)) {
        return Status(StatusCode::K_INVALID_ARGUMENT);
    }
    int64_t srcAddress[kMaxSegments] = { 0 };
    int64_t dstOffset[kMaxSegments] = { 0 };
    for (int64_t i = 0; i < plan.count; ++i) {
        status = GatherAddresses(plan.entries[i], binding, src, dst, dstRows, kUnbounded, srcAddress, dstOffset);
        if (status.IsError()) {
            return status;
        }
    }
    std::vector<int64_t> order(plan.count);
    std::iota(order.begin(), order.end(), 0);
    std::sort(order.begin(), order.end(), [&plan](int64_t a, int64_t b) {
        const GatherEntry &left = plan.entries[a];
        const GatherEntry &right = plan.entries[b];
        if (left.dstRow != right.dstRow) {
            return left.dstRow < right.dstRow;
        }
        if (left.srcPage != right.srcPage) {
            return left.srcPage < right.srcPage;
        }
        return left.srcRow < right.srcRow;
    });
    for (size_t i = 1; i < order.size(); ++i) {
        const GatherEntry &previous = plan.entries[order[i - 1]];
        const GatherEntry &current = plan.entries[order[i]];
        if (previous.dstRow == current.dstRow
            && (previous.srcPage != current.srcPage || previous.srcRow != current.srcRow)) {
            return Status(StatusCode::K_CONFLICT);
        }
    }
    return Status::OK();
}

Status GatherRows(const Binding &binding, const RowLayout &src, const RowLayout &dst, const GatherPlan &plan,
                  int64_t dstRows, uint8_t *dstBase, int64_t dstBytes, TransferReport *report)
{
    if (report == nullptr || dstBase == nullptr) {
        return Status(StatusCode::K_INVALID_ARGUMENT);
    }
    Status status = ValidateGatherPlan(plan, binding, src, dst, dstRows);
    if (status.IsError()) {
        report->status = status;
        report->failedIndex = -1;
        return status;
    }
    TransferReport local;
    int64_t srcAddress[kMaxSegments] = { 0 };
    int64_t dstOffset[kMaxSegments] = { 0 };
    for (int64_t i = 0; i < plan.count; ++i) {
        status = GatherAddresses(plan.entries[i], binding, src, dst, dstRows, dstBytes, srcAddress, dstOffset);
        if (status.IsError()) {
            local.status = status;
            local.failedIndex = i;
            break;
        }
        for (int32_t segment = 0; segment < src.segmentCount; ++segment) {
            const int64_t bytes = src.segments[segment].bytes;
            std::memcpy(dstBase + dstOffset[segment], reinterpret_cast<const uint8_t *>(srcAddress[segment]), bytes);
            local.bytes += bytes;
        }
        ++local.rows;
    }
    *report = local;
    return status;
}

Status ValidateWriteRanges(const WriteRange *ranges, int64_t count, const RowLayout &src, int64_t srcRows,
                           const Binding &binding, const RowLayout &dst)
{
    Status status = src.Validate();
    if (status.IsError()) {
        return status;
    }
    status = dst.Validate();
    if (status.IsError()) {
        return status;
    }
    if (count < 0 || srcRows < 0 || src.segmentCount != dst.segmentCount
        || (count > 0 && (ranges == nullptr || binding.pages == nullptr))
        || (count > 0 && (binding.access & ACCESS_WRITE) == 0)) {
        return Status(StatusCode::K_INVALID_ARGUMENT);
    }
    for (int64_t i = 0; i < count; ++i) {
        status = CheckWriteRange(ranges[i], src, srcRows, binding, dst, kUnbounded);
        if (status.IsError()) {
            return status;
        }
    }
    return Status::OK();
}

Status WriteBlocks(const uint8_t *srcBase, int64_t srcBytes, const RowLayout &src, int64_t srcRows,
                   const Binding &binding, const RowLayout &dst, const WriteRange *ranges, int64_t count,
                   TransferReport *report)
{
    if (report == nullptr || srcBase == nullptr) {
        return Status(StatusCode::K_INVALID_ARGUMENT);
    }
    Status status = ValidateWriteRanges(ranges, count, src, srcRows, binding, dst);
    if (status.IsError()) {
        report->status = status;
        report->failedIndex = -1;
        return status;
    }
    TransferReport local;
    for (int64_t i = 0; i < count; ++i) {
        const WriteRange &range = ranges[i];
        const BoundPage &page = binding.pages[range.dstPage];
        const bool tight = src.segmentCount == 1 && src.segments[0].tokenStride == src.segments[0].bytes
                           && dst.segments[0].tokenStride == dst.segments[0].bytes
                           && (range.srcRow % src.pageTokens) + range.rows <= src.pageTokens;
        if (tight) {
            const int64_t bytes = range.rows * src.RowBytes();
            const int64_t from = src.PageOffset(range.srcRow / src.pageTokens) + src.segments[0].offset
                                 + (range.srcRow % src.pageTokens) * src.segments[0].tokenStride;
            const int64_t to = dst.segments[0].offset + range.dstRow * dst.segments[0].tokenStride;
            std::memcpy(page.base + to, srcBase + from, bytes);
            local.bytes += bytes;
            local.rows += range.rows;
            continue;
        }
        for (int64_t row = 0; row < range.rows; ++row) {
            for (int32_t segment = 0; segment < src.segmentCount; ++segment) {
                int64_t from = 0;
                int64_t to = 0;
                status = WriteAddresses(range.srcRow + row, page, range.dstRow + row, segment, src, dst, srcBytes,
                                        &from, &to);
                if (status.IsError()) {
                    local.status = status;
                    local.failedIndex = i;
                    *report = local;
                    return status;
                }
                std::memcpy(page.base + to, srcBase + from, src.segments[segment].bytes);
                local.bytes += src.segments[segment].bytes;
            }
            ++local.rows;
        }
    }
    *report = local;
    return Status::OK();
}
}  // namespace hisparse_onload
}  // namespace datasystem
