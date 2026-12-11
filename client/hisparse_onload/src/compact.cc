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

#include "hisparse_onload/compact.h"

#include <algorithm>

namespace datasystem {
namespace hisparse_onload {
namespace {
Status CheckPlan(const SegmentedPlan &plan)
{
    if (plan.requests < 0 || plan.width < 0
        || (plan.requests > 0 && (plan.srcRows == nullptr || plan.dstRows == nullptr))) {
        return Status(StatusCode::K_INVALID_ARGUMENT);
    }
    return Status::OK();
}

int64_t ValidCount(const SegmentedPlan &plan, int64_t request)
{
    if (plan.counts == nullptr) {
        return plan.width;
    }
    const int64_t count = plan.counts[request];
    return count < 0 ? 0 : std::min(count, plan.width);
}
}  // namespace

Status CompactByReach(const SegmentedPlan &plan, const uint8_t *reach, int64_t reachPages, int64_t pageTokens,
                      CompactResult *result)
{
    Status status = CheckPlan(plan);
    if (status.IsError()) {
        return status;
    }
    if (result == nullptr || pageTokens <= 0 || (plan.requests > 0 && reach == nullptr)) {
        return Status(StatusCode::K_INVALID_ARGUMENT);
    }
    result->readyCounts.assign(plan.requests, 0);
    result->pendingCounts.assign(plan.requests, 0);
    result->readySrc.clear();
    result->readyDst.clear();
    result->readyPositions.clear();
    result->pendingSrc.clear();
    result->pendingPositions.clear();
    for (int64_t request = 0; request < plan.requests; ++request) {
        const int64_t count = ValidCount(plan, request);
        for (int64_t column = 0; column < count; ++column) {
            const int64_t srcRow = plan.srcRows[request * plan.width + column];
            if (srcRow < 0) {
                return Status(StatusCode::K_INVALID_ARGUMENT);
            }
            const int64_t page = srcRow / pageTokens;
            if (page >= reachPages) {
                return Status(StatusCode::K_INVALID_ARGUMENT);
            }
            const int64_t position = request * plan.width + column;
            if (reach[page] != 0) {
                result->readySrc.push_back(srcRow);
                result->readyDst.push_back(plan.dstRows[position]);
                result->readyPositions.push_back(position);
                ++result->readyCounts[request];
            } else {
                result->pendingSrc.push_back(srcRow);
                result->pendingPositions.push_back(position);
                ++result->pendingCounts[request];
            }
        }
    }
    return Status::OK();
}

Status CompactByMask(const SegmentedPlan &plan, const uint8_t *mask, CompactResult *result)
{
    Status status = CheckPlan(plan);
    if (status.IsError()) {
        return status;
    }
    if (result == nullptr || (plan.requests > 0 && mask == nullptr)) {
        return Status(StatusCode::K_INVALID_ARGUMENT);
    }
    result->readyCounts.assign(plan.requests, 0);
    result->pendingCounts.assign(plan.requests, 0);
    result->readySrc.clear();
    result->readyDst.clear();
    result->readyPositions.clear();
    result->pendingSrc.clear();
    result->pendingPositions.clear();
    for (int64_t request = 0; request < plan.requests; ++request) {
        const int64_t count = ValidCount(plan, request);
        for (int64_t column = 0; column < count; ++column) {
            const int64_t position = request * plan.width + column;
            if (mask[position] == 0) {
                continue;
            }
            if (plan.srcRows[position] < 0 || plan.dstRows[position] < 0) {
                return Status(StatusCode::K_INVALID_ARGUMENT);
            }
            result->readySrc.push_back(plan.srcRows[position]);
            result->readyDst.push_back(plan.dstRows[position]);
            result->readyPositions.push_back(position);
            ++result->readyCounts[request];
        }
    }
    return Status::OK();
}
}  // namespace hisparse_onload
}  // namespace datasystem
