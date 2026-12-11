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
 * Description: Stable compaction of native segmented or masked plans into transfer rows and pending rows.
 */
#ifndef DATASYSTEM_CLIENT_HISPARSE_ONLOAD_INCLUDE_HISPARSE_ONLOAD_COMPACT_H
#define DATASYSTEM_CLIENT_HISPARSE_ONLOAD_INCLUDE_HISPARSE_ONLOAD_COMPACT_H

#include <cstdint>
#include <vector>

#include "hisparse_onload/status.h"

namespace datasystem {
namespace hisparse_onload {
struct SegmentedPlan {
    const int64_t *srcRows = nullptr;
    const int64_t *dstRows = nullptr;
    const int64_t *counts = nullptr;
    int64_t requests = 0;
    int64_t width = 0;
};

struct CompactResult {
    std::vector<int64_t> readySrc;
    std::vector<int64_t> readyDst;
    std::vector<int64_t> readyPositions;
    std::vector<int64_t> pendingSrc;
    std::vector<int64_t> pendingPositions;
    std::vector<int64_t> readyCounts;
    std::vector<int64_t> pendingCounts;
};

/**
 * @brief Splits the valid prefix of every request into rows whose source page is readable now and the rest.
 * @param[in] reach Flags indexed by source page, which is srcRow / pageTokens.
 */
Status CompactByReach(const SegmentedPlan &plan, const uint8_t *reach, int64_t reachPages, int64_t pageTokens,
                      CompactResult *result);

/**
 * @brief Keeps the pairs whose mask is non-zero, in row-major order.
 */
Status CompactByMask(const SegmentedPlan &plan, const uint8_t *mask, CompactResult *result);
}  // namespace hisparse_onload
}  // namespace datasystem

#endif  // DATASYSTEM_CLIENT_HISPARSE_ONLOAD_INCLUDE_HISPARSE_ONLOAD_COMPACT_H
