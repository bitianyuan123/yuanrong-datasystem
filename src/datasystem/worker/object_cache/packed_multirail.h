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

#ifndef DATASYSTEM_WORKER_OBJECT_CACHE_PACKED_MULTIRAIL_H
#define DATASYSTEM_WORKER_OBJECT_CACHE_PACKED_MULTIRAIL_H

#include <array>
#include "datasystem/common/rdma/packed_rails.h"
#include "datasystem/worker/object_cache/packed_gather.h"

namespace datasystem {
namespace object_cache {
namespace packed {
struct RailPost {
    uint64_t offset;
    std::vector<LocalSgeInfo> spans;
};

struct RailPlan {
    uint64_t bytes = 0;
    std::vector<RailPost> posts;
};

using RailPlans = std::vector<RailPlan>;

inline Status PlanRails(const std::vector<LocalSgeInfo> &spans, const GatherLimits &limits, uint64_t total,
                        size_t count, uint64_t threshold, size_t first, RailPlans &out)
{
    CHECK_FAIL_RETURN_STATUS(count && count <= MAX_PACKED_RAILS && first < count && threshold && total
                                 && limits.Valid(), K_INVALID, "Invalid packed rail configuration");
    uint64_t remaining = total;
    for (const auto &span : spans) {
        CHECK_FAIL_RETURN_STATUS(span.writeSize && span.writeSize <= remaining
                                     && span.readOffset <= UINT64_MAX - span.writeSize,
                                 K_INVALID, "Invalid packed span");
        remaining -= span.writeSize;
    }
    CHECK_FAIL_RETURN_STATUS(!remaining, K_INVALID, "Packed rail extent mismatch");
    const auto active = total < threshold ? 1 : std::min<uint64_t>(total, count);
    RailPlans plans(count);
    size_t index = 0;
    uint64_t consumed = 0;
    uint64_t start = 0;
    std::vector<LocalSgeInfo> slice;
    for (size_t i = 0; i < active; ++i) {
        auto &plan = plans[(first + i) % count];
        const auto left = active - i;
        const auto target = (total - start) / left;
        const auto slack = target / 8;
        slice.clear();
        while (plan.bytes < target) {
            auto span = spans[index];
            span.readOffset += consumed;
            span.writeSize -= consumed;
            const auto need = target - plan.bytes;
            if (span.writeSize > need) {
                // Prefer a whole contiguous span when either boundary is close to the fair byte cut.
                const auto extra = span.writeSize - need;
                if (need <= slack && need <= extra) {
                    break;
                }
                if (extra > slack) {
                    span.writeSize = need;
                }
            }
            slice.push_back(span);
            plan.bytes += span.writeSize;
            consumed += span.writeSize;
            if (consumed == spans[index].writeSize) {
                ++index;
                consumed = 0;
            }
        }
        auto append = [&](const std::vector<LocalSgeInfo> &batch) {
            plan.posts.push_back({ start, batch });
            for (const auto &span : batch) {
                start += span.writeSize;
            }
            return Status::OK();
        };
        RETURN_IF_NOT_OK(SubmitGatherBatches(slice, limits, plan.bytes, append));
    }
    CHECK_FAIL_RETURN_STATUS(start == total, K_RUNTIME_ERROR, "Packed rail plan is incomplete");
    out.swap(plans);
    return Status::OK();
}

template <typename Post, typename Wait>
Status SubmitRailWaves(const RailPlans &plans, Post post, Wait wait)
{
    CHECK_FAIL_RETURN_STATUS(!plans.empty() && plans.size() <= MAX_PACKED_RAILS, K_INVALID, "Invalid rail count");
    std::array<std::vector<uint64_t>, MAX_PACKED_RAILS> events;
    for (size_t wave = 0;; ++wave) {
        bool submitted = false;
        Status result;
        for (size_t i = 0; i < plans.size(); ++i) {
            if (wave >= plans[i].posts.size()) {
                continue;
            }
            result = post(i, plans[i].posts[wave], events[i]);
            if (result.IsError()) {
                break;
            }
            submitted = true;
        }
        // Each CQ has a separate ID namespace. Drain the other rails even on the first error.
        for (size_t i = 0; i < plans.size(); ++i) {
            if (events[i].empty()) {
                continue;
            }
            auto rc = wait(i, events[i]);
            events[i].clear();
            if (result.IsOk() && rc.IsError()) {
                result = rc;
            }
        }
        if (!submitted || result.IsError()) {
            return result;
        }
    }
}
}  // namespace packed
}  // namespace object_cache
}  // namespace datasystem
#endif
