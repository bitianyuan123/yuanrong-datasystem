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

struct GatherActivity {
    std::array<uint32_t, MAX_PACKED_RAILS> depth{};
    size_t chains = 0;
    size_t wrs = 0;
    size_t peakDepth = 0;
    size_t peakChains = 0;
    size_t peakWrs = 0;

    void Posted(size_t rail, size_t count)
    {
        peakDepth = std::max<size_t>(peakDepth, ++depth[rail]);
        peakChains = std::max(peakChains, ++chains);
        wrs += count;
        peakWrs = std::max(peakWrs, wrs);
    }

    void Retired(size_t rail, size_t count)
    {
        --depth[rail];
        --chains;
        wrs -= count;
    }
};

using RailCredits = std::array<size_t, MAX_PACKED_RAILS>;

template <typename Post, typename Drain, typename Remaining>
Status SubmitRailPipeline(const RailPlans &plans, const RailCredits &credits, size_t sge, Post post, Drain drain,
                          Remaining remaining, uint64_t &blockedNs)
{
    CHECK_FAIL_RETURN_STATUS(!plans.empty() && plans.size() <= MAX_PACKED_RAILS && sge
                                 && sge <= RemoteSegInfo::MAX_GATHER_SGE,
                             K_INVALID, "Invalid packed WRITE pipeline");
    size_t depth = 0;
    for (size_t i = 0; i < plans.size(); ++i) {
        CHECK_FAIL_RETURN_STATUS((credits[i] || plans[i].posts.empty())
                                     && credits[i] <= RemoteSegInfo::MAX_PACKED_PIPELINE,
                                 K_INVALID, "Invalid packed WRITE rail credit");
        depth = std::max(depth, credits[i]);
    }

    auto queue = std::make_shared<EventWaiter>();
    std::vector<std::vector<uint64_t>> keys(depth * plans.size());
    std::array<size_t, MAX_PACKED_RAILS> next{};
    size_t active = 0;
    auto fill = [&](size_t slot) {
        const auto rail = slot % plans.size();
        if (slot / plans.size() >= credits[rail] || next[rail] == plans[rail].posts.size()) {
            return Status::OK();
        }
        CHECK_FAIL_RETURN_STATUS(remaining() > 0, K_RPC_DEADLINE_EXCEEDED, "Packed WRITE deadline expired");
        const auto &batch = plans[rail].posts[next[rail]++];
        const auto expected = (batch.spans.size() + sge - 1) / sge;
        CHECK_FAIL_RETURN_STATUS(expected && expected <= RemoteSegInfo::MAX_PACKED_WR,
                                 K_INVALID, "Packed WRITE chain out of range");
        auto notify = std::make_shared<EventWaiter>(queue, std::make_shared<Event>(slot), expected);
        RETURN_IF_NOT_OK(post(rail, batch, keys[slot], std::move(notify)));
        CHECK_FAIL_RETURN_STATUS(keys[slot].size() == expected, K_RUNTIME_ERROR, "Unexpected packed WRITE handle count");
        ++active;
        return Status::OK();
    };
    auto retire = [&](size_t slot) {
        auto rc = drain(slot % plans.size(), keys[slot]);
        keys[slot].clear();
        return rc;
    };

    Status result;
    for (size_t slot = 0; slot < keys.size() && result.IsOk(); ++slot) {
        result = fill(slot);
    }
    while (active && result.IsOk()) {
        std::shared_ptr<Event> token;
        const auto start = std::chrono::steady_clock::now();
        result = queue->WaitAny(std::chrono::milliseconds(std::max<int64_t>(remaining(), 0)), token);
        blockedNs += std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::steady_clock::now() - start)
                         .count();
        if (result.IsError()) {
            break;
        }
        const auto slot = token->GetRequestId();
        if (slot >= keys.size() || keys[slot].empty()) {
            result = Status(K_RUNTIME_ERROR, "Unknown packed WRITE completion");
            break;
        }
        --active;
        result = retire(slot);
        if (result.IsOk()) {
            result = fill(slot);
        }
    }
    // Only the per-WR drain can release the buffers. A failed/short post may never signal its group.
    for (size_t slot = 0; slot < keys.size(); ++slot) {
        if (!keys[slot].empty()) {
            auto rc = retire(slot);
            if (result.IsOk()) {
                result = rc;
            }
        }
    }
    return result;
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
