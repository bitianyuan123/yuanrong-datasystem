/**
 * Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 * http://www.apache.org/licenses/LICENSE-2.0
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#ifndef DATASYSTEM_COMMON_RDMA_NATIVE_READ_PLAN_H
#define DATASYSTEM_COMMON_RDMA_NATIVE_READ_PLAN_H

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <string>
#include <vector>

#include "datasystem/common/rdma/packed_rails.h"

namespace datasystem {
class UrmaConnection;
class Event;

struct NativeReadStats {
    uint64_t posts = 0;
    uint64_t wrs = 0;
    uint64_t completed = 0;
    uint64_t bytes = 0;
    uint64_t rails = 0;
    uint64_t completionGroups = 0;
    uint64_t dstSges = 0;
    uint64_t postNs = 0;
    uint64_t waitNs = 0;
    bool drained = true;
    std::array<uint64_t, MAX_PACKED_RAILS> railBytes{};
};

namespace urma_read {
constexpr size_t CHAIN = 32;
constexpr size_t MAX_PIPELINE = 4;
constexpr size_t MAX_DST_SGE = 6;
static_assert(CHAIN <= 32, "completion mask has 32 slots");
constexpr size_t MAX_WR = 65536;
constexpr uint64_t STRIPE_THRESHOLD = 16384;

struct Endpoint {
    std::string address;
    std::string instanceId;
    uint64_t localBase;
    uint64_t localSize;
    size_t dstSgeLimit = 1;
    bool groupWait = true;
    bool requireRegistered = false;
};

struct Piece {
    uint64_t segment;
    uint64_t source;
    uint64_t destination;
    uint32_t size;
};

// Completion and error bits share one atomic word. Repeated CQEs cannot satisfy a missing slot.
template <class Signal>
class CompletionGroup {
public:
    explicit CompletionGroup(size_t count) : mask_((uint64_t{ 1 } << count) - 1), signal_(0)
    {
    }

    void Complete(size_t index, bool failed)
    {
        const uint64_t bit = uint64_t{ 1 } << index;
        const auto before = bits_.fetch_or(bit | (failed ? bit << CHAIN : 0), std::memory_order_acq_rel);
        if (!(before & bit) && ((before | bit) & mask_) == mask_) {
            signal_.NotifyAll();
        }
    }

    bool Success(size_t count, int64_t timeoutMs)
    {
        if (timeoutMs < 0 || (uint64_t{ 1 } << count) - 1 != mask_) {
            return false;
        }
        if ((bits_.load(std::memory_order_acquire) & mask_) != mask_
            && signal_.WaitFor(std::chrono::milliseconds(timeoutMs)).IsError()) {
            return false;
        }
        return bits_.load(std::memory_order_acquire) == mask_;
    }

private:
    const uint64_t mask_;
    std::atomic<uint64_t> bits_{ 0 };
    Signal signal_;
};

struct Submitted {
    std::shared_ptr<UrmaConnection> owner;
    std::shared_ptr<CompletionGroup<Event>> group;
    std::array<uint64_t, CHAIN> keys;
    size_t count = 0;
    size_t dstSges = 0;
    uint64_t bytes = 0;
};

// The UDMA READ SQE encodes src[0] and an array of local destinations.
inline size_t ScatterCount(const Piece *pieces, size_t remaining, size_t maxSge, uint64_t maxBytes)
{
    const size_t limit = std::min({ remaining, maxSge, MAX_DST_SGE });
    uint64_t bytes = pieces[0].size;
    size_t n = 1;
    while (n < limit && pieces[n].segment == pieces[0].segment
           && pieces[n].source == pieces[0].source + bytes && bytes + pieces[n].size <= maxBytes) {
        bytes += pieces[n++].size;
    }
    return n;
}

struct Plan {
    std::array<std::vector<Piece>, MAX_PACKED_RAILS> rails;
    size_t longest = 0;
    bool multipleSegments = false;

    bool Add(size_t rail, uint64_t segment, uint64_t source, uint64_t destination, uint64_t bytes, uint32_t limit)
    {
        if (rail >= rails.size() || !bytes || !limit || source < segment || bytes > UINT64_MAX - source
            || bytes > UINT64_MAX - destination) {
            return false;
        }
        auto &list = rails[rail];
        while (bytes) {
            auto *last = list.empty() ? nullptr : &list.back();
            const bool merge = last && last->segment == segment && last->source + last->size == source
                               && last->destination + last->size == destination && last->size < limit;
            const auto cap = merge ? limit - last->size : limit;
            auto n = static_cast<uint32_t>(std::min<uint64_t>(bytes, cap));
            if (merge) {
                last->size += n;
            } else {
                if (list.size() == MAX_WR) {
                    return false;
                }
                list.push_back({ segment, source, destination, n });
            }
            bytes -= n;
            source += n;
            destination += n;
        }
        longest = std::max(longest, list.size());
        return true;
    }
};

template <class Span>
bool Build(const std::vector<Span> &spans, uint64_t destination, uint64_t capacity, uint32_t limit,
           size_t count, size_t start, Plan &plan, uint64_t threshold = STRIPE_THRESHOLD)
{
    if (spans.empty() || plan.longest || !count || count > MAX_PACKED_RAILS
        || !destination || capacity > UINT64_MAX - destination || !limit || spans.front().instanceId.empty()) {
        return false;
    }
    const auto &peer = spans.front().remote.request_address();
    uint64_t total = 0;
    for (const auto &span : spans) {
        const auto &remote = span.remote;
        if (!span.length || span.length > capacity - total || span.instanceId != spans.front().instanceId
            || !remote.seg_va() || !remote.client_id().empty() || remote.request_address().host() != peer.host()
            || remote.request_address().port() != peer.port() || remote.seg_data_offset() > UINT64_MAX - remote.seg_va()
            || span.offset > UINT64_MAX - remote.seg_va() - remote.seg_data_offset()) {
            return false;
        }
        plan.multipleSegments |= remote.seg_va() != spans.front().remote.seg_va();
        total += span.length;
    }
    const auto stripe = total < threshold ? total : total / count + (total % count != 0);
    const auto active = total < threshold ? size_t{ 1 } : count;
    for (size_t i = 0; i < active; ++i) {
        plan.rails[(start + i) % count].reserve(std::min(MAX_WR, spans.size() / active + 1));
    }
    uint64_t current = 0;
    for (const auto &span : spans) {
        uint64_t left = span.length;
        auto base = span.remote.seg_va();
        auto src = base + span.remote.seg_data_offset() + span.offset;
        while (left) {
            size_t rail = (start + current / stripe) % count;
            auto bytes = std::min(left, stripe - current % stripe);
            if (!plan.Add(rail, base, src, destination + current, bytes, limit)) {
                return false;
            }
            current += bytes;
            src += bytes;
            left -= bytes;
        }
    }
    return true;
}

template <typename Wr>
size_t Accepted(const Wr *first, size_t count, const Wr *bad, bool success)
{
    if (!success && bad != nullptr) {
        for (size_t i = 0; i < count; ++i) {
            if (first + i == bad) {
                return i;
            }
        }
    }
    return count;
}

// Submit to every participating rail before waiting. A failed post can still own a prefix of its chain.
template <typename Result, typename Post, typename Wait>
Result Execute(const Plan &plan, NativeReadStats &stats, Post post, Wait wait, size_t chain = CHAIN, size_t depth = 1)
{
    Result result;
    chain = std::clamp(chain, size_t{ 1 }, CHAIN);
    depth = std::clamp(depth, size_t{ 1 }, MAX_PIPELINE);
    for (size_t begin = 0; begin < plan.longest; begin += chain * depth) {
        std::array<Submitted, MAX_PACKED_RAILS * MAX_PIPELINE> submitted;
        stats.drained = false;
        size_t issued = 0;
        for (size_t round = 0; round < depth && result.IsOk(); ++round) {
            const size_t pos = begin + round * chain;
            if (pos >= plan.longest) {
                break;
            }
            for (size_t rail = 0; rail < plan.rails.size(); ++rail) {
                const auto &list = plan.rails[rail];
                auto &out = submitted[issued++];
                if (pos >= list.size()) {
                    continue;
                }
                result = post(rail, list.data() + pos, std::min(chain, list.size() - pos), out);
                if (pos == 0 && out.count) {
                    ++stats.rails;
                }
                stats.wrs += out.count;
                stats.completionGroups += out.count && static_cast<bool>(out.group);
                stats.dstSges += out.dstSges;
                stats.railBytes[rail] += out.bytes;
                stats.bytes += out.bytes;
                if (result.IsError()) {
                    break;
                }
            }
        }
        for (size_t i = 0; i < issued; ++i) {
            auto &out = submitted[i];
            if (!out.count) {
                continue;
            }
            auto rc = wait(i % MAX_PACKED_RAILS, out, stats.completed);
            if (result.IsOk() && rc.IsError()) {
                result = rc;
            }
        }
        stats.drained = stats.completed == stats.wrs;
        if (result.IsError()) {
            break;
        }
    }
    return result;
}
}  // namespace urma_read
}  // namespace datasystem
#endif
