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

#ifndef DATASYSTEM_COMMON_RDMA_NATIVE_READ_TRACE_H
#define DATASYSTEM_COMMON_RDMA_NATIVE_READ_TRACE_H

#include <algorithm>
#include <array>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <time.h>

#include "datasystem/common/rdma/native_read_routes.h"

namespace datasystem {
namespace urma_read {
inline uint64_t TraceNowNs()
{
    return std::chrono::duration_cast<std::chrono::nanoseconds>(
        std::chrono::steady_clock::now().time_since_epoch()).count();
}

inline uint64_t ThreadTimeNs()
{
    timespec ts{};
    if (clock_gettime(CLOCK_THREAD_CPUTIME_ID, &ts) != 0) {
        return 0;
    }
    return static_cast<uint64_t>(ts.tv_sec) * 1000000000ULL + ts.tv_nsec;
}

inline uint64_t ThreadElapsedNs(uint64_t start)
{
    const auto end = ThreadTimeNs();
    return start && end > start ? end - start : 0;
}

struct PollTiming {
    uint64_t begin = 0;
    uint64_t end = 0;
};

// The single rail poller writes completion fields before publishing the final event.
// The posting thread reads them only after a successful drain of every WR in this chain.
struct ChainTrace {
    explicit ChainTrace(size_t count) : pending(count) {}

    void Complete(size_t index, const PollTiming &timing)
    {
        CompleteMask(uint32_t{ 1 } << (index % ROUTE_WIDTH), timing, index - index % ROUTE_WIDTH);
    }

    void CompleteMask(uint32_t mask, const PollTiming &timing, size_t offset = 0)
    {
        auto &seen = completed[offset / ROUTE_WIDTH];
        const auto fresh = mask & ~seen;
        if (!fresh) {
            return;
        }
        seen |= fresh;
        pending -= __builtin_popcount(fresh);
        if (!pending) {
            poll = timing;
            notify = TraceNowNs();
        }
    }

    std::array<uint32_t, MAX_CHAIN_PARTS> completed{};
    uint64_t pending;
    PollTiming poll;
    uint64_t notify = 0;
    uint64_t postBegin = 0;
    uint64_t postEnd = 0;
    uint64_t laneAcquire = 0;
    uint64_t prepareNs = 0;
    uint64_t eventBuildNs = 0;
    uint64_t groupWaitNs = 0;
    uint64_t eventReapNs = 0;
    uint64_t eventBlocks = 0;
    uint64_t eventRoutes = 0;
    uint64_t eventEntries = 0;
    uint64_t wrMetricSamples = 0;
    uint64_t eventAllocNs = 0;
    uint64_t eventIndexNs = 0;
};

struct TraceWindows {
    struct Window {
        uint64_t postEnd;
        uint64_t pollBegin;
    };
    static constexpr size_t MAX_WINDOWS = 16;
    std::array<Window, MAX_WINDOWS> values{};
    size_t count = 0;

    uint64_t Overlap(const TraceWindows &other) const
    {
        size_t a = 0, b = 0;
        while (a < count && b < other.count) {
            const auto &left = values[a];
            const auto &right = other.values[b];
            const auto end = std::min(left.pollBegin, right.pollBegin);
            const auto begin = std::max(left.postEnd, right.postEnd);
            if (left.postEnd != right.postEnd && begin < end) {
                return end - begin;
            }
            if (left.postEnd < right.postEnd) {
                ++a;
            } else {
                ++b;
            }
        }
        return 0;
    }
};

struct BatchTrace {
    TraceWindows intervals;
    uint64_t chains = 0;
    uint64_t overlapNs = 0;
    uint64_t postCallNs = 0;
    uint64_t postToPollNs = 0;
    uint64_t pollToNotifyNs = 0;
    uint64_t notifyToReturnNs = 0;
    uint64_t readyBacklogNs = 0;
    uint64_t waitReady = 0;
    uint64_t waitPending = 0;
    uint64_t pendingNs = 0;
    uint64_t earlyCqe = 0;
    uint64_t creditWaitNs = 0;
    uint64_t creditWaitCalls = 0;
    uint64_t creditWaitCpuNs = 0;
    uint64_t creditRetryNs = 0;
    uint64_t creditRetryCpuNs = 0;
    uint64_t laneAcquireNs = 0;
    uint64_t prepareNs = 0;
    uint64_t eventBuildNs = 0;
    uint64_t groupWaitNs = 0;
    uint64_t eventReapNs = 0;
    uint64_t postCpuNs = 0;
    uint64_t waitCpuNs = 0;
    uint64_t eventBlocks = 0;
    uint64_t eventRoutes = 0;
    uint64_t eventEntries = 0;
    uint64_t wrMetricSamples = 0;
    uint64_t eventAllocNs = 0;
    uint64_t eventIndexNs = 0;

    void Observe(const ChainTrace &chain, uint64_t waitBegin, uint64_t returned)
    {
        if (chain.pending || !chain.postBegin || !chain.poll.begin || chain.postEnd < chain.postBegin
            || chain.poll.end < chain.postBegin || chain.poll.end < chain.poll.begin || chain.notify < chain.poll.end
            || returned < chain.notify || waitBegin < chain.postEnd || returned < waitBegin) {
            return;
        }
        ++chains;
        laneAcquireNs += chain.laneAcquire;
        prepareNs += chain.prepareNs;
        eventBuildNs += chain.eventBuildNs;
        groupWaitNs += chain.groupWaitNs;
        eventReapNs += chain.eventReapNs;
        eventBlocks += chain.eventBlocks;
        eventRoutes += chain.eventRoutes;
        eventEntries += chain.eventEntries;
        wrMetricSamples += chain.wrMetricSamples;
        eventAllocNs += chain.eventAllocNs;
        eventIndexNs += chain.eventIndexNs;
        postCallNs += chain.postEnd - chain.postBegin;
        pollToNotifyNs += chain.notify - chain.poll.end;
        if (chain.postEnd < chain.poll.begin && intervals.count < intervals.values.size()) {
            auto i = intervals.count++;
            while (i && intervals.values[i - 1].postEnd > chain.postEnd) {
                intervals.values[i] = intervals.values[i - 1];
                --i;
            }
            intervals.values[i] = { chain.postEnd, chain.poll.begin };
        }
        if (chain.poll.end > chain.postEnd) {
            postToPollNs += chain.poll.end - chain.postEnd;
        } else {
            ++earlyCqe;
        }
        if (chain.notify > waitBegin) {
            ++waitPending;
            pendingNs += chain.notify - waitBegin;
        } else {
            ++waitReady;
            readyBacklogNs += waitBegin - chain.notify;
        }
        notifyToReturnNs += returned - std::max(chain.notify, waitBegin);
    }
};

// Session mutex protected. Compare completed batches in both time orders and never compare siblings.
class TraceHistory {
public:
    void Record(BatchTrace &batch)
    {
        for (const auto &prior : recent_) {
            batch.overlapNs = batch.intervals.Overlap(prior);
            if (batch.overlapNs) {
                break;
            }
        }
        recent_[next_] = batch.intervals;
        next_ = (next_ + 1) % recent_.size();
    }

private:
    std::array<TraceWindows, 8> recent_{};
    size_t next_ = 0;
};
}  // namespace urma_read
}  // namespace datasystem
#endif
