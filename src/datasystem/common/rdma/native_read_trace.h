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
#include <utility>
#include <vector>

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

struct ChainScope {
    uint64_t prepareBegin = 0;
    uint64_t eventBegin = 0;
    uint64_t eventEnd = 0;
    PollTiming provider;
    uint64_t waitBegin = 0;
    uint64_t reapBegin = 0;
    uint64_t reapEnd = 0;
    uint64_t selected = 0;
    uint64_t notify = 0;
    uint64_t spinNs = 0;
    bool spun = false;
    bool spinHit = false;
    bool waitCalled = false;
};

struct CqeGroup {
    uint64_t observed;
    uint32_t wrs;
};

// The one poller for this chain's send JFC writes completion fields before publishing the final event.
// The posting thread reads them only after a successful drain of every WR in this chain.
struct ChainTrace {
    explicit ChainTrace(size_t count, bool queueStats = false) : pending(count)
    {
        if (queueStats) {
            groups.reserve(count);
        }
    }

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
        const auto n = __builtin_popcount(fresh);
        pending -= n;
        if (groups.capacity()) {
            if (!groups.empty() && groups.back().observed == timing.end) {
                groups.back().wrs += n;
            } else {
                groups.push_back({ timing.end, static_cast<uint32_t>(n) });
            }
        }
        if (!firstCqe) {
            firstCqe = timing.end;
        }
        if (timing.end >= firstCqe) {
            pollDelta += (timing.end - firstCqe) * n;
        }
        if (!pending) {
            poll = timing;
            notify = TraceNowNs();
        }
    }

    std::array<uint32_t, MAX_CHAIN_PARTS> completed{};
    std::vector<CqeGroup> groups;
    uint64_t pending;
    PollTiming poll;
    ChainScope scope;
    uint64_t firstCqe = 0;
    uint64_t pollDelta = 0;
    uint64_t notify = 0;
    uint32_t shard = 0;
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

struct QueueSample {
    uint64_t begin, end, poll, returned, lo, hi;
    uint32_t jetty, rail, wrs;
    uint32_t shard = 0;
    ChainScope scope{};
    std::vector<CqeGroup> groups{};
};

// Bound the time from doorbell to CQ observation. The lower bound excludes CQEs already seen at post return.
struct QueueFlight {
    struct Bound {
        uint64_t peak = 0;
        uint64_t busy = 0;
        uint64_t area = 0;

        void Add(uint64_t live, uint64_t span)
        {
            if (live && span) {
                peak = std::max(peak, live);
                busy += span;
                area += live * span;
            }
        }
    };
    Bound lo, hi;
    bool valid = false;

    void Measure(const QueueSample *first, size_t n)
    {
        struct Edge {
            uint64_t at;
            int64_t lower;
            int64_t upper;
        };
        std::vector<Edge> edges;
        edges.reserve(n * 3);
        for (size_t i = 0; i < n; ++i) {
            const auto &s = first[i];
            int64_t total = 0, late = 0;
            for (const auto &group : s.groups) {
                if (group.observed < s.begin || group.observed > s.poll) {
                    return;
                }
                const int64_t count = group.wrs;
                const auto after = group.observed > s.end ? count : 0;
                total += count;
                late += after;
                edges.push_back({ group.observed, -after, -count });
            }
            if (total != s.wrs) {
                return;
            }
            edges.push_back({ s.begin, 0, total });
            edges.push_back({ s.end, late, 0 });
        }
        std::sort(edges.begin(), edges.end(), [](const Edge &a, const Edge &b) { return a.at < b.at; });
        uint64_t previous = 0;
        int64_t low = 0, high = 0;
        for (const auto &edge : edges) {
            const auto dt = edge.at - previous;
            if (dt) {
                if (low < 0 || high < low) {
                    return;
                }
                lo.Add(low, dt);
                hi.Add(high, dt);
            }
            low += edge.lower;
            high += edge.upper;
            previous = edge.at;
        }
        valid = !low && !high;
    }
};

struct QueueSummary {
    QueueFlight flight;
    uint32_t shard = 0;
    uint64_t posts = 0, wrs = 0, held = 0, low = 0, high = 0;
    uint64_t gaps = 0, gapNs = 0, maxGap = 0, first = 0, last = 0, window = 0;

    void Add(const QueueSample &s)
    {
        if (!posts) {
            first = s.begin;
            shard = s.shard;
        } else if (s.begin > last) {
            ++gaps;
            gapNs += s.begin - last;
            maxGap = std::max(maxGap, s.begin - last);
        }
        last = std::max(last, s.poll);
        ++posts;
        wrs += s.wrs;
        held += (s.returned - s.end) * s.wrs;
        low += s.lo;
        high += s.hi;
    }
};

struct QueueCapture {
    std::vector<QueueSample> samples;

    void Record(ChainTrace &c, uint64_t returned, uint32_t rail, uint32_t id, uint32_t count)
    {
        if (c.pending || !c.postBegin || c.postBegin > c.postEnd || c.postEnd > returned ||
            c.firstCqe < c.postBegin || c.firstCqe > c.poll.end || c.poll.end > returned) {
            return;
        }
        // A CQE can be observed before post returns. The doorbell lies inside the call.
        const auto upper = c.pollDelta + (c.firstCqe - c.postBegin) * count;
        const auto cost = (c.postEnd - c.postBegin) * count;
        samples.push_back({ c.postBegin, c.postEnd, c.poll.end, returned, upper - std::min(upper, cost), upper,
                            id, rail, count, c.shard, c.scope, std::move(c.groups) });
    }

    template <class Report>
    void Summarize(Report report)
    {
        if (samples.empty()) {
            return;
        }
        uint64_t start = UINT64_MAX, end = 0;
        for (const auto &s : samples) {
            start = std::min(start, s.begin);
            end = std::max(end, s.returned);
        }
        std::sort(samples.begin(), samples.end(), [](const auto &a, const auto &b) {
            if (a.rail != b.rail) {
                return a.rail < b.rail;
            }
            return a.jetty == b.jetty ? a.begin < b.begin : a.jetty < b.jetty;
        });
        for (size_t i = 0; i < samples.size();) {
            const auto &head = samples[i];
            QueueSummary totals;
            totals.window = end - start;
            do {
                totals.Add(samples[i++]);
            } while (i < samples.size() && samples[i].rail == head.rail && samples[i].jetty == head.jetty);
            totals.flight.Measure(&head, totals.posts);
            if (totals.flight.valid) {
                totals.low = totals.flight.lo.area;
                totals.high = totals.flight.hi.area;
            }
            report(head.rail, head.jetty, totals, totals.first - start, end - totals.last);
        }
    }
};

struct BatchTrace {
    QueueCapture queues;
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

    void Merge(const BatchTrace &other)
    {
        for (size_t i = 0; i < other.intervals.count; ++i) {
            const auto &window = other.intervals.values[i];
            AddWindow(window.postEnd, window.pollBegin);
        }
        queues.samples.insert(queues.samples.end(), other.queues.samples.begin(), other.queues.samples.end());
        chains += other.chains;
        overlapNs += other.overlapNs;
        postCallNs += other.postCallNs;
        postToPollNs += other.postToPollNs;
        pollToNotifyNs += other.pollToNotifyNs;
        notifyToReturnNs += other.notifyToReturnNs;
        readyBacklogNs += other.readyBacklogNs;
        waitReady += other.waitReady;
        waitPending += other.waitPending;
        pendingNs += other.pendingNs;
        earlyCqe += other.earlyCqe;
        creditWaitNs += other.creditWaitNs;
        creditWaitCalls += other.creditWaitCalls;
        creditWaitCpuNs += other.creditWaitCpuNs;
        creditRetryNs += other.creditRetryNs;
        creditRetryCpuNs += other.creditRetryCpuNs;
        laneAcquireNs += other.laneAcquireNs;
        prepareNs += other.prepareNs;
        eventBuildNs += other.eventBuildNs;
        groupWaitNs += other.groupWaitNs;
        eventReapNs += other.eventReapNs;
        postCpuNs += other.postCpuNs;
        waitCpuNs += other.waitCpuNs;
        eventBlocks += other.eventBlocks;
        eventRoutes += other.eventRoutes;
        eventEntries += other.eventEntries;
        wrMetricSamples += other.wrMetricSamples;
        eventAllocNs += other.eventAllocNs;
        eventIndexNs += other.eventIndexNs;
    }

    void AddWindow(uint64_t sent, uint64_t polled)
    {
        if (sent >= polled || intervals.count == intervals.values.size()) {
            return;
        }
        auto i = intervals.count++;
        while (i && intervals.values[i - 1].postEnd > sent) {
            intervals.values[i] = intervals.values[i - 1];
            --i;
        }
        intervals.values[i] = { sent, polled };
    }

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
        AddWindow(chain.postEnd, chain.poll.begin);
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
