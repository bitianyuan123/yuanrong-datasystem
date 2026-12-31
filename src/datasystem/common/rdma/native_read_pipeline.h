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

#ifndef DATASYSTEM_COMMON_RDMA_NATIVE_READ_PIPELINE_H
#define DATASYSTEM_COMMON_RDMA_NATIVE_READ_PIPELINE_H

#include <optional>
#include <ostream>
#include "datasystem/common/rdma/native_poll.h"
#include "datasystem/common/rdma/native_read_plan.h"

namespace datasystem::urma_read {
// Advisory load per SQ group. Physical credits and completion lifetime belong to the transport.
class CallerWindow {
public:
    static bool Eligible(const Plan &plan, size_t width, size_t minimum)
    {
        return width && plan.ports == 1 && plan.fanout == 1 && plan.lanes[0] > 1
            && plan.rails[0].size() >= minimum && !plan.sqRing && plan.submitters > 1
            && width <= plan.jettyLimit && plan.jettyLimit % width == 0;
    }

    CallerWindow(std::atomic<uint64_t> &loads, Plan &plan, size_t width, NativeReadStats &stats) : loads_(loads)
    {
        static_assert(MAX_READ_JETTIES <= sizeof(uint64_t));
        const auto groups = plan.jettyLimit / width;
        auto current = loads.load(std::memory_order_relaxed);
        size_t best;
        uint8_t count;
        do {
            best = plan.laneBase % groups;
            count = Load(current, best);
            for (size_t i = 1; count && i < groups; ++i) {
                const size_t candidate = (plan.laneBase + i) % groups;
                const auto n = Load(current, candidate);
                if (n < count) {
                    best = candidate;
                    count = n;
                }
            }
            if (count == UINT8_MAX) {
                break;
            }
            delta_ = uint64_t{ 1 } << (8 * best);
        } while (!loads.compare_exchange_weak(current, current + delta_, std::memory_order_relaxed));
        if (count == UINT8_MAX) {
            delta_ = 0;
        }
        plan.laneBase = best * width;
        plan.lanes[0] = std::min(width, plan.lanes[0]);
        plan.callerWindow = true;
        plan.submitters = 1;
        stats.callerSqBatches = 1;
        stats.callerSqShared = count != 0;
        stats.callerSqLanes = plan.lanes[0];
    }

    ~CallerWindow()
    {
        if (delta_) {
            loads_.fetch_sub(delta_, std::memory_order_relaxed);
        }
    }

    CallerWindow(const CallerWindow &) = delete;
    CallerWindow &operator=(const CallerWindow &) = delete;

private:
    static uint8_t Load(uint64_t loads, size_t index)
    {
        return static_cast<uint8_t>(loads >> (8 * index));
    }

    std::atomic<uint64_t> &loads_;
    uint64_t delta_ = 0;
};

struct QueuePolicy {
    uint32_t limit = 0;
    uint32_t serialMax = 0;

    bool Parse(const char *wrLimit, const char *maxPieces)
    {
        return Option(wrLimit, MAX_WR, limit) && Option(maxPieces, MAX_WR, serialMax);
    }

    size_t Chain(size_t width) const
    {
        return limit ? std::min<size_t>(limit, width) : width;
    }

    bool Apply(Plan &plan) const
    {
        plan.sqWrLimit = limit;
        if (limit) {
            for (auto &width : plan.widths) {
                width = Chain(width);
            }
        }
        if (!serialMax || plan.submitters <= 1 || plan.PieceCount() > serialMax) {
            return false;
        }
        plan.submitters = 1;
        plan.postBurst = 1;
        plan.parallelRails = false;
        return true;
    }
};

struct RowAlignment {
    uint64_t rows = 0;
    uint64_t aligned64 = 0;
    uint64_t aligned1024 = 0;
    uint64_t cross64k = 0;

    void Observe(const Plan &plan)
    {
        constexpr size_t row = 584;
        constexpr size_t page = 64 * 1024;
        for (const auto &rail : plan.rails) {
            for (const auto &piece : rail) {
                if (piece.size == row) {
                    ++rows;
                    aligned64 += piece.source % 64 == 0;
                    aligned1024 += piece.source % 1024 == 0;
                    cross64k += piece.source % page > page - row;
                }
            }
        }
    }
};

// Count virtual page runs in plan order per rail. These are not hardware translations or observed TLB misses.
struct SourceLocality {
    struct Counter {
        const char *suffix;
        unsigned shift;
        uint64_t runs = 0;
        uint64_t split = 0;
        uint64_t previous = UINT64_MAX;
    };
    std::array<Counter, 5> pages{ { { "4k", 12 }, { "64k", 16 }, { "2m", 21 }, { "512m", 29 }, { "1g", 30 } } };

    void Observe(const Plan &plan)
    {
        for (const auto &rail : plan.rails) {
            for (auto &p : pages) {
                p.previous = UINT64_MAX;
            }
            for (const auto &piece : rail) {
                for (auto &p : pages) {
                    const auto first = piece.source >> p.shift;
                    const auto last = (piece.source + piece.size - 1) >> p.shift;
                    p.runs += (first != p.previous) + (last - first);
                    p.split += first != last;
                    p.previous = last;
                }
            }
        }
    }
};

inline std::ostream &operator<<(std::ostream &out, const SourceLocality &locality)
{
    for (const auto &p : locality.pages) {
        out << " runs" << p.suffix << '=' << p.runs << " split" << p.suffix << '=' << p.split;
    }
    return out;
}

struct PipelineSplit {
    size_t first, count;

    size_t Share(size_t depth, size_t lanes) const
    {
        const auto rest = depth % lanes;
        return count * (depth / lanes) + std::min(first + count, rest) - std::min(first, rest);
    }

    static PipelineSplit At(size_t total, size_t posters, size_t rank)
    {
        const auto rest = total % posters;
        return { rank * (total / posters) + std::min(rest, rank), total / posters + (rank < rest) };
    }
};

struct PipelineConfig {
    struct Route {
        size_t rail;
        size_t local;
    };
    struct Window {
        size_t width;
        size_t depth;
        size_t lanes;
        size_t posters;
    };
    size_t rail = 0;
    size_t posters = 0;
    size_t width = 0;
    size_t depth = 0;
    size_t lanes = 0;
    size_t rails = 0;
    std::array<Route, MAX_READ_JETTIES> routes{};
    std::array<Window, MAX_PACKED_RAILS> windows{};

    std::string Routes() const
    {
        std::string result;
        for (size_t i = 0; i < posters; ++i) {
            if (i) {
                result += ',';
            }
            result += std::to_string(routes[i].rail);
        }
        return result;
    }

    static PipelineConfig Select(const Plan &plan, size_t depth, size_t minimum = 0)
    {
        if (plan.PieceCount() < minimum || plan.fanout > plan.submitters
            || (plan.parallelRails ? (plan.fanout < 2 || plan.fanout != plan.ports) : plan.fanout != 1)) {
            return {};
        }
        PipelineConfig cfg;
        for (size_t r = 0; r < plan.rails.size(); ++r) {
            if (plan.rails[r].empty()) {
                continue;
            }
            const auto width = plan.widths[r];
            const auto limit = plan.RailDepth(r, depth);
            const auto lanes = std::min(plan.lanes[r], limit);
            if (!width || !lanes || (plan.fanout == 1 && lanes < 2)) {
                return {};
            }
            cfg.windows[r] = { width, limit, lanes, 0 };
            cfg.width = cfg.rails ? std::min(cfg.width, width) : width;
            cfg.depth = std::max(cfg.depth, limit);
            cfg.lanes = std::max(cfg.lanes, lanes);
            ++cfg.rails;
        }
        if (cfg.rails != plan.fanout) {
            return {};
        }
        const auto target = std::min(plan.submitters, cfg.routes.size());
        for (size_t i = 0; i < cfg.lanes && cfg.posters < target; ++i) {
            for (size_t r = 0; r < cfg.windows.size() && cfg.posters < target; ++r) {
                auto &window = cfg.windows[r];
                if (i < window.lanes) {
                    cfg.routes[cfg.posters++] = { r, window.posters++ };
                }
            }
        }
        cfg.rail = cfg.routes[0].rail;
        return cfg;
    }
};

// Each task owns a disjoint send window. Only counts cross cores, not queue slots or completion records.
class PipelineProgress {
public:
    void Enter(NativeReadStats &local)
    {
        const auto old = current_.fetch_add(POSTER, std::memory_order_relaxed);
        local.peakPosters = std::max<uint32_t>(local.peakPosters, 1 + old / POSTER);
    }

    void Leave(NativeReadStats &local, QueueWindow &held, const Submitted &out, size_t rail)
    {
        const auto before = held.size;
        if (out.count) {
            held.Add(out.jettyId);
        }
        const auto shift = JETTY_SHIFT + rail * RAIL_BITS;
        const uint64_t delta = out.count + (out.count ? CHAIN_UNIT : 0) + ((held.size - before) << shift);
        const auto active = current_.fetch_add(delta - POSTER, std::memory_order_relaxed) + delta - POSTER;
        local.peakOutstandingWrs = std::max(local.peakOutstandingWrs, active % CHAIN_UNIT);
        local.peakChains = std::max(local.peakChains, active % JETTY / CHAIN_UNIT);
        local.peakJetties = std::max<uint32_t>(local.peakJetties, (active >> shift) & JETTY_MASK);
    }

    void Retire(QueueWindow &held, const Submitted &out, size_t rail)
    {
        const auto before = held.size;
        held.Remove(out.jettyId);
        const auto shift = JETTY_SHIFT + rail * RAIL_BITS;
        current_.fetch_sub(out.count + CHAIN_UNIT + ((before - held.size) << shift), std::memory_order_relaxed);
    }

    std::atomic<bool> cancel{ false };

private:
    static constexpr uint64_t CHAIN_UNIT = 1ULL << 16;
    static constexpr size_t JETTY_SHIFT = 25;
    static constexpr size_t RAIL_BITS = 4;
    static constexpr uint64_t JETTY = 1ULL << JETTY_SHIFT;
    static constexpr uint64_t JETTY_MASK = (1ULL << RAIL_BITS) - 1;
    static constexpr uint64_t POSTER = JETTY << (RAIL_BITS * MAX_PACKED_RAILS);
    static_assert(MAX_PACKED_RAILS * MAX_PIPELINE * MAX_CHAIN < CHAIN_UNIT
                  && MAX_PACKED_RAILS * MAX_PIPELINE < JETTY / CHAIN_UNIT
                  && MAX_READ_JETTIES <= JETTY_MASK && MAX_READ_JETTIES <= UINT64_MAX / POSTER);
    alignas(128) std::atomic<uint64_t> current_{ 0 };
};

inline void MergePipeline(NativeReadStats &stats, const NativeReadStats &part)
{
    stats.eventModeMask |= part.eventModeMask;
    stats.drained &= part.drained;
    stats.peakChains = std::max(stats.peakChains, part.peakChains);
    stats.peakOutstandingWrs = std::max(stats.peakOutstandingWrs, part.peakOutstandingWrs);
    stats.peakJetties = std::max(stats.peakJetties, part.peakJetties);
    stats.peakSqWrs = std::max(stats.peakSqWrs, part.peakSqWrs);
    stats.peakPosters = std::max(stats.peakPosters, part.peakPosters);
    stats.parallelPosts += part.posts;
    stats.posts += part.posts;
    stats.wrs += part.wrs;
    stats.completed += part.completed;
    stats.bytes += part.bytes;
    stats.dstSges += part.dstSges;
    stats.readyReaps += part.readyReaps;
    stats.sqRingBatches |= part.sqRingBatches;
    stats.sqRingPosts += part.sqRingPosts;
    stats.sqRingRefills += part.sqRingRefills;
    stats.sqRingPulls += part.sqRingPulls;
    stats.sqRingPullPieces += part.sqRingPullPieces;
    stats.burstBatches |= part.burstBatches;
    stats.burstReaps += part.burstReaps;
    stats.completionGroups += part.completionGroups;
    stats.creditStalls += part.creditStalls;
    stats.creditWaitNs += part.creditWaitNs;
    stats.earlyCreditPosts += part.earlyCreditPosts;
    stats.templatePosts += part.templatePosts;
    stats.templateReuses += part.templateReuses;
    stats.metricBatchCalls += part.metricBatchCalls;
    stats.metricBatchSamples += part.metricBatchSamples;
    stats.lazyWakeGroups += part.lazyWakeGroups;
    stats.lazyWaits += part.lazyWaits;
    if (stats.trace && part.trace) {
        stats.trace->Merge(*part.trace);
    }
}

template <class Result, class Launch, class Post, class Wait>
Result RunPipelines(const Plan &plan, const PipelineConfig &cfg, NativeReadStats &stats, Launch launch,
                    Post post, Wait wait, bool (*ready)(const Submitted &))
{
    struct alignas(128) Task {
        NativeReadStats stats;
        Result result;
        uint64_t done = 0;
    };
    std::array<std::optional<Task>, MAX_READ_JETTIES> parts;
    std::array<RailPull, MAX_PACKED_RAILS> pulls;
    if (plan.sqRing && plan.ringPull) {
        for (size_t r = 0; r < cfg.windows.size(); ++r) {
            const auto &window = cfg.windows[r];
            if (window.posters < 2) {
                continue;
            }
            const auto first = PipelineSplit::At(window.lanes, window.posters, 0);
            const auto largest = plan.sqWrLimit ? first.Share(window.depth, window.lanes)
                                                : PipelineSplit::At(window.depth, window.posters, 0).count;
            const auto initial = largest * window.width;
            const auto reserved = initial * window.posters;
            if (plan.rails[r].size() > reserved) {
                auto &pull = pulls[r];
                pull.first = plan.rails[r].data() + reserved;
                pull.count = plan.rails[r].size() - reserved;
                pull.chunk = plan.ringPull * window.width;
                pull.initial = initial;
            }
        }
    }
    PipelineProgress progress;
    stats.drained = false;
    launch(cfg.posters, [&](size_t rank, const auto &remaining) {
        auto &task = parts[rank].emplace();
        auto &part = task.stats;
        if (stats.trace) {
            part.trace = std::make_shared<BatchTrace>();
        }
        const auto route = cfg.routes[rank];
        const auto &window = cfg.windows[route.rail];
        const auto &pieces = plan.rails[route.rail];
        const auto chains = (pieces.size() + window.width - 1) / window.width;
        auto split = [&](size_t total) { return PipelineSplit::At(total, window.posters, route.local); };
        const auto slice = split(chains);
        auto &pull = pulls[route.rail];
        const auto start = pull.initial ? route.local * pull.initial : slice.first * window.width;
        const auto length = pull.initial ? pull.initial : std::min(pieces.size() - start, slice.count * window.width);
        QueueSlice source{ pieces.data() + start, length, route.rail, &progress.cancel,
                           pull.initial ? &pull : nullptr };
        Plan local;
        local.jettyLimit = plan.jettyLimit;
        local.sqWrLimit = plan.sqWrLimit;
        local.reapBurst = plan.reapBurst;
        local.sqRing = plan.sqRing;
        const auto lanes = split(window.lanes);
        local.laneBase = (plan.laneBase + lanes.first) % plan.jettyLimit;
        local.lanes[route.rail] = lanes.count;
        local.widths[route.rail] = window.width;
        const auto depth = plan.sqWrLimit ? lanes.Share(window.depth, window.lanes) : split(window.depth).count;
        QueueWindow held;
        auto submit = [&](size_t rail, const Piece *data, size_t count, Submitted &out) {
            progress.Enter(part);
            auto rc = post(part, remaining, rail, data, count, out);
            progress.Leave(part, held, out, rail);
            if (rc.IsError() && (!out.blockedCredits || out.count)) {
                progress.cancel.store(true, std::memory_order_relaxed);
            }
            return rc;
        };
        auto reap = [&](size_t rail, const Submitted &work, uint64_t &done) {
            auto rc = wait(part, remaining, rail, work, done);
            progress.Retire(held, work, rail);
            if (rc.IsError()) {
                progress.cancel.store(true, std::memory_order_relaxed);
            }
            return rc;
        };
        task.result = Execute<Result>(local, part, submit, reap, window.width, depth,
                                      true, ready, nullptr, &source);
        task.done = TraceNowNs();
    });

    Result result;
    stats.drained = true;
    stats.jettyLimit = plan.jettyLimit;
    stats.selectedJetties = cfg.lanes;
    stats.minChain = cfg.width;
    stats.selectedDepth = cfg.depth;
    stats.parallelGroups = 1;
    uint64_t last = 0;
    std::array<bool, MAX_PACKED_RAILS> used{};
    for (size_t i = 0; i < cfg.posters; ++i) {
        auto &task = *parts[i];
        stats.rankMinWr = i ? std::min(stats.rankMinWr, task.stats.wrs) : task.stats.wrs;
        stats.rankMaxWr = std::max(stats.rankMaxWr, task.stats.wrs);
        if (task.result.IsError() && result.IsOk()) {
            result = task.result;
        }
        MergePipeline(stats, task.stats);
        const auto r = cfg.routes[i].rail;
        stats.railBytes[r] += task.stats.bytes;
        used[r] |= task.stats.wrs != 0;
        // Parallel tasks overlap. Report post/wait wall time from the last finisher, CPU from all tasks.
        if (task.done > last) {
            last = task.done;
            stats.postNs = task.stats.postNs;
            stats.waitNs = task.stats.waitNs;
        }
    }
    stats.rails = std::count(used.begin(), used.end(), true);
    return result;
}
}  // namespace datasystem::urma_read
#endif
