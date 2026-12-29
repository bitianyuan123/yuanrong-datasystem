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

#include "datasystem/common/rdma/native_poll.h"
#include "datasystem/common/rdma/native_read_plan.h"

namespace datasystem::urma_read {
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
    size_t rail, posters, width, depth, lanes;

    static PipelineConfig Select(const Plan &plan, size_t depth, size_t minimum = 0)
    {
        if (plan.fanout == 1 && plan.PieceCount() >= minimum) {
            for (size_t r = 0; r < plan.rails.size(); ++r) {
                if (plan.lanes[r] > 1 && plan.widths[r]) {
                    depth = plan.RailDepth(r, depth);
                    const auto lanes = std::min(plan.lanes[r], depth);
                    return { r, std::min(lanes, plan.submitters), plan.widths[r], depth, lanes };
                }
            }
        }
        return {};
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

    void Leave(NativeReadStats &local, QueueWindow &held, const Submitted &out)
    {
        const auto before = held.size;
        if (out.count) {
            held.Add(out.jettyId);
        }
        const uint64_t delta = out.count + (out.count ? CHAIN_UNIT : 0) + (held.size - before) * JETTY;
        const auto active = current_.fetch_add(delta - POSTER, std::memory_order_relaxed) + delta - POSTER;
        local.peakOutstandingWrs = std::max(local.peakOutstandingWrs, active % CHAIN_UNIT);
        local.peakChains = std::max(local.peakChains, active % JETTY / CHAIN_UNIT);
        local.peakJetties = std::max<uint32_t>(local.peakJetties, active % POSTER / JETTY);
    }

    void Retire(QueueWindow &held, const Submitted &out)
    {
        const auto before = held.size;
        held.Remove(out.jettyId);
        current_.fetch_sub(out.count + CHAIN_UNIT + (before - held.size) * JETTY, std::memory_order_relaxed);
    }

    std::atomic<bool> cancel{ false };

private:
    static constexpr uint64_t CHAIN_UNIT = 1ULL << 16;
    static constexpr uint64_t JETTY = 1ULL << 24;
    static constexpr uint64_t POSTER = 1ULL << 32;
    static_assert(MAX_PIPELINE * MAX_CHAIN < CHAIN_UNIT && MAX_PIPELINE < JETTY / CHAIN_UNIT
                  && MAX_READ_JETTIES < POSTER / JETTY);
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
    const auto &pieces = plan.rails[cfg.rail];
    const auto chains = (pieces.size() + cfg.width - 1) / cfg.width;
    auto parts = std::make_unique<Task[]>(cfg.posters);
    PipelineProgress progress;
    stats.drained = false;
    launch(cfg.posters, [&](size_t rank, const auto &remaining) {
        auto &task = parts[rank];
        auto &part = task.stats;
        if (stats.trace) {
            part.trace = std::make_shared<BatchTrace>();
        }
        auto split = [&](size_t total) { return PipelineSplit::At(total, cfg.posters, rank); };
        const auto slice = split(chains);
        const auto start = slice.first * cfg.width;
        const auto length = std::min(pieces.size() - start, slice.count * cfg.width);
        QueueSlice source{ pieces.data() + start, length, cfg.rail, &progress.cancel };
        Plan local;
        local.jettyLimit = plan.jettyLimit;
        local.sqWrLimit = plan.sqWrLimit;
        const auto lanes = split(cfg.lanes);
        local.laneBase = (plan.laneBase + lanes.first) % plan.jettyLimit;
        local.lanes[cfg.rail] = lanes.count;
        const auto depth = plan.sqWrLimit ? lanes.Share(cfg.depth, cfg.lanes) : split(cfg.depth).count;
        local.widths[cfg.rail] = cfg.width;
        QueueWindow held;
        auto submit = [&](size_t rail, const Piece *data, size_t count, Submitted &out) {
            progress.Enter(part);
            auto rc = post(part, remaining, rail, data, count, out);
            progress.Leave(part, held, out);
            if (rc.IsError() && (!out.blockedCredits || out.count)) {
                progress.cancel.store(true, std::memory_order_relaxed);
            }
            return rc;
        };
        auto reap = [&](size_t rail, const Submitted &work, uint64_t &done) {
            auto rc = wait(part, remaining, rail, work, done);
            progress.Retire(held, work);
            if (rc.IsError()) {
                progress.cancel.store(true, std::memory_order_relaxed);
            }
            return rc;
        };
        task.result = Execute<Result>(local, part, submit, reap, cfg.width, depth,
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
    for (size_t i = 0; i < cfg.posters; ++i) {
        auto &task = parts[i];
        if (task.result.IsError() && result.IsOk()) {
            result = task.result;
        }
        MergePipeline(stats, task.stats);
        // Parallel tasks overlap. Report post/wait wall time from the last finisher, CPU from all tasks.
        if (task.done > last) {
            last = task.done;
            stats.postNs = task.stats.postNs;
            stats.waitNs = task.stats.waitNs;
        }
    }
    stats.rails = stats.wrs != 0;
    stats.railBytes[cfg.rail] = stats.bytes;
    return result;
}
}  // namespace datasystem::urma_read
#endif
