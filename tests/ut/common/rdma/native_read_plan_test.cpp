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

#include <gtest/gtest.h>
#include <future>
#include <sstream>
#include "datasystem/common/rdma/native_poll.h"
#include <thread>
#include <unordered_set>
#include "datasystem/common/rdma/native_read_plan.h"
#include "datasystem/common/rdma/native_read_scope.h"
#include "datasystem/common/rdma/native_read_pipeline.h"
#include "datasystem/common/rdma/native_read_wr.h"
#include "datasystem/common/rdma/native_write_policy.h"
#if __has_include(<ub/umdk/urma/urma_types.h>) && !defined(USE_URMA_MOCK)
#include <ub/umdk/urma/urma_types.h>
#endif
#include "datasystem/common/shared_memory/mmap/explicit_huge_page.h"

namespace datasystem::urma_read {
namespace {
struct Address {
    std::string hostname = "worker";
    std::string host() const { return hostname; }
    int port() const { return 1234; }
};

struct Remote {
    uint64_t base = 1000;
    uint64_t data = 32;
    Address peer;
    uint64_t seg_va() const { return base; }
    uint64_t seg_data_offset() const { return data; }
    const Address &request_address() const { return peer; }
    std::string client_id() const { return {}; }
};

struct Span {
    Remote remote;
    uint64_t offset;
    uint64_t length;
    std::string instanceId = "epoch";
};

struct Result {
    bool ok = true;
    bool IsOk() const { return ok; }
    bool IsError() const { return !ok; }
};

TEST(NativeReadPlan, CallerGroupsDoNotAliasWhileFreeAndReleaseOnAllReturns)
{
    Plan plan;
    plan.rails[0].resize(4096);
    plan.submitters = 4;
    plan.Schedule(4, 64, 16, 1, 0, 0, 3);
    EXPECT_FALSE(CallerWindow::Eligible(plan, 3, 8));
    EXPECT_FALSE(CallerWindow::Eligible(plan, 2, 4097));
    plan.ports = 2;
    EXPECT_FALSE(CallerWindow::Eligible(plan, 2, 8));
    plan.ports = 1;
    plan.sqRing = true;
    EXPECT_FALSE(CallerWindow::Eligible(plan, 2, 8));
    plan.sqRing = false;
    ASSERT_TRUE(CallerWindow::Eligible(plan, 2, 8));
    std::atomic<uint64_t> loads{ 0 };
    NativeReadStats a, b, c;
    auto other = plan;
    auto busy = plan;
    {
        CallerWindow first(loads, plan, 2, a);
        EXPECT_EQ(plan.laneBase, 2U);
        EXPECT_EQ(plan.submitters, 1U);
        EXPECT_EQ(a.callerSqShared, 0U);
        {
            CallerWindow second(loads, other, 2, b);
            EXPECT_EQ(other.laneBase, 0U);
            EXPECT_EQ(b.callerSqShared, 0U);
            CallerWindow third(loads, busy, 2, c);
            EXPECT_EQ(c.callerSqShared, 1U);
            EXPECT_EQ(c.callerSqLanes, 2U);
            EXPECT_EQ(loads.load(), 0x201U);
        }
        EXPECT_EQ(loads.load(), 0x100U);
    }
    EXPECT_EQ(loads.load(), 0U);
    loads.store(UINT64_MAX);
    NativeReadStats saturated;
    {
        CallerWindow full(loads, plan, 2, saturated);
        EXPECT_EQ(saturated.callerSqShared, 1U);
    }
    EXPECT_EQ(loads.load(), UINT64_MAX);
}

TEST(NativeReadPlan, ConcurrentCallerWindowsKeepPhysicalCreditRetryAndFailedPrefixSemantics)
{
    std::atomic<uint64_t> loads{ 0 };
    std::atomic<size_t> arrived{ 0 };
    std::array<std::future<size_t>, 4> windows;
    for (size_t rank = 0; rank < windows.size(); ++rank) {
        windows[rank] = std::async(std::launch::async, [&, rank]() {
            Plan plan;
            plan.rails[0].resize(4096);
            plan.submitters = 4;
            plan.Schedule(8, 64, 16, 1, 0, 0, 1);
            NativeReadStats stats;
            CallerWindow window(loads, plan, 2, stats);
            ++arrived;
            while (arrived.load() != windows.size()) {
                std::this_thread::yield();
            }
            EXPECT_EQ(stats.callerSqBatches, 1U);
            EXPECT_EQ(stats.callerSqShared, 0U);
            bool stalled = false;
            size_t accepted = 0;
            auto post = [&](size_t, const Piece *pieces, size_t n, Submitted &out) {
                EXPECT_EQ(pieces, plan.rails[0].data() + accepted);
                EXPECT_EQ(out.laneCount, 2U);
                EXPECT_TRUE(out.strictWindow);
                EXPECT_EQ(out.laneBase, plan.laneBase);
                EXPECT_EQ(out.lane, (accepted / 64) % 2);
                if (out.canDrain && !stalled) {
                    stalled = true;
                    out.blockedCredits = n;
                    return Result{ false };
                }
                out.jettyId = out.laneBase + out.lane;
                out.count = rank == 0 && accepted == 128 ? 7 : n;
                accepted += out.count;
                return Result{ out.count == n };
            };
            auto wait = [rank](size_t, const Submitted &out, uint64_t &completed) {
                if (rank == 1) {
                    return Result{ false };
                }
                completed += out.count;
                return Result{};
            };
            auto ready = [](const Submitted &) { return true; };
            auto rc = Execute<Result>(plan, stats, post, wait, 64, 4, true, +ready);
            EXPECT_EQ(rc.IsError(), rank < 2);
            EXPECT_EQ(stats.drained, rank != 1);
            EXPECT_EQ(stats.creditStalls, 1U);
            EXPECT_EQ(stats.wrs, accepted);
            EXPECT_EQ(stats.peakJetties, rank == 1 ? 1U : 2U);
            EXPECT_EQ(stats.wrs, rank == 0 ? 135U : rank == 1 ? 64U : 4096U);
            return plan.laneBase;
        });
    }
    std::unordered_set<size_t> lanes;
    for (auto &window : windows) {
        lanes.insert(window.get());
    }
    EXPECT_EQ(lanes.size(), windows.size());
    EXPECT_EQ(loads.load(), 0U);
}

TEST(NativeReadPlan, ScratchReusesCapacityOnlyAndCapsAllRailsTogether)
{
    using Vectors = std::array<std::vector<std::shared_ptr<int>>, 2>;
    using Cache = ReadVectorCache<std::shared_ptr<int>, 2>;
    constexpr size_t limit = 32 * sizeof(std::shared_ptr<int>);
    std::weak_ptr<int> weak;
    {
        Vectors v;
        Cache cache(v.data(), limit);
        v[0].reserve(8);
        v[0].emplace_back(std::make_shared<int>(37));
        weak = v[0][0];
        Vectors nested;
        Cache other(nested.data(), limit);
        ASSERT_TRUE(nested[0].empty());
        EXPECT_EQ(nested[0].capacity(), 0U);
        EXPECT_EQ(*v[0][0], 37);
    }
    EXPECT_TRUE(weak.expired());
    {
        Vectors v;
        Cache cache(v.data(), limit);
        ASSERT_TRUE(v[0].empty());
        EXPECT_GE(v[0].capacity(), 8U);
        v[1].reserve(28);
    }
    Vectors v;
    Cache cache(v.data(), limit);
    EXPECT_EQ(v[0].capacity() + v[1].capacity(), 0U);
}

TEST(NativeReadPlan, AutoFusionRequiresConsecutiveIdentityAndSamplesTheWholeBatch)
{
    struct Ref {
        const Remote &remote;
        const std::string &instanceId;
    };
    const Remote a, b;
    const std::string epoch = "epoch";
    const std::string copy = epoch;
    std::vector<Ref> spans;
    EXPECT_FALSE(PreferFusedPlan(spans));
    spans.push_back({ a, epoch });
    EXPECT_FALSE(PreferFusedPlan(spans));
    spans.push_back({ a, copy });
    spans.push_back({ b, copy });
    EXPECT_FALSE(PreferFusedPlan(spans));
    spans.push_back({ b, copy });
    EXPECT_TRUE(PreferFusedPlan(spans));  // 1 of 3
    spans.push_back({ a, epoch });
    EXPECT_FALSE(PreferFusedPlan(spans));  // 1 of 4
    for (const auto dense : { false, true }) {
        spans.clear();
        for (size_t i = 0; i < 5120; ++i) {
            const bool repeat = dense || i < 64 || i >= 5056;
            spans.push_back({ repeat || i % 2 ? a : b, epoch });
        }
        EXPECT_EQ(PreferFusedPlan(spans), dense);
    }
}

TEST(NativeReadPlan, AutoFusionCannotBypassUnsampledRangeValidation)
{
    struct Ref {
        const Remote &remote;
        uint64_t offset;
        uint64_t length;
        const std::string &instanceId;
    };
    const Remote source;
    const std::string epoch = "epoch";
    std::vector<Ref> spans(1024, Ref{ source, 0, 584, epoch });
    spans[29].offset = UINT64_MAX;
    ASSERT_TRUE(PreferFusedPlan(spans));
    Plan plan;
    EXPECT_FALSE(Build(spans, 100, 1024 * 584, 4096, 1, 0, plan, 0, 0, false, false, PreferFusedPlan(spans)));
}

TEST(NativeReadPlan, FusedRowsMatchGenericPlanAcrossRailBoundaries)
{
    for (size_t n : { 1u, 7u, 23u, 64u, 257u, 8192u }) {
        std::vector<Span> spans;
        for (size_t i = 0; i < n; ++i) {
            Remote remote;
            remote.base += (i / 11) % 3 * 1024 * 1024;
            spans.push_back({ remote, (i * 584 + (i / 5) * 16) % 65536, 584 });
        }
        for (size_t ports = 1; ports <= MAX_PACKED_RAILS; ++ports) {
            for (bool align : { false, true }) {
                for (size_t pressure : { 0u, 2u }) {
                    Plan generic, packed;
                    const auto start = ports - 1;
                    const auto bytes = n * 584;
                    ASSERT_TRUE(Build(spans, 8000, bytes, 2048, ports, start, generic, 4096, pressure, false, align));
                    ASSERT_TRUE(Build(spans, 8000, bytes, 2048, ports, start, packed, 4096, pressure, false, align, true));
                    EXPECT_EQ(packed.fusedChecks, align || n % generic.fanout == 0 ? n : 0);
                    EXPECT_EQ(packed.longest, generic.longest);
                    EXPECT_EQ(packed.multipleSegments, generic.multipleSegments);
                    EXPECT_EQ(packed.activeReads, generic.activeReads);
                    EXPECT_EQ(packed.ports, generic.ports);
                    EXPECT_EQ(packed.fanout, generic.fanout);
                    for (size_t r = 0; r < ports; ++r) {
                        ASSERT_EQ(packed.rails[r].size(), generic.rails[r].size());
                        for (size_t i = 0; i < generic.rails[r].size(); ++i) {
                            const auto &a = packed.rails[r][i];
                            const auto &b = generic.rails[r][i];
                            ASSERT_EQ(a.source, b.source);
                            ASSERT_EQ(a.destination, b.destination);
                            ASSERT_EQ(a.size, b.size);
                            ASSERT_EQ(a.segment, b.segment);
                        }
                    }
                }
            }
        }
    }
}

TEST(NativeReadPlan, FusedRowsValidateGrantIdentityAndEveryOffset)
{
    struct Ref {
        const Remote &remote;
        uint64_t offset;
        uint64_t length;
        const std::string &instanceId;
    };
    Remote source, next;
    const std::string peer = "peer";
    const std::string stale = "stale";
    next.base += 1000;
    std::vector<Ref> spans{ { source, 0, 8, peer }, { source, 8, 8, peer }, { source, 24, 8, peer },
                            { next, 0, 8, peer } };
    auto build = [&](Plan &plan) { return Build(spans, 100, 32, 128, 2, 1, plan, 1, 0, false, true, true); };
    Plan plan;
    ASSERT_TRUE(build(plan));
    EXPECT_EQ(plan.fusedChecks, 2u);
    EXPECT_TRUE(plan.multipleSegments);
    EXPECT_EQ(plan.rails[1].size(), 1u);
    EXPECT_EQ(plan.rails[0].size(), 2u);
    spans[1].offset = UINT64_MAX;
    Plan overflow;
    EXPECT_FALSE(build(overflow));
    spans[1].offset = UINT64_MAX - source.base - source.data - 7;
    Plan overrun;
    EXPECT_FALSE(build(overrun));
    spans[1].offset = 8;
    next.peer.hostname = "other";
    Plan wrongPeer;
    EXPECT_FALSE(build(wrongPeer));
    spans.pop_back();
    spans.push_back({ source, 0, 8, stale });
    Plan wrongEpoch;
    EXPECT_FALSE(build(wrongEpoch));
}

TEST(NativeReadPlan, FusedRowsFallbackPreservesSplitRangesAndC4Scatter)
{
    std::vector<Span> spans{ { {}, 0, 8 }, { {}, 8, 4 }, { {}, 20, 12 } };
    Plan mixed;
    ASSERT_TRUE(Build(spans, 100, 24, 64, 1, 0, mixed, 0, 0, false, true, true));
    ASSERT_EQ(mixed.fusedChecks, 0u);
    ASSERT_EQ(mixed.rails[0].size(), 2u);
    EXPECT_EQ(mixed.rails[0][0].size, 12u);
    EXPECT_EQ(mixed.rails[0][1].destination, 112u);
    std::vector<Span> pair{ { {}, 0, 584 }, { {}, 584, 584 } };
    Plan split, spare, scatter;
    ASSERT_TRUE(Build(pair, 100, 1168, 256, 1, 0, split, 0, 0, false, true, true));
    EXPECT_EQ(split.fusedChecks, 0u);
    EXPECT_EQ(split.PieceCount(), 5u);
    ASSERT_TRUE(Build(pair, 100, 1200, 2048, 1, 0, spare, 0, 0, false, true, true));
    EXPECT_EQ(spare.fusedChecks, 0u);
    ASSERT_TRUE(Build(pair, 100, 1168, 2048, 2, 1, scatter, 0, 0, true, true, true));
    EXPECT_EQ(scatter.fusedChecks, 0u);
    EXPECT_EQ(scatter.rails[1].at(0).scaleDelta, 576u);
}

TEST(NativeReadPlan, SqPolicyRejectsMalformedValuesAndCapsChainBeforeAdmission)
{
    QueuePolicy policy;
    ASSERT_TRUE(policy.Parse(nullptr, nullptr));
    EXPECT_EQ(policy.Chain(128), 128u);
    EXPECT_FALSE(policy.Parse("128x", nullptr));
    EXPECT_FALSE(policy.Parse("65537", nullptr));
    EXPECT_FALSE(policy.Parse(nullptr, "-1"));
    EXPECT_FALSE(policy.Parse("128", "65537"));
    ASSERT_TRUE(policy.Parse("7", "512"));
    EXPECT_EQ(policy.Chain(128), 7u);
    EXPECT_EQ(policy.Chain(4), 4u);
    Plan plan;
    plan.rails[0].resize(256);
    plan.submitters = 2;
    plan.postBurst = 2;
    plan.parallelRails = true;
    plan.Schedule(4, policy.Chain(128), 16, 1, 0, 0, 0);
    ASSERT_TRUE(policy.Apply(plan));
    EXPECT_EQ(plan.submitters, 1u);
    EXPECT_EQ(plan.postBurst, 1u);
    EXPECT_FALSE(plan.parallelRails);
    EXPECT_EQ(plan.lanes[0], 4u);
    EXPECT_EQ(PipelineConfig::Select(plan, 16).posters, 1u);
    size_t calls = 0;
    auto post = [&](size_t, const Piece *, size_t count, Submitted &out) {
        EXPECT_LE(count, 7u);
        out.count = count;
        out.jettyId = out.lane;
        ++calls;
        return Result{};
    };
    auto wait = [](size_t, const Submitted &out, uint64_t &done) {
        done += out.count;
        return Result{};
    };
    NativeReadStats stats;
    EXPECT_TRUE(Execute<Result>(plan, stats, post, wait, policy.Chain(128), 16).IsOk());
    EXPECT_TRUE(stats.drained);
    EXPECT_EQ(calls, 37u);
    EXPECT_EQ(stats.completed, 256u);
    EXPECT_LE(stats.peakOutstandingWrs, 28u);
    EXPECT_LE(stats.peakSqWrs, 7u);
}

TEST(NativeReadPlan, SerialThresholdTestsCompactedPiecesAndDoesNotDisableMultiQueue)
{
    for (size_t rows : { 255, 256, 257 }) {
        Plan plan;
        plan.rails[0].resize(rows);
        plan.submitters = 2;
        plan.Schedule(4, 32, 16, 1, 0, 0, 0);
        QueuePolicy policy{ 0, 256 };
        EXPECT_EQ(policy.Apply(plan), rows <= 256);
        EXPECT_EQ(plan.submitters, rows <= 256 ? 1u : 2u);
        EXPECT_EQ(plan.lanes[0], 4u);
        EXPECT_EQ(PipelineConfig::Select(plan, 16).posters, plan.submitters);
    }
}

TEST(NativeReadPlan, LocalityCountsRunsNotDistinctPagesAndRestartsOnEachRail)
{
    Plan plan;
    plan.rails[0] = { { 1, 4090, 64, 6 }, { 1, 4090, 70, 7 }, { 1, 4096, 77, 16 },
                      { 1, 1, 93, 1 }, { 1, 65536, 94, 8193 } };
    plan.rails[2] = { { 1, 65536, 8287, 1 } };
    SourceLocality counts;
    counts.Observe(plan);
    std::ostringstream out;
    out << counts;
    EXPECT_EQ(out.str(), " runs4k=7 split4k=2 runs64k=3 split64k=0 runs2m=2 split2m=0"
                         " runs512m=2 split512m=0 runs1g=2 split1g=0");
}

TEST(NativeReadPlan, LocalityCountsMergedAndCrossingLargePieces)
{
    Plan plan;
    const auto gib = uint64_t{ 1 } << 30;
    plan.rails[1] = { { 1, gib - 576, 1, 584 }, { 1, gib + 8, 585, 584 },
                      { 1, UINT64_MAX - 584, 1169, 584 } };
    SourceLocality counts;
    counts.Observe(plan);
    for (const auto &p : counts.pages) {
        EXPECT_EQ(p.runs, 3u);
        EXPECT_EQ(p.split, 1u);
    }
}

TEST(NativeReadPlan, ObserveAbsoluteSourceRowAlignmentAcrossRails)
{
    Plan plan;
    for (uint64_t source : { 65536u, 65536u + 640u, 65536u + 584u, 65536u - 584u, 65536u - 583u }) {
        plan.rails[0].push_back({ 4096, source, 64, 584 });
    }
    plan.rails[2].push_back({ 65536, 131072, 7, 584 });
    plan.rails[2].push_back({ 65536, 131072, 7, 1168 });
    RowAlignment alignment;
    alignment.Observe(plan);
    EXPECT_EQ(alignment.rows, 6u);
    EXPECT_EQ(alignment.aligned64, 3u);
    EXPECT_EQ(alignment.aligned1024, 2u);
    EXPECT_EQ(alignment.cross64k, 1u);
}

TEST(NativeReadPlan, PerSqLimitChecksTheActualJettyAndLeavesPackedWriteAdmissionAlone)
{
    ReadCredits a, b;
    auto pool = std::make_shared<ReadCredits::Pool>(192);
    a.Configure(160, pool);
    b.Configure(160, pool);
    ReadCredits::Queues queues{ &a, &b };
    auto take = [&](size_t count, uint64_t &epoch, uint32_t &high) {
        return ReadCredits::TryTakeLeast(queues, 2, { 0, 2, 0, false, 64 }, count, epoch, &high);
    };
    uint64_t epoch = 0;
    uint32_t high = 0;
    ASSERT_EQ(take(64, epoch, high), 0u);
    EXPECT_EQ(high, 64u);
    ASSERT_EQ(take(64, epoch, high), 1u);
    ASSERT_EQ(take(1, epoch, high), 0u);
    EXPECT_NE(epoch, 0u);
    EXPECT_FALSE(a.WaitForRetry(1, 1, epoch, 64));
    EXPECT_FALSE(a.TryTake(1, 64));
    ASSERT_TRUE(a.TryTake(40));
    EXPECT_FALSE(a.TryTake(1, 64));
    EXPECT_FALSE(a.WaitForRetry(1, 1, epoch, 64));
    b.Release(8);
    EXPECT_TRUE(a.WaitForRetry(1, 50, epoch, 64));
    EXPECT_EQ(take(8, epoch, high), 1u);
    EXPECT_EQ(high, 64u);
    EXPECT_EQ(epoch, 0u);
    EXPECT_EQ(take(65, epoch, high), 2u);
    EXPECT_EQ(epoch, 0u);
    EXPECT_FALSE(a.WaitForRetry(65, 1000, 0, 64));
    a.Release(104);
    b.Release(64);
    EXPECT_EQ(pool->used, 0u);
}

TEST(NativeReadPlan, UnevenQueuePartitionsUseTheWholeBoundedDepth)
{
    for (size_t lanes = 2; lanes <= MAX_READ_JETTIES; ++lanes) {
        for (size_t posters = 2; posters <= lanes; ++posters) {
            for (size_t depth = lanes; depth <= lanes * 3; ++depth) {
                size_t total = 0;
                for (size_t i = 0; i < posters; ++i) {
                    auto window = PipelineSplit::At(lanes, posters, i);
                    const auto share = window.Share(depth, lanes);
                    ASSERT_GE(share, window.count);
                    ASSERT_LE(share, 3 * window.count);
                    total += share;
                }
                ASSERT_EQ(total, depth);
            }
        }
    }
}

TEST(NativeReadPlan, PerSqLimitAccountsForActiveLanesAndIndependentRefill)
{
    Plan plan;
    plan.submitters = 2;
    plan.rails[0].resize(8192);
    plan.Schedule(8, 128, 64, 2, 0, 0, 1);
    QueuePolicy policy{ 256, 512 };
    EXPECT_FALSE(policy.Apply(plan));
    EXPECT_EQ(plan.lanes[0], 4u);
    EXPECT_EQ(plan.RailDepth(0, 64), 8u);
    auto cfg = PipelineConfig::Select(plan, 64);
    EXPECT_EQ(cfg.depth, 8u);
    EXPECT_EQ(cfg.posters, 2u);
    ReadCredits credits[8];
    std::atomic<size_t> busy{ 0 };
    auto launch = [](size_t n, auto task) {
        ASSERT_EQ(n, 2u);
        auto first = std::async(std::launch::async, [&] { task(0, 0); });
        task(1, 1);
        first.get();
    };
    auto post = [&](NativeReadStats &part, int, size_t, const Piece *, size_t size, Submitted &out) {
        EXPECT_EQ(out.sqWrLimit, 256u);
        out.jettyId = (out.laneBase + out.lane) % 8;
        if (!credits[out.jettyId].TryTake(size, out.sqWrLimit, &out.sqGranted)) {
            out.blockedCredits = size;
            return Result{ false };
        }
        EXPECT_LE(busy.fetch_add(size) + size, 1024u);
        ++part.posts;
        out.count = size;
        return Result{};
    };
    auto wait = [&](NativeReadStats &, int, size_t, const Submitted &out, uint64_t &done) {
        credits[out.jettyId].Release(out.count);
        busy.fetch_sub(out.count);
        done += out.count;
        return Result{};
    };
    for (auto &q : credits) {
        q.Configure(768, std::make_shared<ReadCredits::Pool>(768));
    }
    NativeReadStats stats;
    EXPECT_TRUE(RunPipelines<Result>(plan, cfg, stats, launch, post, wait, nullptr).IsOk());
    EXPECT_EQ(stats.peakSqWrs, 256u);
    EXPECT_LE(stats.peakOutstandingWrs, 1024u);
    EXPECT_EQ(stats.completed, 8192u);
    EXPECT_EQ(stats.posts, 64u);
    EXPECT_EQ(stats.creditStalls, 0u);
    EXPECT_EQ(busy.load(), 0u);
}

TEST(NativeReadPlan, RailPipelineUsesPhysicalOrderAcrossRotatingStripes)
{
    constexpr size_t count = 8195;
    std::vector<Span> spans;
    for (size_t i = 0; i < count; ++i) {
        spans.push_back({ {}, 640 * i, 584 });
    }
    for (size_t start : { 0u, 1u, 2u, 3u }) {
        Plan plan;
        ASSERT_TRUE(Build(spans, 32, count * 584, UINT32_MAX, 4, start, plan, STRIPE_THRESHOLD, 0, false, true));
        plan.parallelRails = true;
        plan.submitters = 8;
        const auto depth = plan.BoundedDepth(128, 16, 4096);
        ASSERT_EQ(depth, 8u);
        plan.Schedule(2, 128, depth, 1, 0, 0, 1);
        EXPECT_FALSE((QueuePolicy{ 256, 0 }.Apply(plan)));
        auto cfg = PipelineConfig::Select(plan, depth);
        EXPECT_EQ(cfg.posters, 8u);
        EXPECT_EQ(cfg.rails, 4u);
        EXPECT_EQ(cfg.Routes(), "0,1,2,3,0,1,2,3");
        EXPECT_EQ(cfg.windows[start].posters, 2u);
        EXPECT_EQ(plan.rails[start].size(), 2049u);
        EXPECT_EQ(cfg.depth, 4u);
        EXPECT_EQ(cfg.windows[start].depth, 4u);
        EXPECT_EQ(PipelineConfig::Select(plan, depth, count + 1).posters, 0u);
        plan.submitters = 4;
        EXPECT_EQ(PipelineConfig::Select(plan, depth).Routes(), "0,1,2,3");
        plan.submitters = 3;
        EXPECT_EQ(PipelineConfig::Select(plan, depth).posters, 0u);
        plan.submitters = 8;
        plan.parallelRails = false;
        EXPECT_EQ(PipelineConfig::Select(plan, depth).posters, 0u);
    }
}

TEST(NativeReadPlan, RailProgressKeepsPerRailJettyPeaksAndFullBatchChainCount)
{
    PipelineProgress progress;
    std::array<QueueWindow, MAX_PACKED_RAILS> held{};
    NativeReadStats record;
    Submitted work;
    work.count = MAX_CHAIN;
    for (size_t r = 0; r < MAX_PACKED_RAILS; ++r) {
        for (size_t i = 0; i < MAX_PIPELINE; ++i) {
            progress.Enter(record);
            work.jettyId = i % MAX_READ_JETTIES;
            progress.Leave(record, held[r], work, r);
        }
    }
    EXPECT_EQ(record.peakJetties, MAX_READ_JETTIES);
    EXPECT_EQ(record.peakChains, MAX_PIPELINE * MAX_PACKED_RAILS);
    EXPECT_EQ(record.peakOutstandingWrs, MAX_PIPELINE * MAX_PACKED_RAILS * MAX_CHAIN);
    EXPECT_EQ(record.peakPosters, 1u);
    for (size_t r = 0; r < MAX_PACKED_RAILS; ++r) {
        for (size_t i = 0; i < MAX_PIPELINE; ++i) {
            work.jettyId = i % MAX_READ_JETTIES;
            progress.Retire(held[r], work, r);
        }
    }
    NativeReadStats next;
    progress.Enter(next);
    progress.Leave(next, held[0], work, 0);
    EXPECT_EQ(next.peakJetties, 1u);
    EXPECT_EQ(next.peakChains, 1u);
    EXPECT_EQ(next.peakOutstandingWrs, MAX_CHAIN);
    progress.Retire(held[0], work, 0);
}

TEST(NativeReadPlan, IndependentPostersReapOnlyReadyChainsInBursts)
{
    Plan plan;
    plan.parallelRails = true;
    plan.submitters = plan.fanout = plan.ports = 2;
    for (size_t r = 0; r < 2; ++r) {
        plan.rails[r].resize(513);
    }
    plan.reapBurst = 4;
    plan.Schedule(4, 32, 4, 1, 0, 0, 0);
    const auto cfg = PipelineConfig::Select(plan, 4);
    ASSERT_EQ(cfg.Routes(), "0,1");
    for (bool allReady : { false, true }) {
        NativeReadStats stats;
        auto launch = [](size_t n, auto task) {
            for (size_t i = 0; i < n; ++i) {
                task(i, i);
            }
        };
        auto post = [&](NativeReadStats &part, size_t rank, size_t rail, const Piece *, size_t size, Submitted &out) {
            EXPECT_EQ(rank, rail);
            out.jettyId = 0;
            out.firstId = ++part.posts;
            out.count = size;
            out.bytes = 584 * size;
            return Result{};
        };
        auto wait = [](NativeReadStats &, size_t, size_t, const Submitted &out, uint64_t &done) {
            done += out.count;
            return Result{};
        };
        auto ready = allReady ? +[](const Submitted &) { return true; } : +[](const Submitted &) { return false; };
        EXPECT_TRUE(RunPipelines<Result>(plan, cfg, stats, launch, post, wait, ready).IsOk());
        EXPECT_EQ(stats.burstBatches, 1U);
        EXPECT_EQ(stats.burstReaps > 0, allReady);
        EXPECT_EQ(stats.wrs, 1026U);
        EXPECT_EQ(stats.completed, stats.wrs);
        EXPECT_TRUE(stats.drained);
    }
}

TEST(NativeReadPlan, RailPipelineCanRefillWhileAnotherRailWaitsAndCancelsOnError)
{
    Plan plan;
    plan.parallelRails = true;
    plan.submitters = plan.fanout = plan.ports = 2;
    for (size_t r = 0; r < 2; ++r) {
        plan.rails[r].resize(513);
    }
    plan.Schedule(1, 32, 4, 1, 0, 0, 0);
    const auto cfg = PipelineConfig::Select(plan, 4);
    ASSERT_EQ(cfg.Routes(), "0,1");
    for (bool failWait : { false, true }) {
        NativeReadStats stats;
        std::promise<void> slowPending, advanced;
        auto slow = slowPending.get_future();
        auto fast = advanced.get_future();
        auto launch = [](size_t n, auto task) {
            ASSERT_EQ(n, 2u);
            auto first = std::async(std::launch::async, [&] { task(0, 0); });
            task(1, 1);
            first.get();
        };
        auto post = [&](NativeReadStats &part, size_t rank, size_t rail, const Piece *, size_t size, Submitted &out) {
            EXPECT_EQ(rank, rail);
            EXPECT_EQ(out.laneCount, 1u);
            if (rank == 1 && !part.posts) {
                EXPECT_EQ(slow.wait_for(std::chrono::seconds(2)), std::future_status::ready);
            }
            out.jettyId = 0;
            out.firstId = ++part.posts;
            out.count = size;
            out.bytes = 584 * size;
            return Result{};
        };
        auto wait = [&](NativeReadStats &, size_t, size_t rail, const Submitted &out, uint64_t &done) {
            if (rail == 0 && out.firstId == 1) {
                slowPending.set_value();
                EXPECT_EQ(fast.wait_for(std::chrono::seconds(2)), std::future_status::ready);
                if (failWait) {
                    return Result{ false };
                }
            }
            if (rail == 1 && out.firstId == 8) {
                advanced.set_value();
            }
            done += out.count;
            return Result{};
        };
        EXPECT_EQ(RunPipelines<Result>(plan, cfg, stats, launch, post, wait, nullptr).IsError(), failWait);
        EXPECT_EQ(stats.drained, !failWait);
        EXPECT_EQ(stats.rails, 2u);
        EXPECT_EQ(stats.wrs, stats.completed + (failWait ? 32u : 0u));
        EXPECT_EQ(stats.bytes, stats.railBytes[0] + stats.railBytes[1]);
        EXPECT_EQ(stats.peakJetties, 1u);
        EXPECT_LE(stats.peakChains, 8u);
        if (failWait) {
            EXPECT_LE(stats.railBytes[0], 4 * 32 * 584u);
        } else {
            EXPECT_EQ(stats.railBytes[0], 513 * 584u);
            EXPECT_EQ(stats.railBytes[1], 513 * 584u);
        }
    }
}

TEST(NativeReadPlan, SqPipelineUsesImmutablePartitionsAndIndependentRefill)
{
    constexpr size_t count = 4097;
    Plan plan;
    plan.submitters = 2;
    auto &rows = plan.rails[2];
    for (size_t i = 0; i < count; ++i) {
        rows.push_back({ 64, 64 + i * 1024, 128 + i * 584, 584 });
    }
    plan.Schedule(4, 128, 16, 1, 0, 0, 3);
    const auto cfg = PipelineConfig::Select(plan, 16);
    EXPECT_EQ(PipelineConfig::Select(plan, 16, count + 1).posters, 0u);
    EXPECT_EQ(PipelineConfig::Select(plan, 16, count).posters, 2u);
    ASSERT_EQ(cfg.posters, 2u);
    ASSERT_EQ(cfg.rail, 2u);
    NativeReadStats stats;
    stats.trace = std::make_shared<BatchTrace>();
    std::promise<void> otherStarted, independent;
    auto begin = otherStarted.get_future();
    auto advanced = independent.get_future();
    std::vector<uint8_t> coverage(rows.size(), 0);
    auto launch = [](size_t n, auto task) {
        ASSERT_EQ(n, 2u);
        auto first = std::async(std::launch::async, [&] { task(0, 0); });
        task(1, 1);
        first.get();
    };
    auto post = [&](NativeReadStats &part, int rank, size_t rail, const Piece *data, size_t size, Submitted &out) {
        EXPECT_EQ(rail, 2u);
        EXPECT_TRUE(out.strictWindow);
        EXPECT_EQ(out.laneCount, 2u);
        EXPECT_EQ(out.laneBase, rank ? 1u : 3u);
        EXPECT_LT(out.lane, 2u);
        const size_t start = data - rows.data();
        EXPECT_EQ(rank, start >= 17 * 128 ? 1 : 0);
        if (rank && !part.posts) {
            otherStarted.set_value();
            EXPECT_EQ(advanced.wait_for(std::chrono::seconds(2)), std::future_status::ready);
        } else if (!rank && !part.posts) {
            EXPECT_EQ(begin.wait_for(std::chrono::seconds(2)), std::future_status::ready);
        }
        if (!rank && part.posts == 8) {
            independent.set_value();
        }
        for (size_t i = 0; i < size; ++i) {
            ++coverage.at(start + i);
        }
        out.jettyId = (out.laneBase + out.lane) % 4;
        out.count = size;
        out.bytes = size * 584;
        out.dstSges = size;
        ++part.posts;
        ++part.trace->chains;
        return Result{};
    };
    auto wait = [](NativeReadStats &, int, size_t, const Submitted &out, uint64_t &done) {
        done += out.count;
        return Result{};
    };
    auto ready = [](const Submitted &out) { return out.jettyId % 2 == 0; };
    ASSERT_TRUE(RunPipelines<Result>(plan, cfg, stats, launch, post, wait, +ready).IsOk());
    EXPECT_TRUE(stats.drained);
    EXPECT_EQ(stats.wrs, count);
    EXPECT_EQ(stats.completed, count);
    EXPECT_EQ(stats.bytes, count * 584);
    EXPECT_EQ(stats.railBytes[2], stats.bytes);
    EXPECT_EQ(stats.rails, 1u);
    EXPECT_EQ(stats.posts, 33u);
    EXPECT_EQ(stats.parallelPosts, stats.posts);
    EXPECT_EQ(stats.trace->chains, stats.posts);
    EXPECT_EQ(stats.peakPosters, 2u);
    EXPECT_GT(stats.readyReaps, 0u);
    EXPECT_LE(stats.peakChains, 16u);
    EXPECT_LE(stats.peakOutstandingWrs, 2048u);
    EXPECT_TRUE(std::all_of(coverage.begin(), coverage.end(), [](auto n) { return n == 1; }));
}

TEST(NativeReadPlan, RailPullKeepsPrivateFirstWindowsAndCoversSkewedTailOnce)
{
    for (auto chunk : { 1U, 4U, 64U }) {
        Plan plan;
        plan.sqRing = true;
        plan.ringPull = chunk;
        plan.fanout = plan.ports = 2;
        plan.parallelRails = true;
        plan.submitters = 4;
        plan.rails[0].resize(1031);
        plan.rails[1].resize(24);
        plan.Schedule(2, 8, 4, 1, 0, 0, 0);
        const auto cfg = PipelineConfig::Select(plan, 4);
        ASSERT_EQ(cfg.posters, 4U);
        std::array<std::vector<int>, 2> sent;
        sent[0].resize(plan.rails[0].size());
        sent[1].resize(plan.rails[1].size());
        std::array<size_t, 4> received{};
        size_t inflight = 0;
        bool stalled = false;
        auto launch = [](size_t n, auto work) {
            for (size_t i = 0; i < n; ++i) {
                work(i, i);
            }
        };
        auto post = [&](NativeReadStats &part, size_t rank, size_t rail, const Piece *data, size_t n, Submitted &out) {
            EXPECT_EQ(rail, rank % 2);
            EXPECT_TRUE(out.strictWindow);
            EXPECT_EQ(out.laneBase, rank / 2);
            EXPECT_EQ(out.laneCount, 1U);
            if (!rank && !stalled && part.posts == 2) {
                stalled = true;
                out.blockedCredits = n;
                return Result{ false };
            }
            for (size_t i = 0; i < n; ++i) {
                ++sent[rail].at(data - plan.rails[rail].data() + i);
            }
            received[rank] += n;
            out.jettyId = out.laneBase;
            out.count = n;
            ++part.posts;
            ++inflight;
            EXPECT_LE(inflight, 2U);
            return Result{};
        };
        auto wait = [&](NativeReadStats &, size_t, size_t, const Submitted &out, uint64_t &done) {
            --inflight;
            done += out.count;
            return Result{};
        };
        NativeReadStats stats;
        EXPECT_TRUE(RunPipelines<Result>(plan, cfg, stats, launch, post, wait, nullptr).IsOk());
        EXPECT_TRUE(stalled);
        EXPECT_TRUE(stats.drained);
        EXPECT_EQ(stats.completed, plan.PieceCount());
        EXPECT_EQ(stats.sqRingPullPieces, 1031U - 32);
        EXPECT_EQ(stats.sqRingPulls, (stats.sqRingPullPieces + chunk * 8 - 1) / (chunk * 8));
        EXPECT_EQ(received[2], 16U);
        EXPECT_EQ(received[0], 1031U - 16);
        EXPECT_EQ(received[1] + received[3], 24U);
        EXPECT_EQ(inflight, 0U);
        for (const auto &rail : sent) {
            EXPECT_TRUE(std::all_of(rail.begin(), rail.end(), [](int count) { return count == 1; }));
        }
    }
}

TEST(NativeReadPlan, IndependentRingRefillsBeforeBurstReapAndRetriesOnlyEmptyStalls)
{
    Plan plan;
    plan.submitters = 2;
    plan.reapBurst = 8;
    plan.sqRing = true;
    auto &rows = plan.rails[0];
    rows.resize(379);
    plan.Schedule(4, 32, 4, 1, 0, 0, 3);
    const auto cfg = PipelineConfig::Select(plan, 4);
    ASSERT_EQ(cfg.posters, 2U);
    NativeReadStats stats;
    auto launch = [](size_t n, auto work) {
        for (size_t i = 0; i < n; ++i) {
            work(i, i);
        }
    };
    size_t stalls = 0, held = 0;
    std::vector<unsigned> sent(rows.size());
    auto post = [&](NativeReadStats &part, size_t rank, size_t rail, const Piece *data, size_t n, Submitted &out) {
        EXPECT_EQ(rail, 0U);
        EXPECT_TRUE(out.strictWindow);
        EXPECT_EQ(out.laneCount, 2U);
        if (!rank && stalls < 2 && stalls == part.posts) {
            EXPECT_EQ(out.canDrain, stalls != 0);
            ++stalls;
            out.blockedCredits = n;
            return Result{ false };
        }
        EXPECT_LT(held, 2U);
        if (part.posts > 2) {
            EXPECT_EQ(held, 1U);
        }
        ++held;
        out.jettyId = (out.laneBase + out.lane) % 4;
        out.firstId = ++part.posts;
        out.count = n;
        for (size_t i = 0; i < n; ++i) {
            ++sent.at(data - rows.data() + i);
        }
        return Result{};
    };
    auto wait = [&](NativeReadStats &, size_t, size_t, const Submitted &out, uint64_t &done) {
        EXPECT_GT(held, 0U);
        --held;
        done += out.count;
        return Result{};
    };
    auto ready = [](const Submitted &out) { return out.firstId % 2 == 0; };
    EXPECT_TRUE(RunPipelines<Result>(plan, cfg, stats, launch, post, wait, +ready).IsOk());
    EXPECT_TRUE(stats.drained);
    EXPECT_EQ(stats.completed, rows.size());
    EXPECT_EQ(stats.creditStalls, 2U);
    EXPECT_EQ(stats.sqRingBatches, 1U);
    EXPECT_EQ(stats.sqRingPosts, 12U);
    EXPECT_EQ(stats.sqRingPosts, stats.posts);
    EXPECT_EQ(stats.sqRingRefills, 8U);
    EXPECT_GT(stats.readyReaps, 0U);
    EXPECT_EQ(stats.burstReaps, 0U);
    EXPECT_EQ(held, 0U);
    EXPECT_TRUE(std::all_of(sent.begin(), sent.end(), [](unsigned n) { return n == 1; }));
}

TEST(NativeReadPlan, FlightBoundsUseObservedCompletionsInsteadOfReapAndHandleEarlyCqe)
{
    QueueCapture capture;
    ChainTrace a(3, true), b(4, true);
    a.postBegin = 100;
    a.postEnd = 130;
    a.CompleteMask(3, { 105, 111 });
    a.CompleteMask(3, { 112, 122 });
    a.Complete(2, { 148, 150 });
    b.postBegin = 105;
    b.postEnd = 135;
    b.Complete(1, { 137, 145 });
    b.Complete(3, { 137, 145 });
    b.CompleteMask(5, { 149, 155 });
    EXPECT_EQ(b.groups.size(), 2U);
    capture.Record(b, 190, 1, 9, 4);
    capture.Record(a, 170, 1, 9, 3);
    size_t seen = 0;
    capture.Summarize([&](auto, auto, const auto &q, auto, auto) {
        ++seen;
        ASSERT_TRUE(q.flight.valid);
        EXPECT_EQ(q.window, 90U);
        EXPECT_EQ(q.flight.lo.peak, 5U);
        EXPECT_EQ(q.flight.hi.peak, 7U);
        EXPECT_EQ(q.flight.lo.busy, 25U);
        EXPECT_EQ(q.flight.hi.busy, 55U);
        EXPECT_EQ(q.low, 80U);
        EXPECT_EQ(q.high, 252U);
    });
    EXPECT_EQ(seen, 1U);
    capture.samples[0].groups.clear();
    capture.Summarize([](auto, auto, const auto &q, auto, auto) { EXPECT_FALSE(q.flight.valid); });
}

TEST(NativeReadPlan, BoundedWriteFragmentsCannotExceedNativeCapsOrOverfillThePostingLoop)
{
    using urma_write::Policy;
    constexpr uint64_t mib = 1024 * 1024;
    constexpr uint64_t bytes = 2392064;
    EXPECT_EQ(Policy(nullptr, nullptr, nullptr).Limit(4 * mib, bytes), 4 * mib);
    EXPECT_EQ(Policy("1024", "1", "1").Limit(4 * mib, bytes), mib);
    EXPECT_EQ(Policy("2048", "0", "0").Limit(mib, bytes), mib);
    EXPECT_EQ(Policy("256", "1", "1").Limit(mib, bytes), mib / 4);
    EXPECT_EQ(Policy("255", "1", "1").Limit(mib, bytes), 0U);
    EXPECT_EQ(Policy("256", "1", "1").Limit(mib, 33 * mib), 0U);
    EXPECT_EQ(Policy("256", "1", "1").Limit(0, bytes), 0U);
    EXPECT_EQ(Policy("1024", "1", "2").Limit(4 * mib, bytes), 0U);
}

TEST(NativeReadPlan, WriteAuditChecksBothEndsOfRegisteredRangeWithoutWrapping)
{
    using urma_write::RegisteredRange;
    EXPECT_TRUE(RegisteredRange(1024, 256, 1152, 128));
    EXPECT_FALSE(RegisteredRange(1024, 256, 1152, 129));
    EXPECT_FALSE(RegisteredRange(1024, 256, 1023, 128));
    EXPECT_FALSE(RegisteredRange(1024, 256, 1152, UINT64_MAX));
    EXPECT_FALSE(RegisteredRange(UINT64_MAX - 31, 32, UINT64_MAX - 31, 1));
}

TEST(NativeReadPlan, IsolatedCompletionQueuesHonorStrictWindowsAndRetainLateCredits)
{
    auto left = std::make_shared<ReadCredits::Pool>(64, true);
    auto right = std::make_shared<ReadCredits::Pool>(64, true);
    ReadCredits a, b, c;
    a.Configure(64, left);
    b.Configure(64, right);
    c.Configure(64, left);
    ReadCredits::Queues queues{ &a, &b, &c };
    uint64_t epoch = 0;
    auto take = [&](size_t base, bool strict, size_t first = 0) {
        return ReadCredits::TryTakeLeast(queues, 3, { base, 1, first, strict }, 64, epoch);
    };
    EXPECT_EQ(take(0, true), 0U);
    EXPECT_EQ(epoch, 0U);
    EXPECT_EQ(take(2, true), 2U);
    EXPECT_NE(epoch, 0U);
    EXPECT_EQ(take(0, false), 1U);
    EXPECT_EQ(epoch, 0U);
    EXPECT_EQ(take(0, false), 0U);
    EXPECT_NE(epoch, 0U);
    b.Release(64);
    EXPECT_FALSE(a.WaitForRetry(64, 0, epoch));
    EXPECT_TRUE(a.WaitForRetry(64, 100, epoch));
    EXPECT_EQ(take(2, false), 1U);
    EXPECT_EQ(epoch, 0U);
    b.Release(64);
    a.Close();
    EXPECT_EQ(take(0, true), 3U);
    EXPECT_EQ(take(2, true), 2U);
    EXPECT_NE(epoch, 0U);
    a.AfterJettyDeleted();
    EXPECT_EQ(take(2, true), 2U);
    EXPECT_EQ(epoch, 0U);
    c.Release(64);
}

TEST(NativeReadPlan, SqPipelineCancelsUnissuedSlicesAndDrainsPartialPosts)
{
    Plan plan;
    plan.submitters = 3;
    plan.rails[0].resize(768);
    plan.Schedule(5, 32, 13, 1, 0, 0, 4);
    const auto cfg = PipelineConfig::Select(plan, 13);
    ASSERT_EQ(cfg.posters, 3u);
    auto launch = [](size_t n, auto task) {
        for (size_t i = 0; i < n; ++i) {
            task(i, i);
        }
    };
    for (unsigned mode : { 0U, 1U, 2U }) {
        plan.sqRing = mode != 0;
        plan.ringPull = mode == 2;
        for (bool failWait : { false, true }) {
            NativeReadStats stats;
            auto post = [](NativeReadStats &part, size_t rank, size_t, const Piece *, size_t count, Submitted &out) {
                EXPECT_EQ(rank, 0u);
                out.count = ++part.posts == 3 ? 7 : count;
                out.jettyId = (out.laneBase + out.lane) % 5;
                return Result{ out.count == count };
            };
            size_t waited = 0;
            auto wait = [&](NativeReadStats &, size_t, size_t, const Submitted &out, uint64_t &done) {
                ++waited;
                if (failWait && out.count == 7) {
                    return Result{ false };
                }
                done += out.count;
                return Result{};
            };
            EXPECT_TRUE(RunPipelines<Result>(plan, cfg, stats, launch, post, wait, nullptr).IsError());
            EXPECT_EQ(stats.wrs, 71u);
            EXPECT_EQ(stats.completed, failWait ? 64u : 71u);
            EXPECT_EQ(stats.drained, !failWait);
            EXPECT_EQ(waited, 3u);
        }
    }
    plan.fanout = 2;
    EXPECT_EQ(PipelineConfig::Select(plan, 13).posters, 0u);
}

TEST(NativeReadPlan, ScopeCountsParallelWallTimeOnceAndExcludesNestedProviderFromOverlap)
{
    QueueCapture capture;
    capture.samples.push_back({ 35, 50, 44, 65, 0, 0, 1, 0, 1, 0, { 15, 25, 35, { 36, 46 }, 50, 0, 0 } });
    capture.samples.push_back({ 30, 50, 52, 75, 0, 0, 2, 0, 2, 1, { 10, 20, 30, { 35, 45 }, 55, 60, 70 } });
    ReadScope s{ 1, 2, 4, 6, 8, 90 };
    ASSERT_TRUE(s.Measure(capture));
    EXPECT_EQ(s.elapsed[ReadScope::PREPARE], 15u);
    EXPECT_EQ(s.elapsed[ReadScope::EVENT], 15u);
    EXPECT_EQ(s.elapsed[ReadScope::POST], 20u);
    EXPECT_EQ(s.elapsed[ReadScope::PROVIDER], 11u);
    EXPECT_EQ(s.elapsed[ReadScope::WAIT], 15u);
    EXPECT_EQ(s.elapsed[ReadScope::REAP], 10u);
    EXPECT_EQ(s.busy, 60u);
    EXPECT_EQ(s.overlap, 45u);
    std::ostringstream text;
    text << s;
    EXPECT_NE(text.str().find(" pre_post_ns=22 submit_span_ns=20 cq_drain_ns=2 return_ns=23 finish_ns=15 queue_ns=45"),
              std::string::npos);
    EXPECT_FALSE(s.Measure(capture));
}

TEST(NativeReadPlan, ReadSettleSeparatesQueueBacklogFromWakeReapAndCreditReturn)
{
    QueueCapture capture;
    capture.samples.push_back({ 60, 70, 80, 130, 0, 0, 1, 0, 1, 0,
                                { 30, 40, 50, { 60, 65 }, 100, 110, 120, 95, 85, 0, false, false, false } });
    capture.samples.push_back({ 20, 40, 100, 150, 0, 0, 1, 0, 1, 0,
                                { 10, 11, 12, { 20, 35 }, 80, 120, 130, 60, 110, 32, true, true, false } });
    capture.samples.push_back({ 20, 40, 50, 100, 0, 0, 1, 0, 1, 0,
                                { 10, 11, 12, { 20, 35 }, 55, 0, 0, 45, 90, 0, false, false, false } });
    ReadSettle settled;
    ASSERT_TRUE(settled.Measure(capture, 85));
    EXPECT_EQ(settled.chains, 3U);
    EXPECT_EQ(settled.spins, 1U);
    EXPECT_EQ(settled.spinHits, 1U);
    EXPECT_EQ(settled.enter, 5U);
    EXPECT_EQ(settled.handoff, 30U);
    EXPECT_EQ(settled.erase, 20U);
    EXPECT_EQ(settled.after, 30U);
    EXPECT_EQ(settled.spinNs, 32U);
    EXPECT_FALSE(settled.Measure(capture, 85));
    EXPECT_FALSE(ReadSettle{}.Measure(capture, 95));
    capture.samples[0].scope.notify = 1100;
    EXPECT_FALSE(ReadSettle{}.Measure(capture, 85));
}

TEST(NativeReadPlan, ScopeHandlesEarlyCompletionAndRejectsMissingOrUnorderedSpans)
{
    QueueCapture capture;
    ChainTrace chain(1);
    chain.scope = { 10, 20, 30, { 36, 46 }, 50, 0, 0 };
    chain.postBegin = 35;
    chain.postEnd = 50;
    chain.Complete(0, { 40, 44 });
    capture.Record(chain, 65, 0, 1, 1);
    ReadScope s{ 1, 2, 4, 6, 8, 90 };
    auto good = s;
    ASSERT_TRUE(good.Measure(capture));
    EXPECT_EQ(good.overlap, 0u);
    EXPECT_EQ(good.elapsed[ReadScope::WAIT], 15u);
    std::ostringstream text;
    text << good;
    EXPECT_NE(text.str().find(" cq_drain_ns=0 return_ns=15 "), std::string::npos);
    for (auto damaged : std::vector<ChainScope>{ {}, { 10, 22, 20, { 36, 46 }, 50 },
                                               { 10, 20, 30, { 36, 51 }, 50 }, { 10, 20, 30, { 36, 46 }, 49 },
                                               { 10, 20, 30, { 36, 46 }, 50, 55, 66 } }) {
        auto broken = s;
        capture.samples.front().scope = damaged;
        EXPECT_FALSE(broken.Measure(capture));
    }
    EXPECT_FALSE(s.Measure(QueueCapture{}));
}

TEST(NativeReadPlan, SqCaptureSeparatesFinalCqeFromReapAndIgnoresDuplicateCqes)
{
    QueueCapture capture;
    ChainTrace c(3);
    c.postBegin = 100;
    c.postEnd = 130;
    c.CompleteMask(3, { 101, 111 });
    c.CompleteMask(3, { 112, 122 });
    c.Complete(2, { 138, 150 });
    capture.samples.push_back({ 200, 215, 260, 300, 45, 60, 9, 0, 1 });
    capture.Record(c, 180, 0, 9, 3);
    capture.samples.push_back({ 220, 225, 235, 240, 10, 15, 9, 0, 1 });
    capture.samples.push_back({ 110, 115, 140, 145, 25, 30, 9, 1, 1 });
    size_t records = 0;
    capture.Summarize([&](auto rail, auto id, const auto &q, auto head, auto tail) {
        ++records;
        EXPECT_EQ(id, 9u);
        EXPECT_EQ(q.window, 200u);
        EXPECT_EQ(q.held, rail ? 30u : 250u);
        EXPECT_EQ(q.low, rail ? 25u : 55u);
        EXPECT_EQ(q.high, rail ? 30u : 147u);
        EXPECT_EQ(q.posts, rail ? 1u : 3u);
        EXPECT_EQ(q.wrs, rail ? 1u : 5u);
        EXPECT_EQ(q.gaps, rail ? 0u : 1u);
        EXPECT_EQ(q.gapNs, rail ? 0u : 50u);
        EXPECT_EQ(q.maxGap, q.gapNs);
        EXPECT_EQ(head, rail ? 10u : 0u);
        EXPECT_EQ(tail, rail ? 160u : 40u);
    });
    EXPECT_EQ(records, 2u);
}

NativeReadStats RunReadPlan(const Plan &plan, size_t ceiling = DEFAULT_PIPELINE, size_t sge = 1,
                            size_t chain = CHAIN)
{
    NativeReadStats stats;
    size_t pending = 0;
    size_t peak = 0;
    auto post = [&](size_t, const Piece *list, size_t n, Submitted &out) {
        ++stats.posts;
        peak = std::max(peak, ++pending);
        for (size_t i = 0; i < n;) {
            i += ScatterCount(list + i, n - i, sge, UINT32_MAX);
            ++out.count;
        }
        out.dstSges = n;
        for (size_t i = 0; i < n; ++i) {
            out.bytes += list[i].size;
        }
        return Result{};
    };
    auto wait = [&](size_t, const Submitted &out, uint64_t &completed) {
        EXPECT_GT(pending, 0u);
        --pending;
        completed += out.count;
        return Result{};
    };
    EXPECT_TRUE(Execute<Result>(plan, stats, post, wait, chain, ceiling).IsOk());
    EXPECT_EQ(pending, 0u);
    EXPECT_EQ(stats.peakChains, peak);
    EXPECT_TRUE(stats.drained);
    return stats;
}

#if __has_include(<ub/umdk/urma/urma_types.h>) && !defined(USE_URMA_MOCK)
using TestDescriptors = ReadDescriptors<urma_jfs_wr_t, urma_sge_t, MAX_CHAIN>;
using TestSegment = urma_target_seg_t;
constexpr auto READ_CODE = URMA_OPC_READ;
#else
struct TestSegment {};
struct TestSge {
    uint64_t addr;
    uint32_t len;
    TestSegment *tseg;
};
struct TestWr {
    struct {
        struct {
            unsigned complete_enable;
        } bs;
    } flag;
    struct {
        struct {
            TestSge *sge;
            unsigned num_sge;
        } src, dst;
    } rw;
    uint64_t user_ctx;
    int opcode;
    TestWr *next;
};
using TestDescriptors = ReadDescriptors<TestWr, TestSge, MAX_CHAIN>;
constexpr int READ_CODE = 1;
#endif

TEST(NativeReadPlan, ReadTemplateRefreshesSgesAndKeepsEveryCompletion)
{
    EXPECT_TRUE(TestDescriptors::FixedLayout(1, false));
    EXPECT_TRUE(TestDescriptors::FixedLayout(2, true));
    EXPECT_FALSE(TestDescriptors::FixedLayout(2, false));
    TestDescriptors chain;
    TestSegment remote[2]{}, local[2]{};
    for (bool planes : { false, true }) {
        unsigned high = 0;
        for (auto count : { 32U, 1U, 7U, 33U, 64U, 96U, 128U, 32U, 8U, 100U, 128U }) {
            for (uint32_t generation : { 0, 1 }) {
                EXPECT_EQ(chain.PrepareFixed(count, planes, false, READ_CODE), count <= high);
                high = std::max(high, count);
                uint64_t bytes = 0;
                for (size_t i = 0; i < count; ++i) {
                    const uint32_t size = planes ? 584 : static_cast<uint32_t>(i + 1 + generation * 512);
                    Piece piece{ 1, 1000 + generation * 100 + i, 4096 + generation * 100 + i, size,
                                 planes ? 20000U + generation : 0U };
                    chain.Bind(i, piece, remote + generation, local + generation, planes);
                    auto &wr = chain.wrs[i];
                    wr.user_ctx = 64 * generation + i;
                    EXPECT_EQ(wr.opcode, READ_CODE);
                    EXPECT_TRUE(wr.flag.bs.complete_enable);
                    EXPECT_EQ(wr.next, i + 1 < count ? &chain.wrs[i + 1] : nullptr);
                    EXPECT_EQ(wr.rw.src.num_sge, 1U);
                    EXPECT_EQ(wr.rw.dst.num_sge, planes ? 2U : 1U);
                    EXPECT_EQ(wr.rw.src.sge->addr, piece.source);
                    EXPECT_EQ(wr.rw.src.sge->len, size);
                    EXPECT_EQ(wr.rw.src.sge->tseg, remote + generation);
                    EXPECT_EQ(wr.rw.dst.sge->addr, piece.destination);
                    EXPECT_EQ(wr.rw.dst.sge->len, planes ? 576 : size);
                    EXPECT_EQ(wr.rw.dst.sge->tseg, local + generation);
                    if (planes) {
                        EXPECT_EQ(wr.rw.dst.sge[1].tseg, local + generation);
                        EXPECT_EQ(wr.rw.dst.sge[1].addr, piece.destination + piece.scaleDelta);
                        EXPECT_EQ(wr.rw.dst.sge[1].len, 8U);
                    }
                    bytes += size;
                }
                Submitted all;
                all.templatePost = generation != 0;
                all.count = count;
                chain.Account(all);
                EXPECT_EQ(all.bytes, bytes);
                EXPECT_EQ(all.dstSges, count * (planes ? 2U : 1U));
                Submitted partial;
                partial.templatePost = generation != 0;
                partial.count = Accepted(chain.wrs.data(), count, &chain.wrs[count - 1], false);
                chain.Account(partial);
                EXPECT_EQ(partial.bytes, bytes - chain.sources[count - 1].len);
                EXPECT_EQ(partial.dstSges, (count - 1) * (planes ? 2U : 1U));
            }
        }
    }
    EXPECT_FALSE(chain.PrepareFixed(32, true, true, READ_CODE));
    EXPECT_FALSE(chain.PrepareFixed(32, true, false, READ_CODE));
}

TEST(NativeReadPlan, ReadTemplateRepairsTruncatedChainsAndResetsOrderedTails)
{
    TestDescriptors chain;
    for (bool planes : { true, false }) {
        for (auto bits : { 0U, 7U, 0U }) {
            unsigned high = 0;
            for (unsigned n : { 64U, 48U, 9U, 63U, 1U, 65U, 128U, 1U, 128U }) {
                EXPECT_EQ(chain.PrepareFixed(n, planes, bits, READ_CODE), bits == 0 && n <= high);
                high = std::max(high, n);
                auto *wr = chain.wrs.data();
                for (size_t i = 0; i < n; ++i) {
                    ASSERT_EQ(wr, &chain.wrs[i]);
                    EXPECT_EQ(wr->rw.src.sge, &chain.sources[i]);
                    EXPECT_EQ(wr->rw.dst.sge, &chain.destinations[i * (planes ? 2 : 1)]);
                    EXPECT_TRUE(wr->flag.bs.complete_enable);
                    wr = wr->next;
                }
                EXPECT_EQ(wr, nullptr);
                EXPECT_TRUE(chain.PrepareFixed(n, planes, bits, READ_CODE));
            }
        }
    }
}

TEST(NativeReadPlan, CheckpointOrderingKeepsEveryCompletion)
{
    struct Flags {
        uint32_t comp_order, place_order, fence, complete_enable;
    };
    TestDescriptors chain;
    for (uint32_t mask = 0; mask < 8; ++mask) {
        EXPECT_FALSE(chain.PrepareFixed(128, false, mask, READ_CODE));
        EXPECT_TRUE(chain.PrepareFixed(128, false, mask, READ_CODE));
        for (unsigned i : { 0U, 64U, 127U }) {
            Flags flags{ 9, 9, 9, 1 };
            SetReadOrder(flags, mask, i == 127, i != 0, 1, 2);
            EXPECT_EQ(flags.comp_order, mask & 1U);
            EXPECT_EQ(flags.place_order, (mask & 2U) ? (i == 127 ? 2U : 1U) : 0U);
            EXPECT_EQ(flags.fence, (i == 127 && (mask & 4U)) ? 1U : 0U);
            EXPECT_EQ(flags.complete_enable, 1U);
            SetReadOrder(flags, mask, true, false, 1, 2);
            EXPECT_EQ(flags.fence, 0U);
        }
    }
}

TEST(NativeReadPlan, VariableScatterAccountsOnlyAcceptedSourceRanges)
{
    TestDescriptors chain;
    chain.numWr = 2;
    for (size_t i = 0; i < chain.numWr; ++i) {
        chain.sources[i].len = static_cast<uint32_t>((i + 2) * 584);
        chain.wrs[i].rw.src.sge = &chain.sources[i];
        chain.wrs[i].rw.dst.num_sge = static_cast<uint32_t>(i + 2);
    }
    for (size_t n = 0; n <= chain.numWr; ++n) {
        Submitted out;
        out.count = n;
        chain.Account(out);
        const uint64_t rows = n == 2 ? 5 : 2 * n;
        EXPECT_EQ(out.bytes, rows * 584);
        EXPECT_EQ(out.dstSges, rows);
        EXPECT_FALSE(out.templatePost);
        EXPECT_FALSE(out.templateReuse);
    }
}

TEST(NativeReadPlan, ReadScratchIsThreadPrivateReentrantAndDiscardsFailedPosts)
{
    using Scratch = ReadScratch<TestDescriptors>;
    {
        Scratch outer(true);
        auto &first = outer.Get();
        first.PrepareFixed(7, false, false, READ_CODE);
        first.wrs[0].user_ctx = 55;
        {
            Scratch nested(true);
            EXPECT_NE(&first, &nested.Get());
            nested.Get().PrepareFixed(2, true, false, READ_CODE);
            EXPECT_EQ(first.wrs[0].user_ctx, 55U);
        }
        EXPECT_FALSE(std::async(std::launch::async, [] {
            Scratch other(true);
            return other.Get().PrepareFixed(7, false, false, READ_CODE);
        }).get());
        outer.BeforePost();
        outer.AfterPost(true);
    }
    {
        Scratch disabled(false);
        EXPECT_FALSE(disabled.Get().PrepareFixed(7, false, false, READ_CODE));
    }
    {
        Scratch retry(true);
        EXPECT_TRUE(retry.Get().PrepareFixed(7, false, false, READ_CODE));
        retry.BeforePost();
        retry.AfterPost(false);
    }
    {
        Scratch rejected(true);
        EXPECT_FALSE(rejected.Get().PrepareFixed(7, false, false, READ_CODE));
        rejected.BeforePost();
    }
    Scratch clean(true);
    EXPECT_FALSE(clean.Get().PrepareFixed(7, false, false, READ_CODE));
}

TEST(NativeReadPlan, TemplateCountersIgnoreFailedAdmissionAttempts)
{
    Plan plan;
    ASSERT_TRUE(plan.Add(0, 100, 100, 500, 64, 1));
    NativeReadStats stats;
    bool stalled = false;
    auto post = [&](size_t, const Piece *, size_t n, Submitted &out) {
        out.templatePost = true;
        out.templateReuse = stats.posts != 0;
        if (stats.posts == 1 && !stalled) {
            stalled = true;
            out.blockedCredits = n;
            return Result{ false };
        }
        ++stats.posts;
        out.count = n;
        return Result{};
    };
    auto wait = [](size_t, const Submitted &out, uint64_t &completed) {
        completed += out.count;
        return Result{};
    };
    EXPECT_TRUE(Execute<Result>(plan, stats, post, wait, 16, 2).IsOk());
    EXPECT_EQ(stats.creditStalls, 1U);
    EXPECT_EQ(stats.posts, 4U);
    EXPECT_EQ(stats.templatePosts, 4U);
    EXPECT_EQ(stats.templateReuses, 3U);
    EXPECT_EQ(stats.completed, 64U);
}

TEST(NativeReadPlan, IssuerQueueIsFifoAndSkipsExpiredOrFailedReaders)
{
    IssuerQueue queue(1);
    NativeReadStats stats;
    std::optional<IssuerQueue::Permit> active;
    active.emplace(queue, 100, stats);
    ASSERT_TRUE(active->Admitted());
    std::atomic<size_t> sequence{ 0 };
    auto run = [&](size_t position) {
        NativeReadStats local;
        IssuerQueue::Permit entry(queue, 3000, local);
        EXPECT_TRUE(entry.Admitted());
        EXPECT_EQ(sequence.fetch_add(1), position);
        EXPECT_EQ(local.issuerWaits, 1U);
        EXPECT_GT(local.issuerWaitNs, 0U);
    };
    auto queued = [&](size_t n) {
        auto until = std::chrono::steady_clock::now() + std::chrono::seconds(1);
        while (queue.Queued() != n && std::chrono::steady_clock::now() < until) {
            std::this_thread::yield();
        }
        EXPECT_EQ(queue.Queued(), n);
    };
    auto first = std::async(std::launch::async, run, 0);
    queued(1);
    IssuerQueue::Permit expired(queue, 1, stats);
    EXPECT_FALSE(expired.Admitted());
    queued(1);
    auto second = std::async(std::launch::async, run, 1);
    queued(2);
    active.reset();
    first.get();
    second.get();
    EXPECT_EQ(sequence, 2U);
    EXPECT_EQ(stats.issuerWaits, 1U);
    EXPECT_EQ(stats.issuerBatches, 2U);
    EXPECT_EQ(stats.issuerLimitSum, 2U);
    IssuerQueue::Permit noDeadline(queue, 0, stats);
    EXPECT_FALSE(noDeadline.Admitted());
    auto earlyReturn = [&] {
        IssuerQueue::Permit entry(queue, 100, stats);
        return entry.Admitted();
    };
    EXPECT_TRUE(earlyReturn());
    EXPECT_TRUE(earlyReturn());
}

TEST(NativeReadPlan, IssuerQueueLimitsProcessPressureWithoutOwningTransportCredits)
{
    IssuerQueue queue(2);
    NativeReadStats stats;
    IssuerQueue::Permit a(queue, 100, stats);
    IssuerQueue::Permit b(queue, 100, stats);
    EXPECT_TRUE(a.Admitted());
    EXPECT_TRUE(b.Admitted());
    EXPECT_EQ(stats.issuerLimitSum, 4U);
    IssuerQueue::Permit third(queue, 1, stats);
    EXPECT_FALSE(third.Admitted());
    EXPECT_EQ(queue.Queued(), 0U);
}

TEST(NativeReadPlan, ReapBurstReturnsReadyCreditsBeforeRetryingAndDoesNotRepost)
{
    Plan plan;
    ASSERT_TRUE(plan.Add(0, 100, 100, 500, 64, 1));
    EXPECT_EQ(plan.PieceCount(), 64U);
    size_t originalStalls = 0;
    for (size_t burst : { 1, 4 }) {
        plan.reapBurst = burst;
        NativeReadStats stats;
        size_t active = 0;
        auto post = [&](size_t, const Piece *p, size_t n, Submitted &out) {
            if (active == 4) {
                EXPECT_TRUE(out.canDrain);
                out.blockedCredits = n;
                return Result{ false };
            }
            EXPECT_EQ(p->destination, 500 + stats.posts * 2);
            ++active;
            ++stats.posts;
            out.count = n;
            out.metricSamples = n;
            return Result{};
        };
        auto wait = [&](size_t, const Submitted &out, uint64_t &completed) {
            --active;
            completed += out.count;
            return Result{};
        };
        auto ready = [](const Submitted &) { return true; };
        EXPECT_TRUE(Execute<Result>(plan, stats, post, wait, 2, 8, true, ready).IsOk());
        EXPECT_TRUE(stats.drained);
        EXPECT_EQ(stats.completed, 64U);
        EXPECT_EQ(stats.metricBatchCalls, 32U);
        EXPECT_EQ(stats.metricBatchSamples, stats.completed);
        EXPECT_EQ(active, 0U);
        EXPECT_EQ(stats.burstBatches, burst > 1);
        if (burst > 1) {
            EXPECT_LT(stats.creditStalls, originalStalls);
            EXPECT_GT(stats.burstReaps, 0U);
        } else {
            EXPECT_EQ(stats.burstReaps, 0U);
            originalStalls = stats.creditStalls;
        }
    }
}

TEST(NativeReadPlan, ReapBurstHonorsReadinessAndDrainsAcceptedWorkAfterFailure)
{
    Plan plan;
    plan.reapBurst = 8;
    ASSERT_TRUE(plan.Add(0, 100, 100, 500, 128, 1));
    NativeReadStats stats;
    auto post = [&](size_t, const Piece *, size_t n, Submitted &out) {
        out.firstId = ++stats.posts;
        out.count = n;
        return Result{};
    };
    std::vector<uint64_t> reaped;
    auto ready = [](const Submitted &out) { return out.firstId == 5 || out.firstId == 8; };
    auto wait = [&](size_t, const Submitted &out, uint64_t &completed) {
        reaped.push_back(out.firstId);
        bool failed = out.firstId == 8;
        completed += out.count - static_cast<size_t>(failed);
        return Result{ !failed };
    };
    EXPECT_TRUE(Execute<Result>(plan, stats, post, wait, 2, 8, true, ready).IsError());
    ASSERT_EQ(reaped.size(), 8U);
    EXPECT_EQ(reaped[0], 5U);
    EXPECT_EQ(reaped[1], 8U);
    EXPECT_EQ(stats.burstReaps, 1U);
    EXPECT_EQ(stats.completed, 15U);
    EXPECT_FALSE(stats.drained);
}

TEST(NativeReadPlan, SharePressureFollowsActiveCallsOnEachRail)
{
    ReadShares::Limits limits{ 24, 16 };
    ReadShares::Limits maximum{};
    NativeReadStats stats;
    ReadShares self(limits);
    self.Adjust(maximum, 8, stats);
    EXPECT_EQ(maximum[0], 8U);
    EXPECT_EQ(maximum[1], 8U);
    EXPECT_EQ(stats.fairLimitedBatches, 0U);
    {
        std::array<std::optional<ReadShares>, 7> other;
        for (auto &reader : other) {
            reader.emplace(ReadShares::Limits{ 24 });
        }
        self.Adjust(maximum, 8, stats);
        EXPECT_EQ(maximum[0], 3U);
        EXPECT_EQ(maximum[1], 8U);
        EXPECT_EQ(stats.fairReaders, 8U);
        EXPECT_EQ(stats.fairLimitedBatches, 1U);
        EXPECT_EQ(stats.fairDepth, 3U);
        EXPECT_EQ(stats.fairCapacity, 16U);
        self.Adjust(maximum, 1, stats);
        EXPECT_EQ(maximum[0], 1U);
    }
    self.Adjust(maximum, 8, stats);
    EXPECT_EQ(maximum[0], 8U);
    EXPECT_EQ(stats.fairReaders, 8U);
    EXPECT_EQ(stats.fairDepth, 1U);
}

TEST(NativeReadPlan, SharedRailBoundsCreditRetriesWithoutChangingPayload)
{
    Plan plan;
    ASSERT_TRUE(plan.Add(0, 100, 100, 6000, 4096, 1));
    ASSERT_TRUE(plan.Add(1, 100, 100, 12000, 4096, 1));
    std::array<std::optional<ReadShares>, 7> peers;
    for (auto &reader : peers) {
        reader.emplace(ReadShares::Limits{ 24, 24 });
    }
    for (bool fair : { false, true }) {
        if (fair) {
            plan.railCapacity = { 24, 24 };
        }
        std::array<size_t, 2> active{};
        NativeReadStats stats;
        auto post = [&](size_t r, const Piece *, size_t n, Submitted &out) {
            if (active[r] == 3) {
                out.blockedCredits = n;
                return Result{ false };
            }
            ++active[r];
            out.bytes = out.count = n;
            ++stats.posts;
            return Result{};
        };
        auto wait = [&](size_t r, const Submitted &out, uint64_t &completed) {
            EXPECT_GT(active[r], 0U);
            --active[r];
            completed += out.count;
            return Result{};
        };
        auto ready = [](const Submitted &) { return true; };
        ASSERT_TRUE(Execute<Result>(plan, stats, post, wait, 32, 8, true, ready).IsOk());
        EXPECT_EQ(stats.drained, true);
        EXPECT_EQ(stats.fairLimitedBatches, fair ? 1U : 0U);
        EXPECT_EQ(stats.creditStalls == 0, fair);
        EXPECT_EQ(stats.posts, 256U);
        EXPECT_EQ(stats.completed, 8192U);
        EXPECT_EQ(stats.bytes, 8192U);
        EXPECT_LE(stats.peakOutstandingWrs, 192U);
    }
}

TEST(NativeReadPlan, ShareHintNeverExceedsPerRailSlotAllocation)
{
    ReadShares shares({ 24, 24 }, { 8, 2 });
    ReadShares::Limits maximum{};
    NativeReadStats stats;
    shares.Adjust(maximum, 8, stats);
    EXPECT_EQ(maximum[0], 8U);
    EXPECT_EQ(maximum[1], 2U);
    EXPECT_EQ(stats.fairLimitedBatches, 0U);
    shares.Adjust(maximum, 1, stats);
    EXPECT_EQ(maximum[0], 1U);
    EXPECT_EQ(maximum[1], 1U);
    shares.Adjust(maximum, 8, stats);
    EXPECT_EQ(maximum[1], 2U);
}

TEST(NativeReadPlan, ShrinkingShareDrainsPreviouslyAcceptedParallelBursts)
{
    for (bool useReady : { true, false }) {
        Plan plan;
        plan.railCapacity = { 8, 8 };
        plan.fanout = plan.ports = plan.submitters = 2;
        plan.parallelRails = true;
        plan.postBurst = 8;
        ASSERT_TRUE(plan.Add(0, 100, 100, 1000, 1024, 1));
        ASSERT_TRUE(plan.Add(1, 100, 100, 3000, 1024, 1));
        plan.Schedule(8, 32, 8, 1, 0, 0, 0);
        std::array<std::optional<ReadShares>, 7> peers;
        std::array<size_t, 2> active{};
        NativeReadStats stats;
        auto submit = [&](size_t r, size_t count, Submitted &work) {
            if (peers[0]) {
                EXPECT_EQ(active[r], 0U);
            }
            ++active[r];
            work.count = count;
        };
        auto parallel = [&](size_t, PostTask<Result> *tasks, size_t n) {
            for (size_t i = 0; i < n; ++i) {
                for (auto *task = tasks + i; task; task = task->next) {
                    submit(task->rail, task->count, *task->out);
                    ++task->posts;
                }
            }
            if (!peers[0]) {
                EXPECT_EQ(active[0], 8U);
                EXPECT_EQ(active[1], 8U);
                for (auto &peer : peers) {
                    peer.emplace(plan.railCapacity);
                }
            }
        };
        auto post = [&](size_t r, const Piece *, size_t count, Submitted &work) {
            ++stats.posts;
            submit(r, count, work);
            return Result{};
        };
        auto wait = [&](size_t r, const Submitted &out, uint64_t &completed) {
            EXPECT_GT(active[r], 0U);
            --active[r];
            completed += out.count;
            return Result{};
        };
        auto ready = [](const Submitted &) { return true; };
        ASSERT_TRUE(Execute<Result>(plan, stats, post, wait, 32, 8, true, useReady ? +ready : nullptr, parallel).IsOk());
        EXPECT_EQ(stats.peakChains, 16U);
        EXPECT_EQ(stats.fairDepth, 1U);
        EXPECT_EQ(stats.fairReaders, 8U);
        EXPECT_EQ(stats.completed, 2048U);
        EXPECT_EQ(stats.posts, 64U);
        EXPECT_TRUE(stats.drained);
    }
}

TEST(NativeReadPlan, SharedBudgetReleasesOnFailureAndCanGrowDuringRefill)
{
    Plan plan;
    plan.railCapacity = { 3, 2 };
    ASSERT_TRUE(plan.Add(0, 100, 100, 1000, 512, 1));
    ASSERT_TRUE(plan.Add(1, 100, 100, 2000, 512, 1));
    std::optional<ReadShares> other;
    other.emplace(plan.railCapacity);
    auto ready = [](const Submitted &) { return true; };
    for (bool fail : { true, false }) {
        NativeReadStats stats;
        auto post = [&](size_t, const Piece *, size_t n, Submitted &out) {
            ++stats.posts;
            out.count = fail ? 1 : n;
            return Result{ !fail };
        };
        auto wait = [&](size_t, const Submitted &out, uint64_t &completed) {
            completed += out.count;
            if (!fail) {
                other.reset();
            }
            return Result{};
        };
        EXPECT_EQ(Execute<Result>(plan, stats, post, wait, 32, 8, true, ready).IsError(), fail);
        EXPECT_EQ(stats.fairReaders, 2U);
        EXPECT_EQ(stats.fairDepth, 1U);
        EXPECT_EQ(stats.completed, fail ? 1U : 1024U);
        EXPECT_EQ(stats.peakChains, fail ? 1U : 5U);
        EXPECT_TRUE(stats.drained);
    }
    auto single = RunReadPlan(plan, 8);
    EXPECT_EQ(single.fairReaders, 1U);
    EXPECT_EQ(single.peakChains, 5U);
}

TEST(NativeReadPlan, AlignUniformSpansAcrossFourRailsWithinOneWrBudget)
{
    std::vector<Span> rows;
    for (size_t i = 0; i < 745; ++i) {
        rows.push_back({ {}, i * 1024, 584 });
    }
    Plan plan;
    ASSERT_TRUE(Build(rows, 90000, rows.size() * 584, 4096, 4, 3, plan, 16384, 0, false, true));
    EXPECT_EQ(plan.fanout, 4u);
    EXPECT_EQ(plan.BoundedDepth(32, 16, 0), 16u);
    EXPECT_EQ(plan.BoundedDepth(32, 16, 512), 4u);
    EXPECT_EQ(plan.BoundedDepth(32, 16, 127), 0u);
    EXPECT_EQ(plan.BoundedDepth(32, 16, 8192), 16u);
    size_t i = 0;
    for (size_t r : { 3u, 0u, 1u, 2u }) {
        EXPECT_EQ(plan.rails[r].size(), r == 3 ? 187u : 186u);
        for (const auto &piece : plan.rails[r]) {
            EXPECT_EQ(piece.destination, 90000 + i * 584);
            EXPECT_EQ(piece.source, 1032 + i * 1024);
            EXPECT_EQ(piece.size, 584u);
            ++i;
        }
    }
    EXPECT_EQ(i, rows.size());
    auto stats = RunReadPlan(plan, plan.BoundedDepth(CHAIN, 16, 512));
    EXPECT_EQ(stats.wrs, rows.size());
    EXPECT_LE(stats.peakOutstandingWrs, 512u);
    rows[0].length = 576;
    Plan mixed;
    ASSERT_TRUE(Build(rows, 90000, rows.size() * 584, 4096, 4, 3, mixed, 16384, 0, false, true));
    EXPECT_EQ(RunReadPlan(mixed).bytes, rows.size() * 584 - 8);
}

TEST(NativeReadPlan, PortEidOptInRequiresUniquePairs)
{
    std::vector<PackedDevice> devices;
    const char *four = "udma0:5,udma0:7,udma1:5,udma1:8";
    ASSERT_FALSE(ParsePackedDevices(four, devices));
    ASSERT_TRUE(ParsePackedDevices(four, devices, true));
    ASSERT_EQ(devices.size(), 4U);
    EXPECT_EQ(devices[1].eid, 7);
    EXPECT_EQ(devices[3].name, "udma1");
    for (const char *bad : { "udma0:5,udma0:05", "udma0:5,udma0:6,udma0:5", "udma1:-1", "bonding_dev_0:1",
                             "udma0:1,udma0:2,udma0:3,udma0:4,udma0:5" }) {
        EXPECT_FALSE(ParsePackedDevices(bad, devices, true));
        EXPECT_EQ(devices.size(), 4U);
    }
}

TEST(NativeReadPlan, AutoUsesCompactedMissCountAndActualPayload)
{
    for (size_t chains = 1; chains <= DEFAULT_PIPELINE; ++chains) {
        std::vector<Span> spans;
        for (size_t i = 0; i < chains * CHAIN; ++i) {
            spans.push_back({ {}, i * 3, 1 });
            spans.push_back({ {}, i * 3 + 1, 1 });
        }
        Plan plan;
        ASSERT_TRUE(Build(spans, 5000, 1 << 20, UINT32_MAX, 4, 3, plan, STRIPE_THRESHOLD, 1));
        ASSERT_EQ(plan.rails[3].size(), chains * CHAIN);
        auto stats = RunReadPlan(plan);
        EXPECT_EQ(stats.autoBatches, 1u);
        EXPECT_EQ(stats.autoPipelined, chains > 1);
        EXPECT_EQ(stats.autoStriped, 0u);
        EXPECT_EQ(stats.selectedDepth, chains);
        EXPECT_EQ(stats.peakChains, chains);
        EXPECT_EQ(stats.posts, chains);
        EXPECT_EQ(stats.bytes, spans.size());
        EXPECT_EQ(stats.wrs, chains * CHAIN);
        EXPECT_EQ(RunReadPlan(plan, 1).peakChains, 1u);
    }
}

TEST(NativeReadPlan, AutoKeepsShortRowsWholeAcrossRotatingRails)
{
    std::vector<Span> spans;
    for (size_t i = 0; i < 33; ++i) {
        spans.push_back({ {}, i * 1024, 576 });
    }
    Plan plan;
    ASSERT_TRUE(Build(spans, 5000, 33 * 576, UINT32_MAX, 4, 3, plan, STRIPE_THRESHOLD, 1));
    ASSERT_EQ(plan.rails[3].size(), 17u);
    ASSERT_EQ(plan.rails[0].size(), 16u);
    for (const auto &rail : plan.rails) {
        for (const auto &piece : rail) {
            ASSERT_EQ(piece.size, 576u);
            EXPECT_EQ(piece.source, 1032 + (piece.destination - 5000) / 576 * 1024);
        }
    }
    auto stats = RunReadPlan(plan);
    EXPECT_EQ(stats.autoStriped, 1u);
    EXPECT_EQ(stats.selectedDepth, 1u);
    EXPECT_EQ(stats.peakChains, 2u);
    EXPECT_EQ(stats.wrs, 33u);
    EXPECT_EQ(stats.bytes, 33 * 576u);
    Plan fixed;
    ASSERT_TRUE(Build(spans, 5000, 33 * 576, UINT32_MAX, 4, 3, fixed));
    auto baseline = RunReadPlan(fixed);
    EXPECT_EQ(baseline.autoBatches, 0u);
    EXPECT_EQ(baseline.rails, 4u);
    EXPECT_EQ(baseline.wrs, 36u);
    EXPECT_EQ(baseline.bytes, stats.bytes);
}

TEST(NativeReadPlan, AutoPartitionsIrregularRangesWithoutReadingGapsOrOverwriting)
{
    std::vector<Span> spans;
    std::vector<uint64_t> source;
    for (size_t i = 0; i < 97; ++i) {
        size_t bytes = 1 + (i * 37) % 53;
        size_t offset = ((i * 11) % 97) * 73;
        spans.push_back({ {}, offset, bytes });
        for (size_t j = 0; j < bytes; ++j) {
            source.push_back(1032 + offset + j);
        }
    }
    for (size_t ports = 1; ports <= MAX_PACKED_RAILS; ++ports) {
        for (uint64_t threshold : { 0, 1, 1024, 2048, 4096 }) {
            Plan plan;
            ASSERT_TRUE(Build(spans, 9000, source.size(), 31, ports, ports - 1, plan, threshold, 2));
            std::vector<uint64_t> actual(source.size());
            for (const auto &rail : plan.rails) {
                for (const auto &piece : rail) {
                    ASSERT_LE(piece.size, 31u);
                    for (size_t j = 0; j < piece.size; ++j) {
                        auto &item = actual.at(piece.destination - 9000 + j);
                        ASSERT_EQ(item, 0u);
                        item = piece.source + j;
                    }
                }
            }
            EXPECT_EQ(actual, source);
        }
    }
}

TEST(NativeReadPlan, AutoStopsAndDrainsAfterPartialFirstPost)
{
    Plan plan;
    ASSERT_TRUE(plan.Add(0, 100, 100, 900, 256, 1));
    plan.activeReads = 1;
    NativeReadStats stats;
    auto post = [&](size_t, const Piece *, size_t, Submitted &out) {
        ++stats.posts;
        out.count = 3;
        return Result{ false };
    };
    auto wait = [](size_t, const Submitted &out, uint64_t &completed) {
        completed += out.count;
        return Result{};
    };
    EXPECT_TRUE(Execute<Result>(plan, stats, post, wait, CHAIN, DEFAULT_PIPELINE).IsError());
    EXPECT_EQ(stats.posts, 1u);
    EXPECT_EQ(stats.autoPipelined, 0u);
    EXPECT_EQ(stats.completed, 3u);
    EXPECT_TRUE(stats.drained);
}

TEST(NativeReadPlan, AutoSharesOutstandingWrBudgetAfterScatterAndReleasesDemand)
{
    ReadPressure disabled(false);
    EXPECT_EQ(disabled.Active(), 0u);
    {
        ReadPressure first(true);
        EXPECT_EQ(first.Active(), 1u);
        auto second = std::async(std::launch::async, [] { return ReadPressure(true).Active(); });
        EXPECT_EQ(second.get(), 2u);
    }
    EXPECT_EQ(ReadPressure(true).Active(), 1u);
    Plan plan;
    for (size_t i = 0; i < CHAIN * DEFAULT_PIPELINE; ++i) {
        ASSERT_TRUE(plan.Add(0, 100, 100 + i, 500 + 2 * i, 1, UINT32_MAX));
    }
    plan.activeReads = 2;
    auto single = RunReadPlan(plan);
    EXPECT_EQ(single.selectedDepth, 2u);
    EXPECT_EQ(single.peakChains, 2u);
    auto packed = RunReadPlan(plan, DEFAULT_PIPELINE, 2);
    EXPECT_EQ(packed.selectedDepth, DEFAULT_PIPELINE);
    EXPECT_EQ(packed.peakChains, DEFAULT_PIPELINE);
    EXPECT_EQ(packed.wrs * 2, single.wrs);
    EXPECT_EQ(packed.bytes, single.bytes);
    plan.activeReads = 16;
    EXPECT_EQ(RunReadPlan(plan).selectedDepth, 1u);
}

TEST(NativeReadPlan, Logical64KUsesBoundedWindowsAndRecyclesEverySlot)
{
    Plan plan;
    ASSERT_TRUE(plan.Add(0, 100, 100, 500, MAX_WR, 1));
    ASSERT_FALSE(plan.Add(0, 100, 200000, 300000, 1, 1));
    auto stats = RunReadPlan(plan, MAX_PIPELINE);
    EXPECT_EQ(stats.selectedDepth, 64u);
    EXPECT_EQ(stats.peakOutstandingWrs, 2048u);
    EXPECT_EQ(stats.wrs, 65536u);
    EXPECT_EQ(stats.posts, 2048u);
    EXPECT_EQ(stats.railBytes[0], MAX_WR);
}

TEST(NativeReadPlan, DelayedFirstRailDoesNotStopRefillOnReadyRail)
{
    Plan plan;
    ASSERT_TRUE(plan.Add(0, 100, 100, 500, 7, 1));
    ASSERT_TRUE(plan.Add(1, 100, 100, 600, 11, 1));
    NativeReadStats stats;
    std::vector<uint64_t> reaped;
    auto post = [&](size_t, const Piece *pieces, size_t n, Submitted &out) {
        out.firstId = pieces[0].destination;
        out.bytes = out.count = n;
        ++stats.posts;
        return Result{};
    };
    auto ready = [](const Submitted &work) { return work.firstId >= 600; };
    auto wait = [&](size_t, const Submitted &out, uint64_t &completed) {
        reaped.push_back(out.firstId);
        completed += out.count;
        return Result{};
    };
    ASSERT_TRUE(Execute<Result>(plan, stats, post, wait, 2, 2, true, ready).IsOk());
    ASSERT_EQ(reaped.size(), 10u);
    EXPECT_TRUE(std::all_of(reaped.begin(), reaped.begin() + 6, [](auto key) { return key >= 600; }));
    std::sort(reaped.begin(), reaped.end());
    EXPECT_EQ(reaped, (std::vector<uint64_t>{ 500, 502, 504, 506, 600, 602, 604, 606, 608, 610 }));
    EXPECT_GT(stats.readyReaps, 0u);
    EXPECT_EQ(stats.peakOutstandingWrs, 8u);
    EXPECT_EQ(stats.completed, 18u);
}

TEST(NativeReadPlan, ReadyFirstStopsOnErrorAndDrainsTheAcceptedPrefix)
{
    Plan plan;
    ASSERT_TRUE(plan.Add(0, 100, 100, 1000, 400, 1));
    for (bool partial : { false, true }) {
        NativeReadStats stats;
        auto post = [&](size_t, const Piece *, size_t n, Submitted &out) {
            out.firstId = ++stats.posts;
            bool failed = partial && stats.posts == 8;
            out.count = failed ? 1 : n;
            return Result{ !failed };
        };
        auto ready = [](const Submitted &work) { return work.firstId == 8; };
        auto wait = [&](size_t, const Submitted &out, uint64_t &completed) {
            bool failed = !partial && out.firstId == 8;
            completed += out.count - size_t(failed);
            return Result{ !failed };
        };
        EXPECT_TRUE(Execute<Result>(plan, stats, post, wait, 8, 8, true, ready).IsError());
        EXPECT_EQ(stats.posts, 8u);
        EXPECT_EQ(stats.wrs, partial ? 57u : 64u);
        EXPECT_EQ(stats.completed, partial ? 57u : 63u);
        EXPECT_EQ(stats.drained, partial);
    }
}

TEST(NativeReadPlan, SharedJfcBudgetAndJettyCloseAreIndependent)
{
    auto pool = std::make_shared<ReadCredits::Pool>(600);
    ReadCredits a, b;
    a.Configure(400, pool);
    b.Configure(400, pool);
    ASSERT_TRUE(a.TryTake(400));
    EXPECT_FALSE(a.TryTake(1));
    ASSERT_TRUE(b.TryTake(200));
    EXPECT_FALSE(b.TryTake(1));
    auto waiter = std::async(std::launch::async, [&] { return b.WaitForRetry(32, 5000) && b.TryTake(32); });
    a.Release(32);
    ASSERT_TRUE(waiter.get());
    a.Close();
    EXPECT_FALSE(a.TryTake(1));
    EXPECT_FALSE(b.TryTake(1));
    a.Release(368);
    EXPECT_TRUE(b.TryTake(168));
    b.Release(400);
    EXPECT_EQ(pool->used, 0u);
}

TEST(NativeReadPlan, NativeJettyWindowSharesCqAndUsesIdleSqBeforeFallback)
{
    auto pool = std::make_shared<ReadCredits::Pool>(64);
    ReadCredits a, b, c;
    for (auto *lane : { &a, &b, &c }) {
        lane->Configure(24, pool);
    }
    ReadCredits::Queues queues{ &a, &b, &c };
    uint64_t epoch = 0;
    auto take = [&](size_t width, size_t first, size_t n) {
        return ReadCredits::TryTakeLeast(queues, 3, { 2, width, first }, n, epoch);
    };
    EXPECT_EQ(take(2, 1, 16), 0u);
    EXPECT_EQ(take(2, 1, 16), 2u);
    EXPECT_EQ(take(2, 0, 8), 2u);
    EXPECT_EQ(take(2, 0, 8), 0u);
    EXPECT_EQ(ReadCredits::TryTakeLeast(queues, 3, { 2, 2, 0, true }, 16, epoch), 2u);
    EXPECT_NE(epoch, 0u);
    EXPECT_EQ(pool->used, 48u);
    EXPECT_EQ(take(2, 0, 16), 1u);
    EXPECT_EQ(epoch, 0u);
    EXPECT_EQ(pool->used, 64u);
    EXPECT_EQ(take(1, 0, 8), 2u);
    EXPECT_NE(epoch, 0u);
    b.Release(16);
    EXPECT_TRUE(c.WaitForRetry(8, 50, epoch));
    EXPECT_EQ(take(1, 0, 8), 1u);
    b.Release(8);
    b.Close();
    EXPECT_EQ(take(1, 0, 8), 2u);
    EXPECT_NE(epoch, 0u);
    a.Release(24);
    EXPECT_EQ(take(1, 0, 8), 0u);
    EXPECT_EQ(epoch, 0u);
    a.Release(8);
    c.Release(24);
    c.Close();
    a.Close();
    EXPECT_EQ(take(3, 0, 1), 3u);
    EXPECT_EQ(take(4, 0, 1), 3u);
    EXPECT_EQ(take(3, 3, 1), 3u);
    EXPECT_EQ(pool->used, 0u);
}

TEST(NativeReadPlan, NativeJettyReplacementKeepsOldCqChargesAndWakesBlockedSenders)
{
    auto pool = std::make_shared<ReadCredits::Pool>(32);
    ReadCredits a, failed, replacement;
    for (auto *lane : { &a, &failed, &replacement }) {
        lane->Configure(32, pool);
    }
    ReadCredits::Queues queues{ &a, &failed };
    uint64_t epoch = 0;
    ASSERT_EQ(ReadCredits::TryTakeLeast(queues, 2, { 0, 2, 1 }, 32, epoch), 1u);
    failed.Close();
    queues[1] = &replacement;
    ASSERT_EQ(ReadCredits::TryTakeLeast(queues, 2, { 0, 2, 0 }, 32, epoch), 0u);
    ASSERT_NE(epoch, 0u);
    auto waiter = std::async(std::launch::async, [&] { return a.WaitForRetry(32, 3000, epoch); });
    failed.AfterJettyDeleted();
    ASSERT_TRUE(waiter.get());
    ASSERT_EQ(ReadCredits::TryTakeLeast(queues, 2, { 1, 1, 0 }, 32, epoch), 1u);
    EXPECT_EQ(epoch, 0u);
    EXPECT_FALSE(failed.TryTake(1));
    replacement.Release(32);
    EXPECT_EQ(pool->used, 0u);
}

TEST(NativeReadPlan, CompactAndFoldButNeverBridgeGaps)
{
    std::vector<Span> spans{ { {}, 100, 8 }, { {}, 108, 16 }, { {}, 125, 7 }, { {}, 128, 3 } };
    Plan plan;
    ASSERT_TRUE(Build(spans, 9000, 34, 16, 2, 1, plan));
    EXPECT_TRUE(plan.rails[0].empty());
    const auto &pieces = plan.rails[1];
    ASSERT_EQ(pieces.size(), 4u);
    EXPECT_EQ(pieces[0].source, 1132u);
    EXPECT_EQ(pieces[0].size, 16u);
    EXPECT_EQ(pieces[1].source, 1148u);
    EXPECT_EQ(pieces[1].size, 8u);
    EXPECT_EQ(pieces[2].source, 1157u);
    EXPECT_EQ(pieces[2].destination, 9024u);
    EXPECT_EQ(pieces[3].destination, 9031u);
    EXPECT_EQ(pieces[3].source, 1160u);
}

TEST(NativeReadPlan, BoundsAndGenerationBeforePosting)
{
    std::vector<Span> spans{ { {}, 0, 4 }, { {}, 10, 8 } };
    Plan plan;
    EXPECT_FALSE(Build(spans, 8000, 11, 32, 1, 0, plan));
    EXPECT_FALSE(Build(spans, 8000, 12, 0, 1, 0, plan));
    EXPECT_FALSE(Build(spans, UINT64_MAX - 11, 12, 32, 1, 0, plan));
    EXPECT_FALSE(Build(spans, 8000, 12, 32, 0, 0, plan));
    EXPECT_FALSE(Build(spans, 8000, 12, 32, MAX_PACKED_RAILS + 1, 0, plan));
    spans[1].instanceId = "older";
    EXPECT_FALSE(Build(spans, 8000, 12, 32, 1, 0, plan));
    spans[1].instanceId = "epoch";
    spans[1].remote.peer.hostname = "someone-else";
    EXPECT_FALSE(Build(spans, 8000, 12, 32, 1, 0, plan));
    spans[1].remote.peer.hostname = "worker";
    spans[0].offset = UINT64_MAX;
    EXPECT_FALSE(Build(spans, 8000, 12, 32, 1, 0, plan));
    spans[0].offset = 0;
    spans[0].remote.data = UINT64_MAX;
    EXPECT_FALSE(Build(spans, 8000, 12, 32, 1, 0, plan));
    spans[0].remote.data = UINT64_MAX - spans[0].remote.base - 2;
    EXPECT_FALSE(Build(spans, 8000, 12, 32, 1, 0, plan));
}

TEST(NativeReadPlan, TwoRailsOutOfOrderManyChains)
{
    Plan plan;
    constexpr uint64_t total = 2 * STRIPE_THRESHOLD + 1;
    std::vector<Span> spans{ { {}, 12, total } };
    ASSERT_TRUE(Build(spans, 2048, total, 256, 2, 0, plan));
    EXPECT_EQ(plan.rails[1][0].source, 1044u + (total + 1) / 2);
    EXPECT_EQ(plan.rails[1][0].destination, 2048u + (total + 1) / 2);
    std::vector<uint8_t> covered(total);
    NativeReadStats stats;
    auto post = [&](size_t, const Piece *list, size_t n, Submitted &out) {
        ++stats.posts;
        out.count = n;
        for (size_t j = 0; j < n; ++j) {
            out.bytes += list[j].size;
            EXPECT_GE(list[j].destination, 2048u);
            EXPECT_EQ(list[j].source - 1044, list[j].destination - 2048);
            for (size_t k = 0; k < list[j].size; ++k) {
                ++covered.at(list[j].destination - 2048 + k);
            }
        }
        return Result{};
    };
    auto wait = [&](size_t, const Submitted &out, uint64_t &completed) {
        EXPECT_GE(stats.posts, 2u);
        for (size_t j = out.count; j > 0; --j) {
            EXPECT_EQ(out.Key(j - 1), out.firstId + j - 1);
            ++completed;
        }
        return Result{};
    };
    EXPECT_TRUE(Execute<Result>(plan, stats, post, wait).IsOk());
    EXPECT_EQ(stats.bytes, total);
    EXPECT_EQ(stats.wrs, 129u);
    EXPECT_EQ(stats.completed, stats.wrs);
    EXPECT_EQ(stats.posts, 5u);
    EXPECT_EQ(stats.rails, 2u);
    EXPECT_TRUE(stats.drained);
    EXPECT_EQ(std::count(covered.begin(), covered.end(), 1), static_cast<int64_t>(total));
}

TEST(NativeReadPlan, RejectSuffixDrainAllSubmittedAndQuarantineTimeout)
{
    Plan plan;
    for (size_t rail = 0; rail < 2; ++rail) {
        ASSERT_TRUE(plan.Add(rail, 100, 100, 900 + rail * 100, 80, 1));
    }
    for (bool timeout : { false, true }) {
        NativeReadStats stats;
        auto post = [&](size_t rail, const Piece *, size_t n, Submitted &out) {
            ++stats.posts;
            out.count = rail == 1 ? 2u : n;
            out.bytes = out.count;
            return Result{ rail == 0 };
        };
        size_t waits = 0;
        auto wait = [&](size_t rail, const Submitted &out, uint64_t &completed) {
            ++waits;
            bool failed = timeout && rail == 0;
            completed += out.count - size_t(failed);
            return Result{ !failed };
        };
        EXPECT_TRUE(Execute<Result>(plan, stats, post, wait).IsError());
        EXPECT_EQ(stats.posts, 2u);
        EXPECT_EQ(waits, 2u);
        EXPECT_EQ(stats.wrs, CHAIN + 2);
        EXPECT_EQ(stats.drained, !timeout);
        EXPECT_EQ(stats.railBytes[1], 2u);
    }
}

TEST(NativeReadPlan, SplitSmallBatchAndVaryDoorbellSize)
{
    Plan plan;
    std::vector<Span> spans{ { {}, 0, 100 } };
    ASSERT_TRUE(Build(spans, 5000, 100, 4, 2, 1, plan, 1));
    ASSERT_EQ(plan.rails[1].size(), 13u);
    ASSERT_EQ(plan.rails[0].size(), 13u);
    EXPECT_EQ(plan.rails[0].front().destination, 5050u);
    for (size_t depth : { 1, 7, 32 }) {
        NativeReadStats stats;
        auto post = [&](size_t, const Piece *list, size_t n, Submitted &out) {
            ++stats.posts;
            out.count = n;
            for (size_t i = 0; i < n; ++i) {
                out.bytes += list[i].size;
            }
            return Result{};
        };
        auto wait = [](size_t, const Submitted &out, uint64_t &completed) {
            completed += out.count;
            return Result{};
        };
        EXPECT_TRUE(Execute<Result>(plan, stats, post, wait, depth).IsOk());
        EXPECT_EQ(stats.wrs, 26u);
        EXPECT_EQ(stats.bytes, 100u);
        EXPECT_EQ(stats.posts, 2 * ((13 + depth - 1) / depth));
    }
}

struct MockSignal {
    explicit MockSignal(int) {}
    static inline int notifications = 0;
    void NotifyAll() { ++notifications; }
    Result WaitFor(std::chrono::milliseconds) { return { false }; }
};

using RouteGroup = CompletionGroup<MockSignal>;

struct RouteEvent {
    void NotifyAll() { ++notifications; }
    void SetLocalPortId(uint16_t id) { port = id; }
    void SetLocalPortChipId(uint32_t id) { chip = id; }
    void AttachReadGroup(const std::shared_ptr<RouteGroup> &value, size_t pos)
    {
        group = value;
        index = pos;
    }
    void AttachReadTrace(const std::shared_ptr<ChainTrace> &, size_t) {}
    std::shared_ptr<RouteGroup> group;
    size_t index = 0;
    uint32_t port = 0;
    uint32_t chip = 0;
    std::atomic<int> notifications{ 0 };
};

using Routes = ReadRoutes<RouteEvent, int, RouteGroup, ChainTrace>;
using Registration = Routes::Registration;

static auto ReadBytes(size_t index)
{
    return static_cast<uint32_t>(index + 100);
}

static auto MakeEvent(const std::shared_ptr<int> &, const Routes::Item &data, uint64_t created)
{
    EXPECT_EQ(created, 7U);
    EXPECT_GE(data.bytes, 100U);
    auto event = std::make_shared<RouteEvent>();
    event->port = data.port;
    event->chip = data.chip;
    return event;
}

TEST(NativeReadPlan, CompletionBlockSurvivesReusePeerReplacementAndPosterExit)
{
    std::shared_ptr<RouteGroup> retained;
    std::thread issuer([&] {
        Endpoint peer{ "sender", "epoch_a", 0, 0 };
        peer.lazyWake = true;
        auto first = RouteGroup::NewInBlock(128, peer);
        retained = RouteGroup::NewInBlock(64, peer);
        EXPECT_FALSE(first.owner_before(retained) || retained.owner_before(first));
        for (size_t n = 0; n < 20; ++n) {
            auto other = RouteGroup::NewInBlock(32, peer);
            other->CompleteMask(UINT32_MAX);
            EXPECT_TRUE(other->Ready());
        }
        peer.instanceId = "epoch_b";
        auto changed = RouteGroup::NewInBlock(32, peer);
        EXPECT_EQ(changed->Instance(), "epoch_b");
        EXPECT_FALSE(first->Ready());
    });
    issuer.join();
    EXPECT_EQ(retained->Address(), "sender");
    EXPECT_EQ(retained->Instance(), "epoch_a");
    EXPECT_FALSE(retained->Ready());
    retained->CompleteMask(UINT32_MAX);
    EXPECT_FALSE(retained->Ready());
    retained->CompleteMask(UINT32_MAX, 32);
    EXPECT_TRUE(retained->Success(64, 0));
}

TEST(NativeReadPlan, SegmentPinsAreBoundedAndRetainOnlyValidatedImports)
{
    auto owner = std::make_shared<uint64_t>(1);
    {
        SegmentPins<std::shared_ptr<uint64_t>, 2> pins;
        size_t lookups = 0;
        auto bind = [&](uint64_t key, auto &entry) {
            ++lookups;
            if (key == 7) {
                return false;
            }
            entry = owner;
            return true;
        };
        EXPECT_TRUE(pins.Bind(1, bind));
        EXPECT_FALSE(pins.Bind(7, bind));
        EXPECT_TRUE(pins.Bind(2, bind));
        EXPECT_TRUE(pins.Bind(1, bind));
        EXPECT_TRUE(pins.Bind(3, bind));
        EXPECT_FALSE(pins.Bind(7, bind));
        EXPECT_EQ(lookups, 5u);
        EXPECT_EQ(pins.Size(), 2u);
        EXPECT_EQ(owner.use_count(), 3);
        EXPECT_EQ(pins.Find(1)->get(), owner.get());
        EXPECT_FALSE(pins.Find(3));
        EXPECT_FALSE(pins.Find(7));
    }
    EXPECT_EQ(owner.use_count(), 1);
}

TEST(NativeReadPlan, FoldInterleavedChainsPublishesOnlyDistinctCompleteMasks)
{
    Routes routes(true);
    auto owner = std::make_shared<int>(1);
    auto a = std::make_shared<RouteGroup>(128);
    auto b = std::make_shared<RouteGroup>(79);
    auto trace = std::make_shared<ChainTrace>(128);
    ASSERT_EQ(routes.Insert(0, 128, owner, a, trace, 7, ReadBytes), Registration::REGISTERED);
    ASSERT_EQ(routes.Insert(128, 79, owner, b, nullptr, 7, ReadBytes), Registration::REGISTERED);
    std::vector<uint64_t> keys;
    for (size_t i = 0; i < 128; ++i) {
        keys.push_back((77 * i) % 128);
        if (i < 79) {
            keys.push_back(128 + (i == 65 ? 63 : i));
        }
    }
    std::unordered_set<uint64_t> legacy;
    uint64_t published = 0;
    auto fold = [&](bool fail) {
        return routes.DispatchFolded(keys.data(), keys.size(), PollTiming{ 3, 7 }, legacy, fail, published);
    };
    EXPECT_EQ(fold(true), 0U);
    EXPECT_EQ(trace->pending, 128U);
    EXPECT_FALSE(b->Ready());
    EXPECT_EQ(fold(false), 2U);
    EXPECT_EQ(published, 1U);
    EXPECT_EQ(trace->pending, 0U);
    EXPECT_TRUE(a->Success(128, 0));
    EXPECT_FALSE(b->Ready());
    EXPECT_TRUE(legacy.empty());
    keys.assign(10, 193);
    keys.push_back(Routes::CAPACITY * MAX_CHAIN + 127);
    EXPECT_EQ(fold(false), 2U);
    EXPECT_EQ(legacy, (std::unordered_set<uint64_t>{ Routes::CAPACITY * MAX_CHAIN + 127 }));
    EXPECT_TRUE(b->Success(79, 0));
    EXPECT_EQ(published, 2U);
    EXPECT_TRUE(routes.EraseChain(0, 128));
    EXPECT_TRUE(routes.EraseChain(128, 79));
}

TEST(NativeReadPlan, FoldLeavesOverflowPartialPostsAndFailedEventsRecoverable)
{
    Routes routes(true);
    auto owner = std::make_shared<int>(1);
    auto group = std::make_shared<RouteGroup>(64);
    ASSERT_EQ(routes.Insert(0, 64, owner, group, nullptr, 7, ReadBytes), Registration::REGISTERED);
    std::vector<uint64_t> keys;
    for (size_t i = 0; i < 64; ++i) {
        keys.push_back(i);
    }
    std::unordered_set<uint64_t> legacy;
    uint64_t published = 0;
    for (size_t i = 1; i <= 8; ++i) {
        keys.push_back(i * MAX_CHAIN);
    }
    EXPECT_EQ(routes.DispatchFolded(keys.data(), keys.size(), PollTiming{}, legacy, false, published), 0U);
    EXPECT_TRUE(legacy.empty());
    EXPECT_FALSE(group->Ready());
    keys[19] = 18;
    EXPECT_EQ(routes.DispatchFolded(keys.data(), 64, PollTiming{}, legacy, false, published), 1U);
    EXPECT_FALSE(group->Ready());
    EXPECT_EQ(published, 0U);
    keys[19] = 19;
    ASSERT_TRUE(routes.EraseChain(0, 64));
    group = std::make_shared<RouteGroup>(64);
    ASSERT_EQ(routes.Insert(0, 64, owner, group, nullptr, 7, ReadBytes), Registration::REGISTERED);
    ASSERT_TRUE(routes.Erase(60, 4));
    EXPECT_EQ(routes.DispatchFolded(keys.data(), 60, PollTiming{}, legacy, false, published), 1U);
    EXPECT_FALSE(group->Ready());
    EXPECT_EQ(published, 0U);
    ASSERT_TRUE(routes.EraseChain(0, 60));
    group = std::make_shared<RouteGroup>(64);
    ASSERT_EQ(routes.Insert(0, 64, owner, group, nullptr, 7, ReadBytes), Registration::REGISTERED);
    ASSERT_FALSE(routes.Dispatch(1, true, PollTiming{}));
    EXPECT_EQ(routes.DispatchFolded(keys.data(), 64, PollTiming{}, legacy, false, published), 1U);
    EXPECT_EQ(published, 0U);
    EXPECT_FALSE(group->Ready());
    std::shared_ptr<RouteEvent> event;
    EXPECT_TRUE(routes.Materialize(1, event, MakeEvent));
    event->group->Complete(event->index, true);
    EXPECT_TRUE(group->Ready());
    EXPECT_FALSE(group->Success(64, 0));
}

TEST(NativeReadPlan, ChainRouteKeepsSingleOwnerAndChecksEveryCqe)
{
    Routes routes(true);
    auto owner = std::make_shared<int>(4);
    constexpr uint64_t mask = (uint64_t{ 1 } << 40) - 1;
    std::atomic<uint64_t> sequence{ mask - 7 };
    uint64_t old = UINT64_MAX;
    for (size_t count : { 128U, 2U, 31U, 32U, 33U, 63U, 64U, 65U, 79U, 96U, 127U }) {
        auto group = std::make_shared<RouteGroup>(count, "", "", true);
        auto trace = std::make_shared<ChainTrace>(count);
        auto first = ReserveRouteIds(sequence, count, mask, true, true);
        if (old == UINT64_MAX) {
            EXPECT_EQ(first, 0U);
        }
        EXPECT_EQ(first % MAX_CHAIN, 0U);
        auto length = [](size_t) { return 584U; };
        EXPECT_EQ(routes.Insert(first + 32, count, owner, group, trace, 7, length), Registration::INVALID);
        ASSERT_EQ(routes.Insert(first, count, owner, group, trace, 7, length), Registration::REGISTERED);
        EXPECT_EQ(group.use_count(), 2);
        EXPECT_EQ(trace.use_count(), 2);
        EXPECT_EQ(routes.Size(), count);
        EXPECT_FALSE(routes.Contains(first + count));
        EXPECT_FALSE(routes.Dispatch(old, false, PollTiming{}));
        EXPECT_EQ(routes.Insert(first + Routes::CAPACITY * MAX_CHAIN, count, owner, group, trace, 7, length),
                  Registration::BUSY);
        std::vector<uint64_t> keys;
        for (size_t i = count; i > 1; --i) {
            keys.push_back(first + i - 1);
            keys.push_back(first + i - 1);
        }
        std::unordered_set<uint64_t> legacy;
        routes.DispatchBatch(keys.data(), keys.size(), PollTiming{ 2, 3 }, legacy, false);
        EXPECT_TRUE(legacy.empty());
        EXPECT_EQ(trace->pending, 1U);
        EXPECT_FALSE(group->Ready());
        ASSERT_TRUE(routes.Dispatch(first, false, PollTiming{ 4, 5 }));
        EXPECT_TRUE(group->Success(count, 0));
        EXPECT_EQ(trace->pending, 0U);
        EXPECT_TRUE(routes.EraseChain(first, count));
        EXPECT_EQ(routes.Size(), 0U);
        EXPECT_EQ(group.use_count(), 1);
        sequence = first + Routes::CAPACITY * MAX_CHAIN;
        old = first;
    }
}

TEST(NativeReadPlan, ChainRoutePreservesPartialPostAndFailureDiagnostics)
{
    Routes routes(true);
    auto owner = std::make_shared<int>(1);
    constexpr size_t accepted = 79;
    constexpr size_t bad = 65;
    for (bool fixed : { false, true }) {
        auto group = std::make_shared<RouteGroup>(MAX_CHAIN);
        auto length = [fixed](size_t i) { return fixed ? 584U : ReadBytes(i); };
        ASSERT_EQ(routes.Insert(0, MAX_CHAIN, owner, group, nullptr, 7, length), Registration::REGISTERED);
        EXPECT_TRUE(routes.Erase(accepted, MAX_CHAIN - accepted));
        EXPECT_FALSE(routes.Erase(64, 32));
        EXPECT_EQ(routes.Size(), accepted);
        EXPECT_FALSE(routes.Contains(accepted));
        EXPECT_FALSE(routes.Dispatch(accepted, false, PollTiming{}));
        std::shared_ptr<RouteEvent> event;
        auto make = [&](const auto &held, const auto &item, uint64_t created) {
            EXPECT_EQ(item.bytes, length(bad));
            return MakeEvent(held, item, created);
        };
        if (!fixed) {
            EXPECT_EQ(routes.ObservePort(bad, 4, 2), true);
            EXPECT_EQ(routes.ObservePort(bad, 5, 1), false);
        }
        ASSERT_TRUE(routes.Materialize(bad, event, make));
        EXPECT_EQ(event->index, bad);
        EXPECT_EQ(event->port, fixed ? UINT16_MAX : 4);
        EXPECT_EQ(event->chip, fixed ? UINT32_MAX : 2U);
        std::vector<uint64_t> ids(accepted);
        for (size_t i = 0; i < accepted; ++i) {
            ids[i] = i;
        }
        std::unordered_set<uint64_t> pending;
        ASSERT_TRUE(routes.DispatchRun(ids.data(), accepted, PollTiming{}, pending));
        EXPECT_EQ(pending.size(), 1U);
        EXPECT_EQ(pending.count(bad), 1U);
        EXPECT_FALSE(routes.Dispatch(bad, true, PollTiming{}));
        event->group->Complete(bad, true);
        EXPECT_FALSE(group->Success(accepted, 0));
        EXPECT_FALSE(group->Ready());
        EXPECT_TRUE(routes.EraseChain(0, accepted));
        EXPECT_EQ(routes.Size(), 0U);
    }
}

TEST(NativeReadPlan, ChainRouteDispatchSpansBlocksAndHandlesMixedChains)
{
    Routes routes(true);
    auto owner = std::make_shared<int>(4);
    auto a = std::make_shared<RouteGroup>(128);
    auto b = std::make_shared<RouteGroup>(128);
    ASSERT_EQ(routes.Insert(0, 128, owner, a, nullptr, 7, ReadBytes), Registration::REGISTERED);
    ASSERT_EQ(routes.Insert(128, 128, owner, b, nullptr, 7, ReadBytes), Registration::REGISTERED);
    std::array<uint64_t, 256> keys;
    for (size_t i = 0; i < keys.size(); ++i) {
        keys[i] = i;
    }
    std::unordered_set<uint64_t> pending;
    ASSERT_TRUE(routes.DispatchRun(keys.data() + 60, 128, PollTiming{}, pending));
    EXPECT_FALSE(a->Ready());
    EXPECT_FALSE(b->Ready());
    const uint64_t mixed[] = { 5, 6, 246, 3, 6, 254, 2, 7, 8 };
    routes.DispatchBatch(mixed, std::size(mixed), PollTiming{}, pending, false);
    ASSERT_TRUE(routes.DispatchRun(keys.data() + 188, 68, PollTiming{}, pending));
    EXPECT_FALSE(a->Ready());
    EXPECT_TRUE(b->Ready());
    ASSERT_TRUE(routes.DispatchRun(keys.data(), 60, PollTiming{}, pending));
    EXPECT_TRUE(pending.empty());
    EXPECT_TRUE(a->Ready());
    EXPECT_TRUE(routes.EraseChain(0, 128));
    EXPECT_TRUE(routes.EraseChain(128, 128));
}

TEST(NativeReadPlan, ChainRouteCanBeReusedAsTheLastCqeIsPublished)
{
    Routes routes(true);
    auto owner = std::make_shared<int>(7);
    constexpr auto stride = Routes::CAPACITY * MAX_CHAIN;
    std::array<uint64_t, MAX_CHAIN> ids;
    for (size_t round = 0; round < 16; ++round) {
        const auto first = round * 2 * stride;
        auto group = std::make_shared<RouteGroup>(MAX_CHAIN, "", "", true);
        auto trace = std::make_shared<ChainTrace>(MAX_CHAIN);
        ASSERT_EQ(routes.Insert(first, MAX_CHAIN, owner, group, trace, 7, ReadBytes), Registration::REGISTERED);
        for (size_t j = 0; j < ids.size(); ++j) {
            ids[j] = first + j;
        }
        auto high = std::async(std::launch::async, [&] {
            std::unordered_set<uint64_t> pending;
            EXPECT_TRUE(routes.ObservePort(first + 96, 4, 1).value_or(false));
            EXPECT_TRUE(routes.DispatchRun(ids.data() + 64, 64, PollTiming{}, pending));
            return pending.empty();
        });
        auto low = std::async(std::launch::async, [&] {
            std::unordered_set<uint64_t> pending;
            std::reverse(ids.begin(), ids.begin() + 64);
            routes.DispatchBatch(ids.data(), 64, PollTiming{}, pending, false);
            return pending.empty();
        });
        const auto stop = std::chrono::steady_clock::now() + std::chrono::seconds(2);
        while (!group->Ready() && std::chrono::steady_clock::now() < stop) {
            std::this_thread::yield();
        }
        ASSERT_TRUE(group->Success(MAX_CHAIN, 0));
        EXPECT_EQ(trace->pending, 0U);
        std::shared_ptr<RouteEvent> event;
        EXPECT_TRUE(routes.Materialize(first + 96, event, MakeEvent));
        ASSERT_TRUE(event);
        EXPECT_EQ(event->notifications, 1);
        EXPECT_EQ(event->port, 4U);
        EXPECT_EQ(event->index, 96U);
        ASSERT_TRUE(routes.EraseChain(first, MAX_CHAIN));
        auto next = std::make_shared<RouteGroup>(2);
        ASSERT_EQ(routes.Insert(first + stride, 2, owner, next, nullptr, 7, ReadBytes), Registration::REGISTERED);
        EXPECT_FALSE(routes.Dispatch(first, false, PollTiming{}));
        EXPECT_FALSE(routes.ObservePort(first, 5, 0).has_value());
        EXPECT_FALSE(next->Ready());
        EXPECT_TRUE(routes.EraseChain(first + stride, 2));
        EXPECT_TRUE(low.get());
        EXPECT_TRUE(high.get());
    }
}

TEST(NativeReadPlan, BoundedGroupSpinDoesNotArmOrAcknowledgeMissingCqes)
{
    CompletionGroup<MockSignal> group(64, "", "", true);
    group.CompleteMask(UINT32_MAX, 0);
    group.SpinUntilReady(64, 2);
    EXPECT_FALSE(group.Armed());
    EXPECT_FALSE(group.Ready());
    bool waited = false;
    CompletionGroup<MockSignal> missing(64, "", "", true);
    EXPECT_FALSE(missing.Success(64, 0, &waited));
    EXPECT_TRUE(waited);
    EXPECT_TRUE(missing.Armed());
    group.SpinUntilReady(32, 1000);
    EXPECT_FALSE(group.Success(32, 0));
    group.CompleteMask(UINT32_MAX, 32);
    group.SpinUntilReady(64, 32);
    EXPECT_TRUE(group.Success(64, 0));
    EXPECT_FALSE(group.Armed());
    EXPECT_FALSE(group.Success(64, -1));
}

TEST(NativeReadPlan, RouteIdsShareTheNormalSequenceWithoutOverlap)
{
    constexpr uint64_t width = uint64_t{ 1 } << 40;
    std::atomic<uint64_t> sequence{ width - 3 };
    EXPECT_EQ(ReserveRouteIds(sequence, 2), width);
    EXPECT_EQ(sequence.fetch_add(1), width + 2);
    auto claim = [&](bool grouped) {
        std::vector<uint64_t> ids;
        for (size_t i = 0; i < 1024; ++i) {
            auto count = grouped ? i % (MAX_CHAIN - 1) + 2 : 1;
            auto first = grouped ? ReserveRouteIds(sequence, count) : sequence.fetch_add(1);
            if (grouped) {
                EXPECT_EQ(first % ROUTE_WIDTH, 0U);
            }
            for (size_t j = 0; j < count; ++j) {
                ids.push_back((first + j) & (width - 1));
            }
        }
        return ids;
    };
    auto a = std::async(std::launch::async, claim, true);
    auto b = std::async(std::launch::async, claim, true);
    auto all = claim(false);
    for (auto *part : { &a, &b }) {
        auto items = part->get();
        all.insert(all.end(), items.begin(), items.end());
    }
    std::sort(all.begin(), all.end());
    EXPECT_EQ(std::adjacent_find(all.begin(), all.end()), all.end());
}

TEST(NativeReadPlan, WidePostsPreservePayloadWithoutExceedingBudget)
{
    Plan plan;
    for (size_t i = 0; i < 257; ++i) {
        ASSERT_TRUE(plan.Add(0, 1000, 1000 + i * 1024, 8000 + i * 584, 584, UINT32_MAX));
    }
    for (const auto chain : { 32U, 48U, 64U, 96U, 128U }) {
        const auto depth = plan.BoundedDepth(chain, 4, 256);
        ASSERT_EQ(plan.BoundedDepth(chain, 4, chain - 1), 0U);
        auto stats = RunReadPlan(plan, depth, 1, chain);
        EXPECT_EQ(stats.posts, (257 + chain - 1) / chain);
        EXPECT_EQ(stats.wrs, 257U);
        EXPECT_EQ(stats.completed, 257U);
        EXPECT_EQ(stats.bytes, 257 * 584U);
        EXPECT_LE(stats.peakOutstandingWrs, 256U);
        EXPECT_EQ(stats.chainLimit, chain);
    }
}

TEST(NativeReadPlan, JfcLayoutGuardsAndFanout)
{
    CompletionLayout layout;
    ASSERT_TRUE(layout.Configure(nullptr, true, true, 0));
    EXPECT_EQ(layout.shards, 1U);
    EXPECT_FALSE(layout.Configure("0", false, false, 8));
    EXPECT_FALSE(layout.Configure("9", false, false, 8));
    EXPECT_FALSE(layout.Configure("2", true, false, 2));
    EXPECT_FALSE(layout.Configure("2", false, true, 2));
    EXPECT_FALSE(layout.Configure("4", false, false, 2));
    for (uint32_t n = 1; n <= 8; ++n) {
        ASSERT_TRUE(layout.Configure(std::to_string(n).c_str(), false, false, 8));
        for (uint32_t i = 0; i < 8; ++i) {
            EXPECT_EQ(layout.Shard(i), i % n);
        }
    }
}

TEST(NativeReadPlan, CompletionRunRequiresEveryIdBeforePublication)
{
    Routes routes;
    auto owner = std::make_shared<int>(1);
    auto group = std::make_shared<RouteGroup>(128);
    auto trace = std::make_shared<ChainTrace>(128);
    const uint64_t first = 2 * ROUTE_WIDTH;
    ASSERT_EQ(routes.Insert(first, 128, owner, group, trace, 7, ReadBytes), Registration::REGISTERED);
    std::array<uint64_t, 128> keys;
    for (size_t i = 0; i < keys.size(); ++i) {
        keys[i] = first + i;
    }
    std::unordered_set<uint64_t> legacy;
    auto run = [&](size_t start, size_t n) {
        return routes.DispatchRun(keys.data() + start, n, PollTiming{ 1, 2 }, legacy);
    };
    EXPECT_FALSE(run(127, 1));
    keys[45] = keys[44];
    EXPECT_FALSE(run(0, 128));
    keys[45] = first + 45;
    std::swap(keys[13], keys[14]);
    EXPECT_FALSE(run(0, 128));
    std::swap(keys[13], keys[14]);
    EXPECT_EQ(trace->pending, 128U);
    EXPECT_TRUE(run(33, 64));
    EXPECT_TRUE(run(33, 64));
    EXPECT_TRUE(run(97, 31));
    EXPECT_EQ(trace->pending, 33U);
    EXPECT_FALSE(group->Ready());
    EXPECT_TRUE(run(0, 33));
    EXPECT_TRUE(group->Ready());
    EXPECT_EQ(trace->pending, 0U);
    EXPECT_TRUE(legacy.empty());
    EXPECT_TRUE(routes.EraseChain(first, 128));
    EXPECT_TRUE(run(0, 128));
    EXPECT_EQ(legacy.size(), 128U);
}

TEST(NativeReadPlan, CompletionShardsPollConcurrentlyAndIsolateErrors)
{
    struct Signal {
        explicit Signal(int) {}
        void NotifyAll() {}
        Result WaitFor(std::chrono::milliseconds) { return { false }; }
    };
    using G = CompletionGroup<Signal>;
    using Table = ReadRoutes<RouteEvent, int, G, ChainTrace>;
    Table routes;
    auto owner = std::make_shared<int>(1);
    std::vector<std::future<bool>> jobs;
    for (size_t i = 0; i < 8; ++i) {
        jobs.emplace_back(std::async(std::launch::async, [&, i] {
            std::array<uint64_t, 128> keys;
            std::unordered_set<uint64_t> legacy;
            for (size_t epoch = 0; epoch < 16; ++epoch) {
                const auto first = epoch * Table::CAPACITY * ROUTE_WIDTH + i * keys.size();
                for (size_t j = 0; j < keys.size(); ++j) {
                    keys[j] = first + j;
                }
                auto group = std::make_shared<G>(keys.size());
                if (routes.Insert(first, keys.size(), owner, group, nullptr, 7, ReadBytes)
                    != Table::Registration::REGISTERED) {
                    return false;
                }
                const bool failure = i == epoch % 8;
                if (!routes.DispatchRun(keys.data() + 64, 64, PollTiming{}, legacy) || group->Ready()) {
                    return false;
                }
                if (failure) {
                    routes.DispatchBatch(keys.data(), 64, PollTiming{}, legacy, true);
                    if (legacy.size() != 64 || group->Ready()) {
                        return false;
                    }
                    for (auto id : legacy) {
                        group->Complete(id - first, id == first);
                    }
                    legacy.clear();
                } else if (!routes.DispatchRun(keys.data(), 64, PollTiming{}, legacy)) {
                    return false;
                }
                if (!group->Ready() || group->Success(keys.size(), 0) == failure
                    || !routes.EraseChain(first, keys.size())) {
                    return false;
                }
            }
            return true;
        }));
    }
    for (auto &job : jobs) {
        EXPECT_TRUE(job.get());
    }
    EXPECT_EQ(routes.Size(), 0U);
}

TEST(NativeReadPlan, WideRouteUsesOneWaiterAndEveryDistinctCqe)
{
    Routes routes;
    auto owner = std::make_shared<int>(1);
    constexpr uint64_t base = Routes::CAPACITY * ROUTE_WIDTH - ROUTE_WIDTH;
    for (size_t count : { 33U, 48U, 64U, 65U, 96U, 127U, 128U }) {
        auto group = std::make_shared<RouteGroup>(count);
        auto trace = std::make_shared<ChainTrace>(count);
        MockSignal::notifications = 0;
        ASSERT_EQ(routes.Insert(base, count, owner, group, trace, 7, ReadBytes), Registration::REGISTERED);
        std::vector<uint64_t> cqes;
        for (size_t i = count; i > 0; --i) {
            if (i != 32) {
                cqes.push_back(base + i - 1);
                cqes.push_back(base + i - 1);
            }
        }
        std::unordered_set<uint64_t> legacy;
        routes.DispatchBatch(cqes.data(), cqes.size(), PollTiming{ 1, 2 }, legacy, false);
        EXPECT_TRUE(legacy.empty());
        EXPECT_FALSE(group->Ready());
        EXPECT_EQ(trace->pending, 1U);
        ASSERT_TRUE(routes.Dispatch(base + 31, false, PollTiming{ 3, 4 }));
        EXPECT_TRUE(group->Success(count, 0));
        EXPECT_FALSE(group->Success(count - 1, 0));
        EXPECT_EQ(MockSignal::notifications, 1);
        EXPECT_EQ(trace->pending, 0U);
        EXPECT_EQ(trace->poll.end, 4U);
        EXPECT_TRUE(routes.EraseChain(base, count));
        EXPECT_EQ(routes.Size(), 0U);
    }
}

TEST(NativeReadPlan, WideRouteRollsBackOnCollisionAndKeepsPartialPosts)
{
    Routes routes;
    auto owner = std::make_shared<int>(7);
    auto group = std::make_shared<RouteGroup>(MAX_CHAIN);
    const auto conflict = Routes::CAPACITY * ROUTE_WIDTH + 64;
    auto other = std::make_shared<RouteGroup>(2);
    ASSERT_EQ(routes.Insert(conflict, 2, owner, other, nullptr, 7, ReadBytes), Registration::REGISTERED);
    EXPECT_EQ(routes.Insert(0, MAX_CHAIN + 1, owner, group, nullptr, 7, ReadBytes), Registration::INVALID);
    EXPECT_EQ(routes.Insert(0, MAX_CHAIN, owner, group, nullptr, 7, ReadBytes), Registration::BUSY);
    EXPECT_EQ(routes.Size(), 2U);
    ASSERT_TRUE(routes.EraseChain(conflict, 2));
    ASSERT_EQ(routes.Insert(0, MAX_CHAIN, owner, group, nullptr, 7, ReadBytes), Registration::REGISTERED);
    constexpr size_t accepted = 73;
    for (size_t i = accepted; i < MAX_CHAIN; ++i) {
        ASSERT_TRUE(routes.Erase(i));
    }
    EXPECT_FALSE(routes.Dispatch(accepted, false, PollTiming{}));
    for (size_t i = 0; i < accepted; ++i) {
        ASSERT_TRUE(routes.Dispatch(i, false, PollTiming{}));
    }
    EXPECT_FALSE(group->Success(accepted, 0));
    std::shared_ptr<RouteEvent> late;
    ASSERT_TRUE(routes.Materialize(accepted - 1, late, MakeEvent));
    EXPECT_EQ(late->index, accepted - 1);
    EXPECT_EQ(late->notifications, 1);
    EXPECT_EQ(routes.Size(), accepted);
    EXPECT_TRUE(routes.EraseChain(0, accepted));
}

TEST(NativeReadPlan, WideRouteSurfacesErrorsInEveryPartition)
{
    Routes routes;
    auto owner = std::make_shared<int>(7);
    for (size_t bad : { 0U, 33U, 65U, 127U }) {
        auto group = std::make_shared<RouteGroup>(MAX_CHAIN, "", "", true);
        ASSERT_EQ(routes.Insert(0, MAX_CHAIN, owner, group, nullptr, 7, ReadBytes), Registration::REGISTERED);
        ASSERT_FALSE(routes.Dispatch(bad, true, PollTiming{}));
        std::shared_ptr<RouteEvent> failed;
        ASSERT_TRUE(routes.Materialize(bad, failed, MakeEvent));
        ASSERT_EQ(failed->index, bad);
        failed->group->Complete(failed->index, true);
        for (size_t i = 0; i < MAX_CHAIN; ++i) {
            if (i != bad) {
                ASSERT_TRUE(routes.Dispatch(i, false, PollTiming{}));
            }
        }
        EXPECT_TRUE(group->Ready());
        EXPECT_FALSE(group->Success(MAX_CHAIN, 0));
        EXPECT_TRUE(routes.EraseChain(0, MAX_CHAIN));
    }
}

TEST(NativeReadPlan, WideIdsDoNotSplitAtProviderGenerationBoundary)
{
    constexpr uint64_t generation = uint64_t{ 1 } << 40;
    std::atomic<uint64_t> sequence{ generation - 128 };
    EXPECT_EQ(ReserveRouteIds(sequence, 128, generation - 1), generation - 128);
    EXPECT_EQ(ReserveRouteIds(sequence, 64, generation - 1), 0U);
    sequence = generation - 64;
    EXPECT_EQ(ReserveRouteIds(sequence, 65, generation - 1), 0U);
    EXPECT_EQ(sequence.load(), generation + 65);
    EXPECT_EQ(ReserveRouteIds(sequence, 2, generation - 1), 96U);
    EXPECT_EQ(ReserveRouteIds(sequence, 2, generation - 1, false), 98U);
    sequence = generation - 1;
    EXPECT_EQ(ReserveRouteIds(sequence, 2, generation - 1, false), 0U);
}

TEST(NativeReadPlan, RoutesPublishOnceAndRejectCollisionsAndStaleTags)
{
    Routes routes;
    MockSignal::notifications = 0;
    auto owner = std::make_shared<int>(3);
    auto group = std::make_shared<RouteGroup>(CHAIN);
    auto trace = std::make_shared<ChainTrace>(CHAIN);
    constexpr uint64_t next = Routes::CAPACITY * ROUTE_WIDTH;
    constexpr PollTiming poll{ 10, 11 };
    ASSERT_EQ(routes.Insert(0, CHAIN, owner, group, trace, 7, ReadBytes), Registration::REGISTERED);
    ASSERT_EQ(routes.Insert(0, 2, owner, group, trace, 7, ReadBytes), Registration::INVALID);
    ASSERT_EQ(routes.Insert(1, 2, owner, group, trace, 7, ReadBytes), Registration::INVALID);
    ASSERT_EQ(routes.Insert(next, 2, owner, group, trace, 7, ReadBytes), Registration::BUSY);
    EXPECT_FALSE(routes.Dispatch(next, false, poll));
    EXPECT_FALSE(routes.Erase(next, CHAIN));
    for (size_t i = CHAIN - 1; i > 0; --i) {
        EXPECT_TRUE(routes.Dispatch(i, false, poll));
        EXPECT_TRUE(routes.Dispatch(i, false, poll));
    }
    EXPECT_FALSE(group->Success(CHAIN, 0));
    EXPECT_EQ(MockSignal::notifications, 0);
    EXPECT_TRUE(routes.Dispatch(0, false, poll));
    EXPECT_TRUE(group->Success(CHAIN, 0));
    EXPECT_EQ(trace->pending, 0U);
    EXPECT_EQ(MockSignal::notifications, 1);
    EXPECT_TRUE(routes.Erase(0, CHAIN));
    EXPECT_EQ(routes.Size(), 0U);
    auto replacement = std::make_shared<RouteGroup>(2);
    ASSERT_EQ(routes.Insert(next, 2, owner, replacement, nullptr, 7, ReadBytes), Registration::REGISTERED);
    EXPECT_FALSE(routes.Dispatch(0, false, poll));
    EXPECT_FALSE(routes.Contains(next + 2));
    EXPECT_FALSE(replacement->Success(2, 0));
    EXPECT_TRUE(routes.Erase(next, 2));
}

TEST(NativeReadPlan, BatchedCqeDispatchPreservesMixedKeysAndFailureFallback)
{
    Routes routes;
    MockSignal::notifications = 0;
    auto owner = std::make_shared<int>(3);
    auto a = std::make_shared<RouteGroup>(4);
    auto b = std::make_shared<RouteGroup>(2);
    auto trace = std::make_shared<ChainTrace>(4);
    ASSERT_EQ(routes.Insert(0, 4, owner, a, trace, 7, ReadBytes), Registration::REGISTERED);
    ASSERT_EQ(routes.Insert(32, 2, owner, b, nullptr, 7, ReadBytes), Registration::REGISTERED);
    std::shared_ptr<RouteEvent> individual;
    ASSERT_TRUE(routes.Materialize(33, individual, MakeEvent));
    std::unordered_set<uint64_t> legacy;
    uint64_t keys[]{ 3, 7, 0, 0, 33, 32, 33, 2, 1, 64 };
    routes.DispatchBatch(keys, std::size(keys), PollTiming{ 7, 8 }, legacy, true);
    EXPECT_EQ(legacy.size(), 8U);
    EXPECT_EQ(MockSignal::notifications, 0);
    EXPECT_FALSE(a->Success(4, 0));
    legacy.clear();
    routes.DispatchBatch(keys, std::size(keys), PollTiming{ 7, 8 }, legacy, false);
    EXPECT_EQ(legacy, (std::unordered_set<uint64_t>{ 7, 33, 64 }));
    EXPECT_TRUE(a->Success(4, 0));
    EXPECT_EQ(trace->pending, 0U);
    EXPECT_EQ(trace->poll.end, 8U);
    EXPECT_FALSE(b->Success(2, 0));
    EXPECT_EQ(MockSignal::notifications, 1);
    ASSERT_FALSE(routes.Dispatch(33, true, PollTiming{ 8, 9 }));
    individual->NotifyAll();
    individual->group->Complete(individual->index, true);
    EXPECT_FALSE(b->Success(2, 0));
    EXPECT_EQ(MockSignal::notifications, 2);
    EXPECT_TRUE(routes.Erase(0, 4));
    EXPECT_TRUE(routes.Erase(32, 2));
}

TEST(NativeReadPlan, RoutesPartialPostReplaysEarlyCqeAndRetainsLateItem)
{
    Routes routes;
    auto owner = std::make_shared<int>(3);
    auto group = std::make_shared<RouteGroup>(6);
    constexpr PollTiming poll{ 10, 11 };
    ASSERT_EQ(routes.Insert(64, 6, owner, group, nullptr, 7, ReadBytes), Registration::REGISTERED);
    ASSERT_TRUE(routes.Erase(67, 3));
    EXPECT_FALSE(routes.Dispatch(67, false, poll));
    EXPECT_FALSE(routes.Erase(64, 6));
    EXPECT_FALSE(group->Success(3, 0));
    EXPECT_TRUE(routes.ObservePort(64, 10, 11).value());
    EXPECT_FALSE(routes.ObservePort(64, 11, 12).value());
    EXPECT_TRUE(routes.Dispatch(64, false, poll));
    std::shared_ptr<RouteEvent> ready, failed, late;
    ASSERT_TRUE(routes.Materialize(64, ready, MakeEvent));
    EXPECT_EQ(ready->notifications.load(), 1);
    EXPECT_EQ(ready->port, 10U);
    EXPECT_EQ(ready->chip, 11U);
    EXPECT_TRUE(routes.Erase(64));
    EXPECT_FALSE(routes.Dispatch(65, true, poll));
    ASSERT_TRUE(routes.Materialize(65, failed, MakeEvent));
    EXPECT_EQ(failed->notifications.load(), 0);
    failed->NotifyAll();
    failed->group->Complete(failed->index, true);
    EXPECT_TRUE(routes.Dispatch(65, true, poll));
    EXPECT_TRUE(routes.Erase(65));
    ASSERT_TRUE(routes.Materialize(66, late, MakeEvent));
    EXPECT_EQ(routes.Size(), 1U);
    EXPECT_TRUE(routes.ObservePort(66, 12, 13).value());
    EXPECT_EQ(late->port, 12U);
    EXPECT_FALSE(routes.Dispatch(66, false, poll));
    std::shared_ptr<RouteEvent> same;
    ASSERT_TRUE(routes.Materialize(66, same, MakeEvent));
    EXPECT_EQ(late, same);
    EXPECT_EQ(late->notifications.load(), 0);
    EXPECT_TRUE(routes.Erase(66));
    late->NotifyAll();
    late->group->Complete(late->index, false);
    EXPECT_FALSE(group->Success(6, 0));
    EXPECT_EQ(routes.Size(), 0U);
}

TEST(NativeReadPlan, RoutesPromoteRacingCqeWithoutLostOrDuplicateWake)
{
    Routes routes;
    auto owner = std::make_shared<int>(3);
    auto group = std::make_shared<RouteGroup>(CHAIN);
    ASSERT_EQ(routes.Insert(0, CHAIN, owner, group, nullptr, 7, ReadBytes), Registration::REGISTERED);
    std::array<std::shared_ptr<RouteEvent>, CHAIN> waiters;
    std::thread poll([&] {
        for (size_t i = 0; i < CHAIN; ++i) {
            if (routes.Dispatch(i, false, PollTiming{ 10, 11 })) {
                continue;
            }
            std::shared_ptr<RouteEvent> event;
            ASSERT_TRUE(routes.Materialize(i, event, MakeEvent));
            event->NotifyAll();
            event->group->Complete(event->index, false);
        }
    });
    for (size_t i = CHAIN; i > 0; --i) {
        EXPECT_TRUE(routes.Materialize(i - 1, waiters[i - 1], MakeEvent));
    }
    poll.join();
    for (const auto &event : waiters) {
        ASSERT_NE(event, nullptr);
        EXPECT_EQ(event->notifications.load(), 1);
    }
    EXPECT_TRUE(group->Success(CHAIN, 0));
    EXPECT_TRUE(routes.Erase(0, CHAIN));
}

TEST(NativeReadPlan, CqeMaskToleratesReorderingButRejectsLossAndFailedWr)
{
    MockSignal::notifications = 0;
    CompletionGroup<MockSignal> group(CHAIN);
    for (size_t i = CHAIN; i > 1; --i) {
        group.Complete(i - 1, false);
    }
    group.Complete(31, false);
    EXPECT_FALSE(group.Success(CHAIN, 0));
    EXPECT_EQ(MockSignal::notifications, 0);
    group.Complete(0, false);
    EXPECT_TRUE(group.Success(CHAIN, 0));
    EXPECT_FALSE(group.Success(CHAIN - 1, 0));
    EXPECT_EQ(MockSignal::notifications, 1);
    CompletionGroup<MockSignal> errors(CHAIN);
    for (size_t i = 0; i < CHAIN; ++i) {
        errors.Complete(i, i == CHAIN - 1);
    }
    EXPECT_FALSE(errors.Success(CHAIN, 1));
    EXPECT_EQ(MockSignal::notifications, 2);
}

struct AsyncSignal {
    explicit AsyncSignal(int) {}
    void NotifyAll() { ready.set_value(); }
    Result WaitFor(std::chrono::milliseconds timeout)
    {
        return { ready.get_future().wait_for(timeout) == std::future_status::ready };
    }
    std::promise<void> ready;
};

TEST(NativeReadPlan, LazyWakeSkipsIdleNotificationsAndKeepsAllErrorBits)
{
    MockSignal::notifications = 0;
    CompletionGroup<MockSignal> group(CHAIN, {}, {}, true);
    group.CompleteMask(0x7fffffff);
    group.CompleteMask(0x7fffffff);
    EXPECT_FALSE(group.Ready());
    group.Complete(31, false);
    EXPECT_TRUE(group.Success(CHAIN, 0));
    EXPECT_FALSE(group.Armed());
    EXPECT_EQ(MockSignal::notifications, 0);
    for (size_t bad : { 0, 31 }) {
        CompletionGroup<MockSignal> failure(CHAIN, {}, {}, true);
        failure.Complete(bad, true);
        failure.CompleteMask(UINT32_MAX);
        EXPECT_TRUE(failure.Ready());
        EXPECT_FALSE(failure.Success(CHAIN, 1));
        EXPECT_FALSE(failure.Success(CHAIN - 1, 1));
    }
    CompletionGroup<MockSignal> late(CHAIN, {}, {}, true);
    EXPECT_FALSE(late.Success(CHAIN, 0));
    EXPECT_TRUE(late.Armed());
    late.CompleteMask(UINT32_MAX);
    late.CompleteMask(UINT32_MAX);
    EXPECT_EQ(MockSignal::notifications, 1);
    EXPECT_TRUE(late.Success(CHAIN, 0));
}

TEST(NativeReadPlan, LazyWakeCannotLoseConcurrentFinalCqe)
{
    for (size_t i = 0; i < 32; ++i) {
        CompletionGroup<AsyncSignal> group(CHAIN, {}, {}, true);
        group.CompleteMask(0x7fffffff);
        auto waiter = std::async(std::launch::async, [&] { return group.Success(CHAIN, 1000); });
        if (i == 0) {
            const auto until = std::chrono::steady_clock::now() + std::chrono::milliseconds(500);
            while (!group.Armed() && std::chrono::steady_clock::now() < until) {
                std::this_thread::yield();
            }
            EXPECT_TRUE(group.Armed());
        }
        group.Complete(31, false);
        group.CompleteMask(UINT32_MAX);
        EXPECT_TRUE(waiter.get());
    }
}

TEST(NativeReadPlan, WaitOnceForConcurrentCompletions)
{
    for (size_t count : { CHAIN, MAX_CHAIN }) {
        CompletionGroup<AsyncSignal> group(count);
        auto poll = [&](size_t first) {
            for (size_t i = first; i < count; i += 2) {
                group.Complete(i, false);
            }
        };
        std::thread even(poll, 0);
        std::thread odd(poll, 1);
        EXPECT_TRUE(group.Success(count, 5000));
        even.join();
        odd.join();
        EXPECT_TRUE(group.Success(count, 0));
    }
}

TEST(NativeReadPlan, ReadScatterOnlyFoldsContiguousSourceWithinRegisteredSegment)
{
    Piece items[] = { { 100, 200, 9000, 8 }, { 100, 208, 7300, 12 }, { 100, 220, 7500, 4 },
                      { 100, 225, 9980, 8 } };
    EXPECT_EQ(ScatterCount(items, 4, 6, 32), 3u);
    EXPECT_EQ(ScatterCount(items, 4, 2, 32), 2u);
    EXPECT_EQ(ScatterCount(items, 4, 6, 20), 2u);
    EXPECT_EQ(ScatterCount(items, 4, 1, 20), 1u);
    items[1].segment = 208;
    EXPECT_EQ(ScatterCount(items, 4, 6, 32), 1u);
}

TEST(NativeReadPlan, PipelineDrainsPreviousChainsAfterPartialPost)
{
    Plan plan;
    for (size_t rail = 0; rail < 2; ++rail) {
        ASSERT_TRUE(plan.Add(rail, 100, 100, 900 + rail * 100, 80, 1));
    }
    for (bool failed : { false, true }) {
        NativeReadStats stats;
        size_t waits = 0;
        auto post = [&](size_t rail, const Piece *, size_t n, Submitted &out) {
            ++stats.posts;
            EXPECT_EQ(rail, (stats.posts - 1) % 2);
            bool reject = failed && stats.posts == 4;
            out.count = reject ? 3u : n;
            out.bytes = out.count;
            out.dstSges = out.count;
            return Result{ !reject };
        };
        auto wait = [&](size_t rail, const Submitted &out, uint64_t &completed) {
            EXPECT_EQ(rail, waits % 2);
            EXPECT_GE(stats.posts, 4u);
            ++waits;
            completed += out.count;
            return Result{};
        };
        EXPECT_EQ(Execute<Result>(plan, stats, post, wait, 16, 3).IsError(), failed);
        EXPECT_EQ(waits, failed ? 4u : 10u);
        EXPECT_EQ(stats.bytes, failed ? 51u : 160u);
        EXPECT_EQ(stats.dstSges, stats.bytes);
        EXPECT_EQ(stats.completed, stats.wrs);
        EXPECT_TRUE(stats.drained);
    }
}

TEST(NativeReadPlan, RefillReusesOneSlotBeforeWaveDrains)
{
    Plan plan;
    ASSERT_TRUE(plan.Add(0, 100, 100, 500, 67, 1));
    for (bool refill : { false, true }) {
        NativeReadStats stats;
        size_t waits = 0;
        auto post = [&](size_t, const Piece *p, size_t n, Submitted &out) {
            EXPECT_EQ(n, 1u);
            EXPECT_LT(stats.posts - waits, 3u);
            if (++stats.posts == 4) {
                EXPECT_EQ(waits, refill ? 1u : 3u);
            }
            out.count = n;
            out.firstId = p->destination;
            return Result{};
        };
        auto wait = [&](size_t, const Submitted &out, uint64_t &completed) {
            EXPECT_EQ(out.firstId, 500 + waits++);
            completed += out.count;
            return Result{};
        };
        ASSERT_TRUE(Execute<Result>(plan, stats, post, wait, 1, 3, refill).IsOk());
        EXPECT_EQ(waits, 67u);
        EXPECT_TRUE(stats.drained);
    }
}

TEST(NativeReadPlan, RefillStopsAfterFirstFailedWaitAndReapsEveryPostedPrefix)
{
    Plan plan;
    ASSERT_TRUE(plan.Add(0, 100, 100, 500, 31, 1));
    ASSERT_TRUE(plan.Add(1, 100, 100, 600, 9, 1));
    NativeReadStats stats;
    size_t waits = 0;
    auto post = [&](size_t, const Piece *, size_t n, Submitted &out) {
        ++stats.posts;
        out.count = n;
        return Result{};
    };
    auto wait = [&](size_t, const Submitted &out, uint64_t &completed) {
        ++waits;
        completed += out.count - size_t(waits == 2);
        return Result{ waits != 2 };
    };
    EXPECT_TRUE(Execute<Result>(plan, stats, post, wait, 4, 2, true).IsError());
    EXPECT_EQ(stats.posts, 5u);
    EXPECT_EQ(waits, stats.posts);
    EXPECT_FALSE(stats.drained);
    EXPECT_EQ(stats.wrs, 20u);
    EXPECT_EQ(stats.completed, 19u);
}

TEST(NativeReadPlan, SaturationDrainsOwnChainsBeforeSleepingAndNeverRepostsAReceivedPrefix)
{
    Plan plan;
    ASSERT_TRUE(plan.Add(0, 100, 100, 500, 8, 1));
    NativeReadStats stats;
    size_t waits = 0;
    auto post = [&](size_t, const Piece *p, size_t n, Submitted &out) {
        if (stats.posts - waits == 2) {
            EXPECT_TRUE(out.canDrain);
            out.blockedCredits = n;
            return Result{ false };
        }
        EXPECT_EQ(p->destination, 500 + stats.posts);
        ++stats.posts;
        out.count = n;
        return Result{};
    };
    auto wait = [&](size_t, const Submitted &out, uint64_t &completed) {
        ++waits;
        completed += out.count;
        return Result{};
    };
    EXPECT_TRUE(Execute<Result>(plan, stats, post, wait, 1, 4).IsOk());
    EXPECT_EQ(stats.posts, 8u);
    EXPECT_EQ(waits, 8u);
    EXPECT_EQ(stats.creditStalls, 6u);
    EXPECT_TRUE(stats.drained);
}

TEST(NativeReadPlan, InitialSubmissionsAcrossThreadsUseAllRails)
{
    RailCursor cursor;
    std::vector<std::future<size_t>> jobs;
    for (size_t i = 0; i < 16; ++i) {
        jobs.emplace_back(std::async(std::launch::async, [&] {
            EXPECT_EQ(cursor.Next(1), 0u);
            return cursor.Next(4);
        }));
    }
    std::array<size_t, 4> counts{};
    for (auto &job : jobs) {
        ++counts.at(job.get());
    }
    for (auto value : counts) {
        EXPECT_EQ(value, 4u);
    }
}

TEST(NativeReadPlan, EarlyReservationReturnsOnlyUnpostedCreditsAndEvents)
{
    for (size_t created : { 0U, 7U, 32U }) {
        for (size_t accepted : { size_t{ 0 }, created / 2, created }) {
            Submitted work;
            work.credits = std::make_shared<ReadCredits>();
            std::vector<uint64_t> erased;
            {
                UnpostedRead pending(work, [&](uint64_t id) { erased.push_back(id); });
                ASSERT_TRUE(work.credits->TryTake(CHAIN));
                pending.reserved = CHAIN;
                work.firstId = 100;
                pending.created = created;
                work.count = accepted;
            }
            EXPECT_EQ(erased.size(), created - accepted);
            for (size_t i = 0; i < erased.size(); ++i) {
                EXPECT_EQ(erased[i], 100 + accepted + i);
            }
            EXPECT_TRUE(work.credits->TryTake(ReadCredits::LIMIT - accepted));
            EXPECT_FALSE(work.credits->TryTake(1));
            work.credits->Release(ReadCredits::LIMIT);
        }
    }
    Submitted blocked;
    UnpostedRead nothing(blocked, [](uint64_t) { ADD_FAILURE() << "no accepted or registered event"; });
}

TEST(NativeReadPlan, AdmissionIsBoundedPerJettyAndUnknownCompletionsStayCharged)
{
    ReadCredits a;
    ReadCredits b;
    ASSERT_TRUE(a.TryTake(ReadCredits::LIMIT));
    ASSERT_FALSE(a.TryTake(1));
    ASSERT_TRUE(b.TryTake(CHAIN));
    EXPECT_FALSE(a.WaitForRetry(1, 1));
    auto waiter = std::async(std::launch::async, [&] {
        return a.WaitForRetry(CHAIN, 5000) && a.TryTake(CHAIN);
    });
    a.Release(CHAIN);
    ASSERT_TRUE(waiter.get());
    a.Release(ReadCredits::LIMIT - 1);
    EXPECT_FALSE(a.TryTake(ReadCredits::LIMIT));
    EXPECT_TRUE(a.TryTake(ReadCredits::LIMIT - 1));
    a.Release(ReadCredits::LIMIT);
    b.Release(CHAIN);
    b.Close();
    EXPECT_FALSE(b.TryTake(1));
    EXPECT_TRUE(b.WaitForRetry(1, 1));
}

TEST(NativeReadPlan, ContendingCallersMakeProgressWithinCapacity)
{
    ReadCredits credits;
    std::vector<std::future<bool>> jobs;
    std::atomic<size_t> live{ 0 };
    for (size_t i = 0; i < 8; ++i) {
        jobs.emplace_back(std::async(std::launch::async, [&] {
            for (size_t j = 0; j < 128; ++j) {
                while (!credits.TryTake(CHAIN)) {
                    if (!credits.WaitForRetry(CHAIN, 5000)) {
                        return false;
                    }
                }
                EXPECT_LE(live.fetch_add(CHAIN) + CHAIN, ReadCredits::LIMIT);
                std::this_thread::yield();
                live.fetch_sub(CHAIN);
                credits.Release(CHAIN);
            }
            return true;
        }));
    }
    for (auto &job : jobs) {
        EXPECT_TRUE(job.get());
    }
    EXPECT_EQ(live.load(), 0u);
    EXPECT_TRUE(credits.TryTake(ReadCredits::LIMIT));
}

TEST(NativeReadPlan, GroupRetainsPeerIdentityAcrossSlotReuse)
{
    std::string address(96, 'a');
    std::string instance(96, 'b');
    auto posted = std::make_shared<CompletionGroup<MockSignal>>(CHAIN, address, instance);
    auto late = posted;
    address.clear();
    instance.clear();
    posted.reset();
    EXPECT_EQ(late->Address(), std::string(96, 'a'));
    EXPECT_EQ(late->Instance(), std::string(96, 'b'));
}

struct IndexedEvent {
    explicit IndexedEvent(uint64_t key) : id(key) {}
    IndexedEvent(const IndexedEvent &) = delete;
    uint64_t GetRequestId() { return id; }
    uint64_t id;
};

using Block = EventBlock<IndexedEvent>;
static auto MakeBlock(const uint64_t *keys, size_t count)
{
    auto block = std::make_shared<Block>(count);
    for (size_t i = 0; i < count; ++i) {
        (*block)[i].emplace(keys[i]);
    }
    return block;
}

TEST(NativeReadPlan, DirectEventsRejectCollisionWithoutPublishingAPrefix)
{
    DirectEvents<IndexedEvent> events;
    constexpr uint64_t wrap = uint64_t{ 1 } << 40;
    uint64_t keys[]{ wrap - 1, 0, 1 };
    uint64_t conflict[]{ 4094, 4095, 4096 };
    ASSERT_TRUE(events.TryInsert(keys, 3, MakeBlock(keys, 3)));
    EXPECT_FALSE(events.TryInsert(conflict, 3, MakeBlock(conflict, 3)));
    EXPECT_FALSE(events.Erase(conflict + 1, 2));
    EXPECT_EQ(events.Size(), 3U);
    std::shared_ptr<IndexedEvent> alias;
    for (const auto &id : conflict) {
        EXPECT_FALSE(events.Find(id, alias));
    }
    ASSERT_TRUE(events.Erase(keys, 3));
    ASSERT_TRUE(events.TryInsert(conflict, 3, MakeBlock(conflict, 3)));
    EXPECT_FALSE(events.Erase(keys, 3));
    EXPECT_TRUE(events.Find(conflict[1], alias));
    EXPECT_TRUE(events.Erase(conflict, 3));
    EXPECT_EQ(events.Size(), 0U);
}

TEST(NativeReadPlan, IndexedPartialPostKeepsAcceptedPrefixUntilLatePollerReleasesIt)
{
    DirectEvents<IndexedEvent> events;
    uint64_t keys[]{ 63, 64, 65, 66 };
    auto batch = MakeBlock(keys, 4);
    std::weak_ptr<Block> lifetime(batch);
    ASSERT_TRUE(events.TryInsert(keys, 4, batch));
    batch.reset();
    ASSERT_TRUE(events.Erase(keys + 2, 2));
    ASSERT_EQ(events.Size(), 2U);
    std::promise<void> polled, resume;
    auto task = std::async(std::launch::async, [&] {
        std::shared_ptr<IndexedEvent> alias;
        bool ok = events.Find(keys[1], alias);
        polled.set_value();
        resume.get_future().wait();
        return ok && alias->GetRequestId() == keys[1];
    });
    polled.get_future().wait();
    EXPECT_FALSE(events.Erase(keys, 4));
    EXPECT_TRUE(events.Erase(keys, 1));
    EXPECT_TRUE(events.Erase(keys + 1, 1));
    EXPECT_EQ(events.Size(), 0U);
    EXPECT_FALSE(lifetime.expired());
    resume.set_value();
    EXPECT_TRUE(task.get());
    EXPECT_TRUE(lifetime.expired());
}

TEST(NativeReadPlan, DirectEventsConcurrentProducersDoNotSplitAChain)
{
    DirectEvents<IndexedEvent> events;
    uint64_t first[]{ 4095, 4096, 4097 };
    uint64_t second[]{ 8190, 8191, 8192 };
    std::promise<void> ready;
    auto start = ready.get_future().share();
    auto claim = [&](const uint64_t *keys) {
        auto block = MakeBlock(keys, 3);
        start.wait();
        return events.TryInsert(keys, 3, block);
    };
    auto a = std::async(std::launch::async, claim, first);
    auto b = std::async(std::launch::async, claim, second);
    ready.set_value();
    const bool won = a.get();
    ASSERT_NE(won, b.get());
    EXPECT_EQ(events.Size(), 3U);
    EXPECT_FALSE(events.Erase(won ? second : first, 3));
    EXPECT_TRUE(events.Erase(won ? first : second, 3));
    EXPECT_EQ(events.Size(), 0U);
}

TEST(NativeReadPlan, DirectEventsUseContiguousIdsWithoutCopyingAnIdList)
{
    DirectEvents<IndexedEvent> events;
    uint64_t keys[]{ 4095, 4096, 4097 };
    auto block = MakeBlock(keys, 3);
    EXPECT_FALSE(events.TryInsertRange(4095, 65, block));
    ASSERT_TRUE(events.TryInsertRange(4095, 3, block));
    EXPECT_FALSE(events.EraseRange(4095 + 4096, 3));
    EXPECT_EQ(events.Size(), 3U);
    EXPECT_TRUE(events.EraseRange(4095, 3));
    EXPECT_EQ(events.Size(), 0U);
}

TEST(NativeReadPlan, DirectEventsValidateBoundariesBeforePublishing)
{
    DirectEvents<IndexedEvent> events;
    uint64_t keys[]{ 62, 64 };
    EXPECT_FALSE(events.TryInsert(keys, 2, MakeBlock(keys, 2)));
    EXPECT_FALSE(events.Erase(keys, 2));
    EXPECT_FALSE(events.Erase(nullptr, 0));
    EXPECT_FALSE(events.Erase(keys, 65));
    ++keys[0];
    auto block = MakeBlock(keys, 2);
    (*block)[1].reset();
    EXPECT_FALSE(events.TryInsert(keys, 2, block));
    EXPECT_EQ(events.Size(), 0U);
}

TEST(NativeReadPlan, TraceUsesLastDistinctCqeAndOnlyAfterDrain)
{
    ChainTrace chain(3);
    chain.Complete(2, { 1, 2 });
    chain.Complete(0, { 2, 3 });
    chain.Complete(2, { 3, 4 });
    EXPECT_NE(chain.pending, 0U);
    EXPECT_EQ(chain.notify, 0U);
    BatchTrace result;
    chain.postBegin = 1;
    chain.postEnd = 2;
    chain.eventBlocks = 1;
    chain.eventEntries = 3;
    chain.wrMetricSamples = 3;
    chain.eventBuildNs = 50;
    result.Observe(chain, 3, 100);
    EXPECT_EQ(result.eventBlocks, 0U);
    EXPECT_EQ(result.chains, 0U);
    chain.Complete(1, { 6, 7 });
    chain.Complete(0, { 8, 9 });
    ASSERT_EQ(chain.pending, 0U);
    ASSERT_EQ(chain.poll.begin, 6U);
    EXPECT_EQ(chain.poll.end, 7U);
    EXPECT_GE(chain.notify, chain.poll.end);
    result.Observe(chain, 3, chain.notify + 5);
    EXPECT_EQ(result.eventBlocks, 1U);
    EXPECT_EQ(result.eventEntries, 3U);
    EXPECT_EQ(result.wrMetricSamples, 3U);
    EXPECT_EQ(result.eventBuildNs, 50U);
    ASSERT_EQ(result.chains, 1U);
    EXPECT_EQ(result.waitPending, 1U);
    EXPECT_EQ(result.pendingNs + result.notifyToReturnNs, chain.notify + 2);
    EXPECT_EQ(result.postCallNs, 1U);
    EXPECT_EQ(result.postToPollNs, 5U);
    EXPECT_EQ(result.pollToNotifyNs, chain.notify - 7);
    EXPECT_EQ(result.intervals.count, 1U);
}

TEST(NativeReadPlan, TraceDoesNotInferTransferFromPendingWaitOrLateNotification)
{
    ChainTrace chain(1);
    chain.pending = 0;
    chain.postBegin = 5;
    chain.postEnd = 10;
    chain.poll = { 7, 9 };
    chain.notify = 90;
    BatchTrace result;
    result.Observe(chain, 100, 108);
    EXPECT_EQ(result.earlyCqe, 1U);
    EXPECT_EQ(result.postToPollNs, 0U);
    EXPECT_EQ(result.pollToNotifyNs, 81U);
    EXPECT_EQ(result.waitReady, 1U);
    EXPECT_EQ(result.readyBacklogNs, 10U);
    EXPECT_EQ(result.notifyToReturnNs, 8U);
    EXPECT_EQ(result.intervals.count, 0U);
    chain.poll = { 10, 12 };
    result.Observe(chain, 11, 108);
    EXPECT_EQ(result.waitPending, 1U);
    EXPECT_EQ(result.intervals.count, 0U);
}

TEST(NativeReadPlan, TraceRejectsIntraBatchPipelineAndCountsReversedReturnsOnce)
{
    TraceHistory history;
    BatchTrace later;
    later.intervals.values[0] = { 30, 50 };
    later.intervals.values[1] = { 32, 70 };
    later.intervals.count = 2;
    history.Record(later);
    EXPECT_EQ(later.overlapNs, 0U);
    BatchTrace earlier;
    earlier.intervals.values[0] = { 20, 40 };
    earlier.intervals.count = 1;
    history.Record(earlier);
    EXPECT_EQ(earlier.overlapNs, 10U);
    for (auto window : { TraceWindows::Window{ 70, 80 }, TraceWindows::Window{ 10, 20 } }) {
        BatchTrace next;
        next.intervals.values[0] = window;
        next.intervals.count = 1;
        history.Record(next);
        EXPECT_EQ(next.overlapNs, 0U);
    }
}

TEST(NativeReadPlan, TraceBoundsWindowsWithoutDroppingTotals)
{
    BatchTrace batch;
    ChainTrace chain(1);
    chain.pending = 0;
    for (size_t i = 0; i < 256; ++i) {
        chain.postBegin = 5 + i;
        chain.postEnd = 6 + i;
        chain.poll = { 8 + i, 10 + i };
        chain.notify = 12 + i;
        batch.Observe(chain, 11 + i, 14 + i);
    }
    EXPECT_EQ(batch.chains, 256U);
    EXPECT_EQ(batch.intervals.count, TraceWindows::MAX_WINDOWS);
    EXPECT_EQ(batch.waitPending, batch.chains);
    EXPECT_EQ(batch.pendingNs + batch.notifyToReturnNs, 3 * batch.chains);
}

TEST(NativeReadPlan, ProviderBadWrMustBelongToSubmittedList)
{
    int chain[4]{};
    int other = 0;
    EXPECT_EQ(Accepted(chain, 4, &chain[0], false), 0u);
    EXPECT_EQ(Accepted(chain, 4, &chain[2], false), 2u);
    EXPECT_EQ(Accepted(chain, 4, &chain[2], true), 4u);
    EXPECT_EQ(Accepted(chain, 4, &other, false), 4u);
    EXPECT_EQ(Accepted<int>(chain, 4, nullptr, false), 4u);
}

TEST(NativeReadPlan, JettySelectionUsesMergedRangesPayloadAndPressure)
{
    Plan plan;
    for (size_t i = 0; i < 256; ++i) {
        ASSERT_TRUE(plan.Add(0, 1000, 1000 + i * 1024, 2000 + i * 584, 584, UINT32_MAX));
    }
    plan.Schedule(8, 16, 8, 1, 64, 32768, 2);
    EXPECT_EQ(plan.lanes[0], 4U);
    EXPECT_EQ(plan.widths[0], 16U);
    plan.Schedule(8, 16, 8, 4, 64, 32768, 2);
    EXPECT_EQ(plan.lanes[0], 2U);
    plan.Schedule(8, 16, 8, 1, 0, 0, 3);
    EXPECT_EQ(plan.lanes[0], 8U);
    Plan compact;
    for (size_t i = 0; i < 64; ++i) {
        ASSERT_TRUE(compact.Add(0, 1000, 1000 + i * 584, 2000 + i * 584, 584, UINT32_MAX));
    }
    compact.Schedule(8, 16, 8, 1, 64, 32768, 0);
    EXPECT_EQ(compact.lanes[0], 1U);
    EXPECT_EQ(compact.rails[0].size(), 1U);
}

TEST(NativeReadPlan, LargeContinuousSourcePartitionsWithoutPadding)
{
    Plan plan;
    constexpr uint32_t bytes = (1U << 20) + 113;
    ASSERT_TRUE(plan.Add(0, 1000, 1300, 2300, bytes, UINT32_MAX));
    plan.Schedule(8, 32, 4, 1, 64, 32768, 0);
    ASSERT_EQ(plan.rails[0].size(), 4U);
    EXPECT_EQ(plan.widths[0], 1U);
    uint64_t offset = 0;
    for (auto &piece : plan.rails[0]) {
        EXPECT_EQ(piece.source, 1300 + offset);
        EXPECT_EQ(piece.destination, 2300 + offset);
        EXPECT_EQ(piece.segment, 1000U);
        offset += piece.size;
    }
    EXPECT_EQ(offset, bytes);
    auto stats = RunReadPlan(plan, 4);
    EXPECT_EQ(stats.wrs, 4U);
    EXPECT_EQ(stats.bytes, bytes);
    EXPECT_EQ(stats.peakChains, 4U);
}

TEST(NativeReadPlan, JettysShareBatchAndDrainPartialFailure)
{
    for (bool fail : { false, true }) {
        Plan plan;
        for (size_t i = 0; i < 128; ++i) {
            ASSERT_TRUE(plan.Add(0, 1000, 1000 + i * 2048, 9000 + i * 584, 584, UINT32_MAX));
        }
        plan.Schedule(4, 16, 4, 1, 0, 0, 2);
        size_t posts = 0;
        size_t waits = 0;
        NativeReadStats stats;
        auto post = [&](size_t, const Piece *, size_t n, Submitted &out) {
            EXPECT_EQ(out.laneCount, 4U);
            EXPECT_EQ(out.laneBase, 2U);
            EXPECT_EQ(out.lane, posts % 4);
            out.jettyId = 200 + out.lane;
            ++posts;
            const bool partial = fail && posts == 4;
            out.count = partial ? 3 : n;
            out.bytes = out.count * 584;
            return Result{ !partial };
        };
        auto wait = [&](size_t, const Submitted &out, uint64_t &completed) {
            EXPECT_GE(posts, 4U);
            ++waits;
            completed += out.count;
            return Result{};
        };
        auto rc = Execute<Result>(plan, stats, post, wait, 16, 4);
        EXPECT_EQ(rc.IsError(), fail);
        EXPECT_EQ(stats.peakJetties, 4U);
        EXPECT_EQ(stats.selectedJetties, 4U);
        EXPECT_EQ(stats.wrs, fail ? 51U : 128U);
        EXPECT_EQ(waits, posts);
        EXPECT_TRUE(stats.drained);
    }
}

TEST(NativeReadPlan, RepeatedJettyHandlesDoNotProveIndependentQueues)
{
    Plan plan;
    for (size_t i = 0; i < 8; ++i) {
        ASSERT_TRUE(plan.Add(0, 1000, 1000 + i * 4096, 9000 + i * 584, 584, UINT32_MAX));
    }
    plan.Schedule(4, 32, 4, 1, 0, 0, 0);
    NativeReadStats stats;
    auto post = [](size_t, const Piece *, size_t n, Submitted &out) {
        out.jettyId = 73;
        out.count = n;
        return Result{};
    };
    auto wait = [](size_t, const Submitted &out, uint64_t &completed) {
        completed += out.count;
        return Result{};
    };
    EXPECT_TRUE(Execute<Result>(plan, stats, post, wait, 32, 4).IsOk());
    EXPECT_EQ(stats.peakJetties, 1U);
    EXPECT_EQ(stats.selectedJetties, 4U);
    EXPECT_EQ(stats.minChain, 2U);
    EXPECT_EQ(stats.peakChains, 4U);
}

TEST(NativeReadPlan, ExplicitHugePagesRejectUnsupportedSizesAndPartialPools)
{
    memory::ExplicitHugePage result;
    ASSERT_TRUE(memory::ExplicitHugePage::Parse(nullptr, 7, false, result));
    EXPECT_EQ(result.mapFlags, 0U);
    EXPECT_FALSE(memory::ExplicitHugePage::Parse("1024", 1U << 28, true, result));
    EXPECT_FALSE(memory::ExplicitHugePage::Parse("1024", (1U << 30) + 1, true, result));
    EXPECT_FALSE(memory::ExplicitHugePage::Parse("1GB", 1U << 30, true, result));
#if defined(MAP_HUGETLB) && defined(MAP_HUGE_SHIFT) && defined(MFD_HUGE_SHIFT) && defined(MFD_HUGETLB)
    ASSERT_TRUE(memory::ExplicitHugePage::Parse("2", 1U << 28, true, result));
    EXPECT_EQ(result.mapFlags >> MAP_HUGE_SHIFT, 21U);
    EXPECT_EQ(result.fileFlags >> MFD_HUGE_SHIFT, 21U);
    ASSERT_TRUE(memory::ExplicitHugePage::Parse("1024", 1U << 30, false, result));
    EXPECT_EQ(result.mapFlags >> MAP_HUGE_SHIFT, 30U);
    EXPECT_EQ(result.fileFlags, 0U);
    EXPECT_FALSE(result.MatchesFile(-1));
#endif
}

TEST(NativeReadPlan, ParallelQueueRetriesOnlyBlockedSlotsAndRetainsFailedPrefix)
{
    for (bool fail : { false, true }) {
        Plan plan;
        for (size_t i = 0; i < 256; ++i) {
            ASSERT_TRUE(plan.Add(0, 1000, 1000 + i * 1024, 2000 + i * 584, 584, UINT32_MAX));
        }
        plan.Schedule(4, 16, 4, 1, 0, 0, 0);
        plan.submitters = 4;
        NativeReadStats stats;
        std::array<size_t, 16> calls{};
        auto submit = [&](size_t, const Piece *piece, size_t n, Submitted &out) {
            const size_t i = (piece->source - 1000) / 16384;
            ++calls[i];
            if (i % 4 == 1 && calls[i] == 1) {
                out.blockedCredits = n;
                return Result{ false };
            }
            const bool partial = fail && i == 2;
            out.jettyId = 11 + out.lane;
            out.count = partial ? 5 : n;
            out.bytes = out.count * 584;
            return Result{ !partial };
        };
        auto group = [&](size_t rail, PostTask<Result> *tasks, size_t n) {
            EXPECT_EQ(n, 4U);
            for (size_t i = n; i-- > 0;) {
                auto &t = tasks[i];
                t.result = submit(rail, t.pieces, t.count, *t.out);
                t.posts = t.out->count != 0;
            }
        };
        auto wait = [](size_t, const Submitted &out, uint64_t &completed) {
            completed += out.count;
            return Result{};
        };
        auto rc = Execute<Result>(plan, stats, submit, wait, 16, 4, false, nullptr, group);
        EXPECT_EQ(rc.IsError(), fail);
        EXPECT_TRUE(stats.drained);
        EXPECT_EQ(stats.completed, fail ? 37U : 256U);
        EXPECT_EQ(stats.bytes, stats.completed * 584);
        EXPECT_EQ(stats.parallelPosts, fail ? 3U : 12U);
        EXPECT_EQ(stats.creditStalls, fail ? 1U : 4U);
        for (size_t i = 0; i < calls.size(); ++i) {
            EXPECT_EQ(calls[i], fail ? (i < 4 ? 1U : 0U) : (i % 4 == 1 ? 2U : 1U));
        }
    }
}

TEST(NativeReadPlan, FourPostersRefillCompletedChainsWithoutBlockingOnSlowHead)
{
    Plan plan;
    for (size_t i = 0; i < 128; ++i) {
        ASSERT_TRUE(plan.Add(0, 1000, 1000 + i * 1024, 2000 + i * 584, 584, UINT32_MAX));
    }
    plan.Schedule(4, 16, 4, 1, 0, 0, 0);
    plan.submitters = 4;
    NativeReadStats stats;
    auto submit = [](size_t, const Piece *piece, size_t n, Submitted &out) {
        out.count = n;
        out.jettyId = static_cast<uint32_t>(piece->source);
        return Result{};
    };
    auto group = [&](size_t rail, PostTask<Result> *tasks, size_t n) {
        for (size_t i = 0; i < n; ++i) {
            auto &t = tasks[i];
            t.result = submit(rail, t.pieces, t.count, *t.out);
            t.posts = 1;
        }
    };
    auto wait = [](size_t, const Submitted &out, uint64_t &completed) {
        completed += out.count;
        return Result{};
    };
    auto ready = [](const Submitted &out) { return out.jettyId != 1000; };
    EXPECT_TRUE(Execute<Result>(plan, stats, submit, wait, 16, 4, true, +ready, group).IsOk());
    EXPECT_TRUE(stats.drained);
    EXPECT_EQ(stats.completed, 128U);
    EXPECT_GE(stats.parallelGroups, 2U);
    EXPECT_GT(stats.readyReaps, 0U);
}

TEST(NativeReadPlan, PollDoorbellAndBoundedCpuBudget)
{
    PollControl poll;
    const timespec tiny{ 0, 1000 };
    EXPECT_FALSE(poll.Spin(true));
    poll.config.stats = 1;
    poll.config.spin = 1;
    EXPECT_TRUE(poll.Spin(true));
    EXPECT_FALSE(poll.Spin(false));
    poll.config.spin = 2;
    EXPECT_FALSE(poll.Spin(true));
    poll.doorbell.Kick();
    poll.doorbell.Kick();
    poll.Rest(tiny);
    EXPECT_EQ(poll.stats.kicks, 1U);
    EXPECT_FALSE(poll.doorbell.Park(tiny));
    poll.Observe(0, 16);
    poll.Observe(16, 16);
    poll.Observe(-1, 16);
    EXPECT_EQ(poll.stats.calls, 3U);
    EXPECT_EQ(poll.stats.cqes, 16U);
    EXPECT_EQ(poll.stats.empty, 1U);
    EXPECT_EQ(poll.stats.full, 1U);
    EXPECT_EQ(poll.stats.errors, 1U);
    std::this_thread::sleep_for(std::chrono::milliseconds(1));
    EXPECT_FALSE(poll.Spin(true));
#ifdef __linux__
    auto posted = std::async(std::launch::async, [&] { return poll.doorbell.Park({ 2, 0 }); });
    std::this_thread::sleep_for(std::chrono::milliseconds(1));
    poll.doorbell.Kick();
    EXPECT_TRUE(posted.get());
#endif
}

TEST(NativeReadPlan, PollOptionsValidateLimitsAndProcessMask)
{
    uint32_t value = 1;
    EXPECT_FALSE(Option("64", 16, value));
    EXPECT_FALSE(Option("-1", 64, value));
    EXPECT_FALSE(Option("12junk", 64, value));
    EXPECT_TRUE(Option("64", 64, value));
    EXPECT_EQ(value, 64U);
    PollOptions config;
    EXPECT_FALSE(config.ChooseCpu("0,0", 0, 2));
    EXPECT_FALSE(config.ChooseCpu("1,", 0, 2));
    EXPECT_FALSE(config.ChooseCpu("0,1", 0, 1));
#ifdef __linux__
    const auto cpu = sched_getcpu();
    ASSERT_GE(cpu, 0);
    ASSERT_TRUE(config.ChooseCpu(std::to_string(cpu), 0, 1));
    EXPECT_EQ(config.cpu, cpu);
#endif
}

TEST(NativeReadPlan, ParallelRailsDoNotReplayAcceptedPrefixes)
{
    for (size_t fault = 0; fault < 3; ++fault) {
        Plan plan;
        plan.parallelRails = true;
        plan.submitters = 2;
        plan.fanout = plan.ports = 2;
        for (size_t r = 0; r < 2; ++r) {
            for (size_t i = 0; i < 17; ++i) {
                ASSERT_TRUE(plan.Add(r, 1000, 1000 + i * 128, 4000 + 64 * (r * 17 + i), 64, UINT32_MAX));
            }
        }
        plan.Schedule(1, 4, 4, 1, 0, 0, 0);
        NativeReadStats stats;
        size_t groups = 0;
        size_t stalled = 0;
        std::array<std::array<bool, 17>, 2> seen{};
        auto submit = [&](size_t r, const Piece *p, size_t n, Submitted &out) {
            if (fault == 1 && r == 0 && !stalled++) {
                out.blockedCredits = n;
                return Result{ false };
            }
            bool partial = fault == 2 && r == 1;
            out.count = partial ? 2 : n;
            out.jettyId = r + 1;
            out.bytes = out.count * 64;
            for (size_t i = 0; i < out.count; ++i) {
                auto row = (p[i].source - 1000) / 128;
                EXPECT_EQ(p[i].destination, 4000 + 64 * (r * 17 + row));
                EXPECT_FALSE(seen[r][row]);
                seen[r][row] = true;
            }
            return Result{ !partial };
        };
        auto send = [&](size_t, PostTask<Result> *tasks, size_t n) {
            ASSERT_EQ(n, 2U);
            ++groups;
            EXPECT_NE(tasks[0].rail, tasks[1].rail);
            for (size_t i = n; i-- > 0;) {
                auto &t = tasks[i];
                t.result = submit(t.rail, t.pieces, t.count, *t.out);
                t.posts = t.out->count != 0;
            }
        };
        auto wait = [](size_t r, const Submitted &out, uint64_t &completed) {
            EXPECT_EQ(out.jettyId, r + 1);
            completed += out.count;
            return Result{};
        };
        const auto rc = Execute<Result>(plan, stats, submit, wait, 4, 4, true, nullptr, send);
        EXPECT_EQ(rc.IsError(), fault == 2);
        EXPECT_EQ(stats.creditStalls, fault == 1 ? 1U : 0U);
        EXPECT_EQ(stats.completed, fault == 2 ? 6U : 34U);
        EXPECT_EQ(stats.bytes, stats.completed * 64);
        EXPECT_EQ(groups, stats.parallelGroups);
        EXPECT_GT(groups, 0U);
        EXPECT_TRUE(stats.drained);
    }
}

TEST(NativeReadPlan, InterleavedPollRoutesKeepEveryBitAndCollision)
{
    Routes routes;
    auto owner = std::make_shared<int>(3);
    auto a = std::make_shared<RouteGroup>(32);
    auto b = std::make_shared<RouteGroup>(32);
    ASSERT_EQ(routes.Insert(0, 32, owner, a, nullptr, 7, ReadBytes), Registration::REGISTERED);
    ASSERT_EQ(routes.Insert(32, 32, owner, b, nullptr, 7, ReadBytes), Registration::REGISTERED);
    std::vector<uint64_t> keys;
    for (size_t i = 0; i < 31; ++i) {
        keys.push_back(i);
        keys.push_back(63 - i);
    }
    keys.insert(keys.begin() + 5, 256);
    keys.push_back(33);
    std::unordered_set<uint64_t> legacy;
    routes.DispatchBatch(keys.data(), keys.size(), PollTiming{}, legacy, false);
    EXPECT_EQ(legacy, (std::unordered_set<uint64_t>{ 256 }));
    EXPECT_FALSE(a->Ready());
    EXPECT_FALSE(b->Ready());
    EXPECT_TRUE(routes.Dispatch(31, false, PollTiming{}));
    EXPECT_TRUE(routes.Dispatch(32, false, PollTiming{}));
    EXPECT_TRUE(a->Success(32, 0));
    EXPECT_TRUE(b->Success(32, 0));
}

}  // namespace
}  // namespace datasystem::urma_read
