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

#include <future>
#include <thread>
#include <gtest/gtest.h>
#include "datasystem/common/object_cache/native_read.h"
#include "datasystem/common/rdma/native_read_submit.h"
#include "datasystem/common/object_cache/native_row_plan.h"

namespace datasystem {
namespace object_cache {
namespace native_read {
namespace {
struct Part {
    std::string key;
    uint64_t offset;
    uint64_t length;
};

TEST(NativeGrantSets, CommitRollbackRemovesOnlyNewReservations)
{
    GrantSets grants;
    grants.Add("handoff", { "shared" });
    grants.Add("commit", { "shared", "kept", "failed" });
    EXPECT_TRUE(grants.Contains("commit", "shared"));
    grants.Remove("commit", "shared");
    EXPECT_FALSE(grants.Contains("commit", "shared"));
    EXPECT_TRUE(grants.Held("shared"));
    grants.Remove("commit", "failed");
    grants.Remove("commit", "failed");
    EXPECT_EQ(grants.Keys(), 2U);
    EXPECT_EQ(grants.LastHolders("commit"), std::vector<std::string>{ "kept" });
    grants.Remove("commit", "kept");
    EXPECT_EQ(grants.Count(), 1U);
    EXPECT_TRUE(grants.Contains("handoff", "shared"));
}

TEST(NativeReadPostGroup, SingleBatchUsesAllRailAndQueuePartitions)
{
    using namespace urma_read;
    Plan plan;
    plan.submitters = 8;
    plan.parallelRails = true;
    plan.fanout = plan.ports = 4;
    constexpr size_t rows = 2051;
    for (size_t r = 0; r < plan.fanout; ++r) {
        plan.rails[r].resize(rows - r);
    }
    plan.Schedule(2, 128, 8, 1, 0, 0, 1);
    const auto cfg = PipelineConfig::Select(plan, 8);
    ASSERT_EQ(cfg.posters, 8u);
    NativeReadStats stats;
    std::vector<uint8_t> coverage(rows * plan.fanout);
    auto launch = [&](size_t n, auto task) { LaunchPipelines(n, 8, 10000, task); };
    auto post = [&](NativeReadStats &part, const auto &left, size_t rail, const Piece *data, size_t n, Submitted &out) {
        EXPECT_GT(left(), 0);
        EXPECT_TRUE(ApiDeadline::Instance().IsInitialized());
        const size_t offset = data - plan.rails[rail].data();
        EXPECT_LT(offset, rows - rail);
        EXPECT_TRUE(out.strictWindow);
        EXPECT_EQ(out.laneCount, 1u);
        EXPECT_EQ(out.laneBase, offset < (rail == 3 ? 8 : 9) * 128u ? 1u : 0u);
        for (size_t i = 0; i < n; ++i) {
            ++coverage.at(rail * rows + offset + i);
        }
        out.firstId = ++part.posts;
        out.jettyId = out.laneBase;
        out.count = n;
        out.bytes = n * 584;
        return Status::OK();
    };
    auto wait = [](NativeReadStats &, const auto &, size_t, const Submitted &out, uint64_t &done) {
        done += out.count;
        return Status::OK();
    };
    auto ready = [](const Submitted &out) { return out.firstId % 2 == 0; };
    EXPECT_TRUE(RunPipelines<Status>(plan, cfg, stats, launch, post, wait, +ready).IsOk());
    EXPECT_TRUE(stats.drained);
    EXPECT_EQ(stats.wrs, rows * 4 - 6);
    EXPECT_EQ(stats.completed, stats.wrs);
    EXPECT_EQ(stats.parallelPosts, 67u);
    EXPECT_EQ(stats.rails, 4u);
    EXPECT_LE(stats.peakOutstandingWrs, 4096u);
    EXPECT_LE(stats.peakJetties, 2u);
    for (size_t r = 0; r < plan.fanout; ++r) {
        EXPECT_EQ(stats.railBytes[r], (rows - r) * 584);
        for (size_t i = 0; i < rows; ++i) {
            EXPECT_EQ(coverage[r * rows + i], i < rows - r ? 1u : 0u);
        }
    }
}

#ifdef __linux__
TEST(NativeReadPostGroup, TeamPoolRejectsInvalidTopology)
{
    using namespace urma_read;
    EXPECT_EQ(PipelineWorkers::TeamCount(nullptr), 1U);
    EXPECT_EQ(PipelineWorkers::TeamCount("8"), 8U);
    for (const char *n : { "9", "0", "-1", "2x", "" }) {
        EXPECT_EQ(PipelineWorkers::TeamCount(n), 0U);
    }
    EXPECT_FALSE(PipelineWorkers("0,1,2,3", 2, "0", nullptr, 0).Valid());
    EXPECT_FALSE(PipelineWorkers("0,1,2,3", 8, "0", nullptr, 5).Valid());
    EXPECT_FALSE(PipelineWorkers("0,1,2", 2, "0", nullptr, 2).Valid());
    EXPECT_FALSE(PipelineWorkers("0,1,0,3", 2, "0", nullptr, 2).Valid());
    EXPECT_FALSE(PipelineWorkers("0,1,2,3", 2, "0", "3", 2).Valid());
}

TEST(NativeReadPostGroup, TwoPinnedTeamsOverlapFallbackAndRecoverAfterAnException)
{
    using namespace urma_read;
    cpu_set_t allowed;
    ASSERT_EQ(sched_getaffinity(0, sizeof(allowed), &allowed), 0);
    std::vector<int> cpus;
    std::string list;
    for (int i = 0; i < CPU_SETSIZE && cpus.size() < 4; ++i) {
        if (CPU_ISSET(i, &allowed)) {
            list += (cpus.empty() ? "" : ",") + std::to_string(i);
            cpus.push_back(i);
        }
    }
    if (cpus.size() != 4) {
        GTEST_SKIP();
    }
    PipelineWorkers pool(list.c_str(), 2, "0", nullptr, 2);
    ASSERT_TRUE(pool.Valid());
    std::promise<void> started[2], done;
    auto release = done.get_future().share();
    auto run = [&](size_t window) {
        auto work = [&](size_t rank, const auto &) {
            EXPECT_EQ(sched_getcpu(), cpus.at(window * 2 + rank));
            if (!rank) {
                started[window].set_value();
                EXPECT_EQ(release.wait_for(std::chrono::seconds(5)), std::future_status::ready);
            }
        };
        return LaunchPipelines(2, 2, 10000, work, &pool);
    };
    auto first = std::async(std::launch::async, run, 0);
    EXPECT_EQ(started[0].get_future().wait_for(std::chrono::seconds(2)), std::future_status::ready);
    auto second = std::async(std::launch::async, run, 1);
    EXPECT_EQ(started[1].get_future().wait_for(std::chrono::seconds(2)), std::future_status::ready);
    std::atomic<size_t> called{0};
    auto work = [&](size_t, const auto &) { ++called; };
    EXPECT_FALSE(LaunchPipelines(2, 2, 10000, work, &pool));
    EXPECT_EQ(called.load(), 2U);
    done.set_value();
    EXPECT_TRUE(first.get());
    EXPECT_TRUE(second.get());
    auto fail = [](size_t rank) {
        if (rank == 1) {
            throw std::runtime_error("partial work");
        }
    };
    EXPECT_THROW(pool.TryRun(2, fail), std::runtime_error);
    EXPECT_TRUE(LaunchPipelines(2, 2, 10000, work, &pool));
    EXPECT_EQ(called.load(), 4U);
    pool.Record(true, true);
    pool.Record(true, false);
    auto counts = pool.Record(false, false);
    EXPECT_EQ(counts.Calls(), 3U);
    EXPECT_EQ(counts.dedicated, 1U);
    EXPECT_EQ(counts.busy, 1U);
    EXPECT_EQ(counts.ineligible, 1U);
}

TEST(NativeReadPostGroup, PinnedRailsKeepTheirCpuAndDrainBeforeReusingThePool)
{
    using namespace urma_read;
    cpu_set_t allowed;
    ASSERT_EQ(sched_getaffinity(0, sizeof(allowed), &allowed), 0);
    std::vector<int> cpus;
    for (int i = 0; i < CPU_SETSIZE && cpus.size() < 2; ++i) {
        if (CPU_ISSET(i, &allowed)) {
            cpus.push_back(i);
        }
    }
    if (cpus.size() != 2) {
        GTEST_SKIP();
    }
    const auto cpuList = std::to_string(cpus[0]) + "," + std::to_string(cpus[1]);
    PipelineWorkers pool(cpuList.c_str(), 2, "0", nullptr);
    ASSERT_TRUE(pool.Valid());
    Plan plan;
    plan.parallelRails = true;
    plan.ports = plan.fanout = plan.submitters = 2;
    for (size_t r = 0; r < 2; ++r) {
        plan.rails[r].resize(2048);
    }
    plan.Schedule(2, 128, 4, 1, 0, 0, 1);
    const auto cfg = PipelineConfig::Select(plan, 4);
    ASSERT_EQ(cfg.Routes(), "0,1");
    for (bool fail : { false, true, false }) {
        NativeReadStats stats;
        bool used = false;
        auto launch = [&](size_t n, auto task) { used = LaunchPipelines(n, 2, 10000, task, &pool); };
        auto post = [&](NativeReadStats &part, const auto &left, size_t r, const Piece *, size_t n, Submitted &out) {
            EXPECT_EQ(sched_getcpu(), cpus.at(r));
            EXPECT_TRUE(ApiDeadline::Instance().IsInitialized());
            EXPECT_GT(left(), 0);
            out.count = fail && r == 1 && part.posts == 2 ? 13 : n;
            ++part.posts;
            out.bytes = out.count * 584;
            out.jettyId = out.lane;
            return out.count == n ? Status::OK() : Status(K_URMA_ERROR, "partial post");
        };
        auto wait = [&](NativeReadStats &, const auto &, size_t r, const Submitted &out, uint64_t &done) {
            EXPECT_EQ(sched_getcpu(), cpus.at(r));
            done += out.count;
            return Status::OK();
        };
        EXPECT_EQ(RunPipelines<Status>(plan, cfg, stats, launch, post, wait, nullptr).IsError(), fail);
        EXPECT_TRUE(used);
        EXPECT_TRUE(stats.drained);
        EXPECT_EQ(stats.wrs, stats.completed);
        EXPECT_EQ(stats.railBytes[1], (fail ? 269 : 2048) * 584u);
        if (!fail) {
            EXPECT_EQ(stats.railBytes[0], 2048 * 584u);
        }
    }
}
#endif

class NativeReadSessionTest : public testing::Test {
protected:
    void SetUp() override
    {
        auto &grant = session.bindings["x"];
        grant.set_version(17);
        grant.set_size(37440);
        grant.set_instance_id("B");
        auto *remote = grant.mutable_urma_info();
        remote->set_seg_va(0x10000);
        remote->set_seg_data_offset(256);
        remote->mutable_request_address()->set_host("host");
        remote->mutable_request_address()->set_port(1);
    }

    Status Run(uint64_t capacity = 584)
    {
        auto post = [&](const std::vector<NativeReadSpan> &spans, NativeReadStats &stats) {
            ++calls;
            EXPECT_EQ(spans.size(), 2);
            EXPECT_EQ(spans[0].remote.seg_data_offset(), 256);
            EXPECT_EQ(spans[0].offset, 1152);
            EXPECT_EQ(spans[1].offset, 36880);
            EXPECT_EQ(spans[1].instanceId, "B");
            EXPECT_EQ(&spans[0].remote, &session.bindings.at("x").urma_info());
            EXPECT_EQ(&spans[1].instanceId, &session.bindings.at("x").instance_id());
            stats.completionGroups = 1;
            stats.dstSges = 2;
            stats.postNs = 10;
            stats.waitNs = 90;
            stats.bytes = 584;
            stats.wrs = 2;
            stats.completed = complete;
            stats.drained = drained;
            return fail ? Status(K_RUNTIME_ERROR, "failed submit") : Status::OK();
        };
        return Execute(session, rows, [](const Part &part) -> const std::string & { return part.key; },
                       [](const Part &part) { return part.offset; }, [](const Part &part) { return part.length; },
                       capacity, slot, output, post);
    }

    Session session;
    std::vector<Part> rows{ { "x", 1152, 576 }, { "x", 36880, 8 } };
    std::shared_ptr<int> slot = std::make_shared<int>(1);
    NativeReadReplyPb output;
    int calls = 0;
    bool fail = false;
    bool drained = true;
    unsigned complete = 2;
};

TEST_F(NativeReadSessionTest, CompactPlanProxyWireAndDirectAuthorization)
{
    native_rows::Plan plan;
    plan.keys = { "x" };
    plan.ranges = { { 0, 1152, 576 }, { 0, 36880, 8 } };
    plan.size = 584;
    plan.sizes = { 584 };
    ASSERT_TRUE(native_rows::ValidReadPlan(plan));
    GetReqPb wire;
    native_rows::AppendIntervals(plan, wire);
    GetReqPb decoded;
    ASSERT_TRUE(decoded.ParseFromString(wire.SerializeAsString()));
    ASSERT_EQ(decoded.object_keys_size(), 1);
    ASSERT_EQ(decoded.read_interval_counts_size(), 1);
    ASSERT_EQ(decoded.read_offset_list_size(), 2);
    ASSERT_EQ(decoded.read_size_list_size(), 2);
    EXPECT_EQ(decoded.object_keys(0), "x");
    EXPECT_EQ(decoded.read_interval_counts(0), 2);
    auto post = [&](const std::vector<NativeReadSpan> &spans, NativeReadStats &stats) {
        ++calls;
        EXPECT_EQ(spans.size(), 2U);
        for (size_t i = 0; i < spans.size(); ++i) {
            EXPECT_EQ(spans[i].offset, decoded.read_offset_list(i));
            EXPECT_EQ(spans[i].length, decoded.read_size_list(i));
            EXPECT_EQ(spans[i].instanceId, "B");
        }
        stats.drained = true;
        stats.bytes = plan.size;
        stats.wrs = stats.completed = spans.size();
        return Status::OK();
    };
    auto read = [&]() {
        return Execute(session, plan.ranges, [&](const auto &p) -> const auto & { return plan.keys.at(p.key); },
                       [](const auto &p) { return p.offset; }, [](const auto &p) { return p.length; },
                       plan.size, slot, output, post);
    };
    ASSERT_TRUE(read().IsOk());
    session.bindings.at("x").set_size(36887);
    EXPECT_TRUE(read().IsError());
    session.bindings.clear();
    EXPECT_TRUE(read().IsError());
    EXPECT_EQ(calls, 1U);
}

TEST_F(NativeReadSessionTest, CreditSharingAndStallTraceSurviveProxyReply)
{
    NativeReadStats stats;
    stats.fairBatches = stats.fairLimitedBatches = 1;
    stats.fairReaders = 8;
    stats.earlyCreditPosts = 13;
    stats.chainLimit = 128;
    stats.issuerWrBudget = 1024;
    stats.issuerSubmitters = 4;
    stats.issuerRailParallel = 1;
    stats.templatePosts = 23;
    stats.templateReuses = 20;
    stats.issuerBatches = 1;
    stats.issuerWaits = 2;
    stats.issuerWaitNs = 3;
    stats.issuerLimitSum = 4;
    stats.lazyWakeGroups = 5;
    stats.lazyWaits = 6;
    stats.sqRingBatches = 5;
    stats.sqRingPosts = 52;
    stats.sqRingRefills = 17;
    stats.sqRingPulls = 9;
    stats.sqRingPullPieces = 355;
    stats.issuerTeamBatches = 4;
    stats.issuerTeamDedicated = 2;
    stats.issuerTeamBusy = 1;
    stats.burstBatches = 7;
    stats.burstReaps = 8;
    stats.metricBatchCalls = 9;
    stats.metricBatchSamples = 10;
    stats.fairDepth = 3;
    stats.fairCapacity = 24;
    stats.trace = std::make_shared<urma_read::BatchTrace>();
    stats.trace->creditRetryNs = 500;
    stats.trace->creditWaitNs = 113;
    stats.trace->creditWaitCalls = 7;
    stats.trace->creditWaitCpuNs = 24;
    stats.trace->creditRetryCpuNs = 300;
    NativeReadReplyPb part;
    RecordSchedule(stats, part);
    MergeSchedule(part, output);
    MergeSchedule(part, output);
    NativeReadReplyPb wire;
    ASSERT_TRUE(wire.ParseFromString(output.SerializeAsString()));
    session.Record(wire);
    EXPECT_EQ(session.counters.at("fair_batches"), 2U);
    EXPECT_EQ(session.counters.at("early_credit_posts"), 26U);
    EXPECT_EQ(session.counters.at("template_posts"), 46U);
    EXPECT_EQ(session.counters.at("template_reuses"), 40U);
    EXPECT_EQ(session.counters.at("chain_limit"), 128U);
    EXPECT_EQ(session.counters.at("issuer_wr_budget"), 1024U);
    EXPECT_EQ(session.counters.at("issuer_submitters"), 4U);
    EXPECT_EQ(session.counters.at("issuer_rail_parallel"), 1U);
    EXPECT_EQ(session.counters.at("issuer_batches"), 2U);
    EXPECT_EQ(session.counters.at("issuer_waits"), 4U);
    EXPECT_EQ(session.counters.at("issuer_wait_ns"), 6U);
    EXPECT_EQ(session.counters.at("issuer_limit_sum"), 8U);
    EXPECT_EQ(session.counters.at("lazy_wake_groups"), 10U);
    EXPECT_EQ(session.counters.at("lazy_waits"), 12U);
    EXPECT_EQ(session.counters.at("sq_ring_batches"), 10U);
    EXPECT_EQ(session.counters.at("sq_ring_posts"), 104U);
    EXPECT_EQ(session.counters.at("sq_ring_refills"), 34U);
    EXPECT_EQ(session.counters.at("sq_ring_pulls"), 18U);
    EXPECT_EQ(session.counters.at("sq_ring_pull_pieces"), 710U);
    EXPECT_EQ(session.counters.at("issuer_team_batches"), 8U);
    EXPECT_EQ(session.counters.at("issuer_team_dedicated"), 4U);
    EXPECT_EQ(session.counters.at("issuer_team_busy"), 2U);
    EXPECT_EQ(session.counters.at("burst_batches"), 14U);
    EXPECT_EQ(session.counters.at("burst_reaps"), 16U);
    EXPECT_EQ(session.counters.at("metric_batch_calls"), 18U);
    EXPECT_EQ(session.counters.at("metric_batch_samples"), 20U);
    EXPECT_EQ(session.counters.at("fair_limited_batches"), 2U);
    EXPECT_EQ(session.counters.at("fair_readers_sum"), 16U);
    EXPECT_EQ(session.counters.at("fair_depth_sum"), 6U);
    EXPECT_EQ(session.counters.at("fair_capacity_sum"), 48U);
    EXPECT_EQ(session.counters.at("trace_credit_retry_ns"), 1000U);
    EXPECT_EQ(session.counters.at("trace_credit_wait_ns"), 226U);
    EXPECT_EQ(session.counters.at("trace_credit_wait_calls"), 14U);
    EXPECT_EQ(session.counters.at("trace_credit_wait_cpu_ns"), 48U);
    EXPECT_EQ(session.counters.at("trace_credit_retry_cpu_ns"), 600U);
}

TEST_F(NativeReadSessionTest, TraceRequiresTwoSuccessfulSubmissionsToOneSession)
{
    auto invoke = [&](uint64_t post, bool ok, NativeReadReplyPb &reply) {
        auto submit = [&](const auto &, NativeReadStats &stats) {
            stats.posts = 1;
            stats.bytes = 584;
            stats.wrs = stats.completed = 2;
            stats.trace = std::make_shared<urma_read::BatchTrace>();
            stats.trace->chains = stats.trace->waitPending = 1;
            stats.trace->pendingNs = 80;
            stats.trace->notifyToReturnNs = 10;
            stats.trace->prepareNs = 1;
            stats.trace->eventBuildNs = 2;
            stats.trace->groupWaitNs = 3;
            stats.trace->eventReapNs = 4;
            stats.trace->postCpuNs = 5;
            stats.trace->waitCpuNs = 6;
            stats.eventModeMask = 8;
            stats.trace->eventBlocks = 7;
            stats.trace->eventRoutes = 11;
            stats.trace->eventEntries = 8;
            stats.trace->wrMetricSamples = 9;
            stats.trace->eventAllocNs = 10;
            stats.trace->eventIndexNs = 11;
            stats.trace->intervals.values[0] = { post, post + 20 };
            stats.trace->intervals.count = 1;
            return ok ? Status::OK() : Status(K_RUNTIME_ERROR, "failed");
        };
        return Execute(session, rows, [](const Part &p) -> const std::string & { return p.key; },
                       [](const Part &p) { return p.offset; }, [](const Part &p) { return p.length; },
                       584, slot, reply, submit);
    };
    NativeReadReplyPb failed;
    ASSERT_TRUE(invoke(30, false, failed).IsError());
    EXPECT_FALSE(session.traceHistory);
    EXPECT_EQ(failed.trace_batches(), 0U);
    NativeReadReplyPb first;
    ASSERT_TRUE(invoke(35, true, first).IsOk());
    EXPECT_EQ(first.trace_overlap_batches(), 0U);
    NativeReadReplyPb second;
    ASSERT_TRUE(invoke(25, true, second).IsOk());
    EXPECT_EQ(second.trace_overlap_batches(), 1U);
    EXPECT_EQ(second.trace_overlap_ns(), 10U);
    MergeSchedule(first, output);
    MergeSchedule(second, output);
    NativeReadReplyPb wire;
    ASSERT_TRUE(wire.ParseFromString(output.SerializeAsString()));
    session.Record(wire);
    EXPECT_EQ(session.counters.at("trace_batches"), 2U);
    EXPECT_EQ(session.counters.at("trace_chains"), 2U);
    EXPECT_EQ(session.counters.at("trace_windows"), 2U);
    EXPECT_EQ(session.counters.at("trace_overlap_batches"), 1U);
    EXPECT_EQ(session.counters.at("trace_overlap_ns"), 10U);
    EXPECT_EQ(session.counters.at("trace_pending_ns"), 160U);
    EXPECT_EQ(session.counters.at("trace_notify_to_return_ns"), 20U);
    EXPECT_EQ(session.counters.at("trace_prepare_ns"), 2U);
    EXPECT_EQ(session.counters.at("trace_event_build_ns"), 4U);
    EXPECT_EQ(session.counters.at("trace_group_wait_ns"), 6U);
    EXPECT_EQ(session.counters.at("trace_event_reap_ns"), 8U);
    EXPECT_EQ(session.counters.at("trace_post_cpu_ns"), 10U);
    EXPECT_EQ(session.counters.at("trace_wait_cpu_ns"), 12U);
    EXPECT_EQ(session.counters.at("trace_event_blocks"), 14U);
    EXPECT_EQ(session.counters.at("trace_event_routes"), 22U);
    EXPECT_EQ(session.counters.at("event_mode_3_batches"), 1U);
    NativeReadStats plain;
    plain.eventModeMask = 4;
    NativeReadReplyPb part;
    RecordSchedule(plain, part);
    EXPECT_EQ(part.trace_batches(), 0U);
    MergeSchedule(part, wire);
    EXPECT_EQ(wire.event_mode_mask(), 12U);
    NativeReadReplyPb mixed;
    mixed.set_event_mode_mask(wire.event_mode_mask());
    session.Record(mixed);
    EXPECT_EQ(session.counters.at("event_mode_mixed_batches"), 1U);
    EXPECT_EQ(session.counters.at("trace_event_entries"), 16U);
    EXPECT_EQ(session.counters.at("trace_wr_metric_samples"), 18U);
    EXPECT_EQ(session.counters.at("trace_event_alloc_ns"), 20U);
    EXPECT_EQ(session.counters.at("trace_event_index_ns"), 22U);
    session.ClearBindings();
    EXPECT_FALSE(session.traceHistory);
}

TEST_F(NativeReadSessionTest, TraceInactiveLeavesNoHistoryOrWireCounters)
{
    ASSERT_TRUE(Run().IsOk());
    EXPECT_FALSE(session.traceHistory);
    EXPECT_EQ(output.trace_batches(), 0U);
    session.Record(output);
    EXPECT_EQ(session.counters.count("trace_batches"), 0U);
}

TEST_F(NativeReadSessionTest, AdaptiveScheduleMergesPeerCountsAndKeepsPeaks)
{
    NativeReadStats stats;
    stats.autoBatches = 1;
    stats.autoPipelined = 1;
    stats.selectedDepth = 3;
    stats.peakChains = 3;
    stats.activeReads = 2;
    stats.creditStalls = 1;
    NativeReadReplyPb part;
    RecordSchedule(stats, part);
    MergeSchedule(part, output);
    stats.selectedDepth = 1;
    stats.autoPipelined = 0;
    stats.autoStriped = 1;
    stats.peakChains = 2;
    stats.activeReads = 4;
    RecordSchedule(stats, part);
    MergeSchedule(part, output);
    MergeSchedule(NativeReadReplyPb{}, output);
    session.Record(output);
    session.Record(part);
    EXPECT_EQ(session.counters.at("auto_batches"), 3U);
    EXPECT_EQ(session.counters.at("auto_depth_1"), 2U);
    EXPECT_EQ(session.counters.at("auto_depth_3"), 1U);
    EXPECT_EQ(session.counters.at("auto_depth_4"), 0U);
    EXPECT_EQ(session.counters.at("auto_pipelined"), 1U);
    EXPECT_EQ(session.counters.at("auto_striped"), 2U);
    EXPECT_EQ(session.counters.at("credit_stalls"), 3U);
    EXPECT_EQ(session.counters.at("peak_chains"), 3U);
    EXPECT_EQ(session.counters.at("peak_active_reads"), 4U);
}

TEST_F(NativeReadSessionTest, RpcWriteOnlyForEnoughDistinctSourceRuns)
{
    GrantedSpans spans(4);
    const auto &grant = session.bindings.at("x");
    ASSERT_TRUE(spans.Append(grant, 0, 584).IsOk());
    ASSERT_TRUE(spans.Append(grant, 584, 584).IsOk());
    EXPECT_FALSE(spans.PreferWrite(0));
    EXPECT_TRUE(spans.PreferWrite(1));
    EXPECT_FALSE(spans.PreferWrite(2));
    ASSERT_TRUE(spans.Append(grant, 1752, 584).IsOk());
    EXPECT_TRUE(spans.PreferWrite(2));
    auto other = grant;
    ASSERT_TRUE(spans.Append(other, 2336, 584).IsOk());
    EXPECT_TRUE(spans.PreferWrite(3));
    EXPECT_FALSE(spans.PreferWrite(4));
    spans.Reset();
    EXPECT_FALSE(spans.PreferWrite(1));
}

TEST_F(NativeReadSessionTest, PackedWriteAcknowledgesOnlyPossiblePipelinePeaks)
{
    NativeReadReplyPb ack;
    ack.set_rpc_write_batches(1);
    ack.set_bytes(8192 * 584);
    ack.set_wrs(631);
    ack.set_completed(631);
    ack.set_rpc_write_spans(8192);
    ack.set_chain_limit(64);
    ack.set_posts(10);
    ack.add_read_rail_bytes(ack.bytes());
    ack.set_pipeline_cap(8);
    ack.set_peak_depth(3);
    ack.set_peak_chains(3);
    ack.set_peak_outstanding_wrs(192);
    NativeReadStats stats;
    ASSERT_TRUE(ConfirmPackedWrite(ack, ack.bytes(), 1, stats).IsOk());
    EXPECT_EQ(stats.pipelineCap, 8u);
    EXPECT_EQ(stats.selectedDepth, 3u);
    EXPECT_EQ(stats.peakChains, 3u);
    EXPECT_EQ(stats.peakOutstandingWrs, 192u);
    auto rejected = [&] {
        NativeReadStats invalid;
        EXPECT_TRUE(ConfirmPackedWrite(ack, ack.bytes(), 1, invalid).IsError());
    };
    ack.set_peak_outstanding_wrs(193);
    rejected();
    ack.set_peak_outstanding_wrs(192);
    ack.set_peak_depth(2);
    rejected();
    ack.set_peak_depth(3);
    ack.set_pipeline_cap(9);
    rejected();
    ack.set_pipeline_cap(2);
    rejected();
}

TEST_F(NativeReadSessionTest, RpcWriteRejectsMissingOrPartialAcknowledgmentBeforePublish)
{
    NativeReadReplyPb ack;
    NativeReadStats stats;
    EXPECT_TRUE(ConfirmPackedWrite(ack, 149504, 2, stats).IsError());
    ack.set_rpc_write_batches(1);
    ack.set_bytes(149504);
    ack.set_wrs(20);
    ack.set_completed(19);
    ack.set_rpc_write_spans(256);
    ack.set_chain_limit(20);
    ack.set_posts(2);
    ack.add_read_rail_bytes(74752);
    ack.add_read_rail_bytes(74752);
    EXPECT_TRUE(ConfirmPackedWrite(ack, 149504, 2, stats).IsError());
    ack.set_completed(20);
    EXPECT_TRUE(ConfirmPackedWrite(ack, 149504, 1, stats).IsError());
    ack.set_read_rail_bytes(1, 74751);
    EXPECT_TRUE(ConfirmPackedWrite(ack, 149504, 2, stats).IsError());
    ack.set_read_rail_bytes(1, 74752);
    stats = {};
    auto submit = [&](const auto &, NativeReadStats &result) {
        return ConfirmPackedWrite(ack, 149504, 2, result);
    };
    GrantedSpans spans(4);
    for (size_t i = 0; i < 4; ++i) {
        ASSERT_TRUE(spans.Append(session.bindings.at("x"), 0, 37376).IsOk());
    }
    ASSERT_TRUE(spans.Read(session, 149504, slot, output, submit, nullptr).IsOk());
    session.Record(output);
    EXPECT_EQ(session.counters.at("rpc_write_batches"), 1U);
    EXPECT_EQ(session.counters.at("rpc_write_spans"), 256U);
    EXPECT_EQ(session.counters.at("wrs"), 20U);
    EXPECT_EQ(session.counters.at("completed"), 20U);
    EXPECT_EQ(session.counters.at("rail_1_bytes"), 74752U);
}

TEST(NativeReadPostGroup, BoundedPostBurstsDrainOnCreditStallAndPartialFailure)
{
    using namespace urma_read;
    for (size_t rails : { 1u, 4u }) {
        for (size_t burst : { 1u, 2u, 4u, 8u }) {
            for (int fault : { 0, 1, 2, 3 }) {
                Plan plan;
                plan.parallelRails = rails > 1;
                plan.fanout = plan.ports = rails;
                plan.submitters = rails > 1 ? 4 : 8;
                plan.postBurst = burst;
                constexpr size_t rows = 273;
                for (size_t r = 0; r < rails; ++r) {
                    for (size_t i = 0; i < rows - r; ++i) {
                        ASSERT_TRUE(plan.Add(r, 4096, 4096 + (r * rows + i) * 16, 32768 + (r * rows + i) * 8, 8, 64));
                    }
                }
                plan.Schedule(rails > 1 ? 1 : 8, 4, 64, 1, 0, 0, 0);
                NativeReadStats stats;
                std::atomic<unsigned> stall{ 0 };
                std::array<std::atomic<unsigned>, rows * 4> accepted{};
                for (auto &item : accepted) {
                    item.store(0);
                }
                auto submit = [&](size_t r, const Piece *p, size_t n, Submitted &out) {
                    auto off = (p->destination - 32768) / 8;
                    EXPECT_EQ(r, off / rows);
                    const bool hit = off == (rails == 1 ? 156U : 12U);
                    if (fault == 1 && hit && !stall.fetch_add(1)) {
                        out.blockedCredits = n;
                        return Status(K_TRY_AGAIN, "transient credit stall");
                    }
                    const bool failed = fault == 2 && hit;
                    out.count = failed ? 1 : n;
                    out.bytes = out.count * 8;
                    out.jettyId = out.lane;
                    out.firstId = off;
                    for (size_t i = 0; i < out.count; ++i) {
                        EXPECT_EQ(accepted[off + i].fetch_add(1), 0u);
                    }
                    return failed ? Status(K_URMA_ERROR, "partial post") : Status::OK();
                };
                auto post = [&](size_t r, const Piece *p, size_t n, Submitted &out) {
                    ++stats.posts;
                    return submit(r, p, n, out);
                };
                bool grouped = false;
                auto parallel = [&](size_t, PostTask<Status> *tasks, size_t n) {
                    grouped |= tasks[0].next != nullptr;
                    SubmitParallel(tasks, n, plan.submitters, 5000, stats, [&](auto &task) {
                        task.posts = 1;
                        return submit(task.rail, task.pieces, task.count, *task.out);
                    });
                };
                size_t drained = 0;
                auto wait = [&](size_t, const Submitted &out, uint64_t &completed) {
                    drained += out.count;
                    if (fault == 3 && out.firstId == 0) {
                        return Status(K_URMA_WAIT_TIMEOUT, "late CQE");
                    }
                    completed += out.count;
                    return Status::OK();
                };
                auto ready = [](const Submitted &out) { return out.firstId % 3 != 0; };
                auto rc = Execute<Status>(plan, stats, post, wait, 4, 64, true, +ready, parallel);
                EXPECT_EQ(rc.IsOk(), fault <= 1);
                EXPECT_EQ(stats.drained, fault != 3);
                EXPECT_EQ(drained, stats.wrs);
                EXPECT_LE(stats.peakChains, rails * 64);
                EXPECT_GT(stats.parallelGroups, 0u);
                EXPECT_LE(stats.peakPosters, plan.submitters);
                if (!fault && burst > 1) {
                    EXPECT_TRUE(grouped);
                }
                if (fault == 1) {
                    EXPECT_GT(stats.creditStalls, 0u);
                }
                if (fault <= 1) {
                    EXPECT_EQ(stats.wrs, rails * rows - rails * (rails - 1) / 2);
                    EXPECT_EQ(stats.bytes, stats.wrs * 8);
                }
            }
        }
    }
}

TEST(NativeReadPostGroup, IndependentRefillHandlesSharedCreditsAndExpiredDeadlines)
{
    using namespace urma_read;
    Plan plan;
    plan.submitters = 2;
    plan.rails[0].resize(2048);
    plan.Schedule(4, 32, 16, 1, 0, 0, 0);
    const auto cfg = PipelineConfig::Select(plan, 16);
    std::mutex mutex;
    std::condition_variable released;
    size_t used = 0;
    auto run = [&](int64_t budget, size_t limit) {
        ApiDeadlineGuard caller(10000);
        auto launch = [&](size_t n, auto task) { LaunchPipelines(n, 2, budget, task); };
        auto post = [&](NativeReadStats &part, const auto &left, size_t, const Piece *, size_t n, Submitted &out) {
            if (left() <= 0) {
                return Status(K_URMA_WAIT_TIMEOUT, "expired");
            }
            EXPECT_TRUE(ApiDeadline::Instance().IsInitialized());
            std::unique_lock<std::mutex> guard(mutex);
            if (used == limit && out.canDrain) {
                out.blockedCredits = n;
                return Status(K_TRY_AGAIN, "drain local work");
            }
            if (!released.wait_for(guard, std::chrono::milliseconds(left()), [&] { return used < limit; })) {
                return Status(K_URMA_WAIT_TIMEOUT, "credit deadline");
            }
            ++used;
            guard.unlock();
            out.firstId = part.posts++;
            if (out.firstId == 0) {
                std::this_thread::sleep_for(std::chrono::milliseconds(2));
            }
            out.count = n;
            out.jettyId = (out.laneBase + out.lane) % 4;
            return Status::OK();
        };
        auto wait = [&](NativeReadStats &, const auto &, size_t, const Submitted &out, uint64_t &done) {
            {
                std::lock_guard<std::mutex> guard(mutex);
                --used;
            }
            released.notify_one();
            done += out.count;
            return Status::OK();
        };
        NativeReadStats stats;
        auto ready = [](const Submitted &work) { return work.firstId % 2 == 1; };
        auto status = RunPipelines<Status>(plan, cfg, stats, launch, post, wait, +ready);
        EXPECT_TRUE(stats.drained);
        EXPECT_GT(ApiDeadline::Instance().ApiRemainingUs(), 0);
        if (budget <= 0 || !limit) {
            EXPECT_EQ(status.GetCode(), K_URMA_WAIT_TIMEOUT);
            EXPECT_EQ(stats.wrs, 0u);
            return stats;
        }
        EXPECT_TRUE(status.IsOk());
        EXPECT_EQ(stats.wrs, 2048u);
        EXPECT_EQ(stats.completed, 2048u);
        EXPECT_EQ(stats.parallelPosts, 64u);
        EXPECT_GE(stats.peakPosters, 1u);
        EXPECT_LE(stats.peakPosters, 2u);
        EXPECT_LE(stats.peakOutstandingWrs, 512u);
        EXPECT_LE(stats.peakJetties, 4u);
        EXPECT_LE(stats.peakChains, stats.selectedDepth);
        return stats;
    };
    run(0, 16);
    run(5, 0);
    const auto peak = run(3000, 16).peakPosters;
    RecordProperty("peak_posters", static_cast<int>(peak));
    std::array<std::future<NativeReadStats>, 4> calls;
    for (auto &task : calls) {
        task = std::async(std::launch::async, [&] { return run(3000, 1); });
    }
    for (auto &task : calls) {
        EXPECT_GT(task.get().creditStalls, 0u);
    }
    EXPECT_EQ(used, 0u);
}

TEST(NativeReadPostGroup, ThreadBudgetAndExpiredDispatch)
{
    NativeReadStats stats;
    std::array<urma_read::PostTask<Status>, 4> tasks{};
    std::atomic<size_t> calls{ 0 };
    auto send = [&](auto &task) {
        ++calls;
        EXPECT_TRUE(ApiDeadline::Instance().IsInitialized());
        EXPECT_GT(ApiDeadline::Instance().ApiRemainingUs(), 0);
        task.posts = 1;
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
        return Status::OK();
    };
    ApiDeadlineGuard caller(30000);
    const auto remaining = ApiDeadline::Instance().ApiRemainingUs();
    urma_read::SubmitParallel(tasks.data(), tasks.size(), 4, 5000, stats, send);
    EXPECT_EQ(calls.load(), 4U);
    EXPECT_GE(stats.peakPosters, 1U);
    EXPECT_LE(stats.peakPosters, 4U);
    EXPECT_LE(ApiDeadline::Instance().ApiRemainingUs(), remaining);
    EXPECT_GT(ApiDeadline::Instance().ApiRemainingUs(), 5000000);
    for (const auto &item : tasks) {
        EXPECT_TRUE(item.result.IsOk());
        EXPECT_EQ(item.posts, 1U);
    }
    std::array<urma_read::PostTask<Status>, 4> expired{};
    urma_read::SubmitParallel(expired.data(), expired.size(), 4, 0, stats, send);
    EXPECT_EQ(calls.load(), 4U);
    for (const auto &item : expired) {
        EXPECT_EQ(item.result.GetCode(), K_URMA_WAIT_TIMEOUT);
        EXPECT_EQ(item.posts, 0U);
    }
}

TEST_F(NativeReadSessionTest, JettyCountersSeparateSelectedAndObservedQueues)
{
    NativeReadStats stats;
    stats.jettyLimit = 8;
    stats.selectedJetties = 4;
    stats.peakJetties = 3;
    stats.minChain = 16;
    NativeReadReplyPb part;
    RecordSchedule(stats, part);
    MergeSchedule(part, output);
    stats.peakJetties = 1;
    stats.minChain = 8;
    RecordSchedule(stats, part);
    MergeSchedule(part, output);
    session.Record(output);
    EXPECT_EQ(session.counters.at("jetty_limit"), 8U);
    EXPECT_EQ(session.counters.at("peak_selected_jetties"), 4U);
    EXPECT_EQ(session.counters.at("peak_jetties"), 3U);
    EXPECT_EQ(session.counters.at("multi_jetty_groups"), 1U);
    EXPECT_EQ(session.counters.at("effective_chain_sum"), 8U);
}

TEST_F(NativeReadSessionTest, MergeRailTotalsAndDeepWindowHighWaterMarks)
{
    NativeReadStats stats;
    stats.autoBatches = 1;
    stats.selectedDepth = 16;
    stats.peakOutstandingWrs = 500;
    stats.readyReaps = 15;
    stats.railBytes = { 80, 32, 0, 10 };
    NativeReadReplyPb part;
    RecordSchedule(stats, part);
    MergeSchedule(part, output);
    stats.selectedDepth = 8;
    stats.peakOutstandingWrs = 200;
    stats.railBytes = { 12, 16 };
    RecordSchedule(stats, part);
    MergeSchedule(part, output);
    session.Record(output);
    EXPECT_EQ(session.counters.at("peak_depth"), 16U);
    EXPECT_EQ(session.counters.at("auto_depth_gt4"), 2U);
    EXPECT_EQ(session.counters.at("ready_reaps"), 30U);
    EXPECT_EQ(session.counters.at("peak_outstanding_wrs"), 500U);
    EXPECT_EQ(session.counters.at("rail_0_bytes"), 92U);
    EXPECT_EQ(session.counters.at("rail_1_bytes"), 48U);
    EXPECT_EQ(session.counters.at("rail_3_bytes"), 10U);
}

TEST(NativeReadProfile, DisjointClientClocksAndSuccessfulBatchesOnly)
{
    using Profile = ClientReadProfile;
    using Ns = std::chrono::nanoseconds;
    Profile profile;
    std::unordered_map<std::string, uint64_t> results{ { "read_ns", 123 } };
    Profile::Sample failed;
    failed.Mark(Profile::BUILD, failed.previous + Ns(500));
    profile.Snapshot(results);
    EXPECT_EQ(results.size(), 1u);

    Profile::Sample proxy;
    proxy.Mark(Profile::BUILD, proxy.previous + Ns(10));
    proxy.Mark(Profile::ADMIT, proxy.previous + Ns(20));
    proxy.Mark(Profile::CAPACITY, proxy.previous + Ns(30));
    proxy.Mark(Profile::PROXY_RPC, proxy.previous + Ns(40));
    proxy.Mark(Profile::PROXY_MAP, proxy.previous + Ns(50));
    proxy.Mark(Profile::FINISH, proxy.previous + Ns(60));
    profile.Record(proxy);
    profile.Snapshot(results);
    EXPECT_EQ(results.at("profile_batches"), 1u);
    EXPECT_EQ(results.at("client_total_ns"), 210u);
    EXPECT_EQ(results.at("client_direct_execute_ns"), 0u);

    Profile::Sample direct;
    direct.validateNs = 1;
    direct.resolveNs = 2;
    direct.spansNs = 5;
    direct.Mark(Profile::BUILD, direct.previous + Ns(1));
    direct.Mark(Profile::ADMIT, direct.previous + Ns(2));
    direct.Mark(Profile::CAPACITY, direct.previous + Ns(3));
    direct.Mark(Profile::DIRECT_LOOKUP, direct.previous + Ns(4));
    direct.Mark(Profile::DIRECT_ALLOC, direct.previous + Ns(5));
    direct.Mark(Profile::DIRECT_EXECUTE, direct.previous + Ns(6));
    direct.Mark(Profile::FINISH, direct.previous + Ns(7));
    profile.Record(direct);
    profile.Snapshot(results);
    EXPECT_EQ(results.at("profile_batches"), 2u);
    EXPECT_EQ(results.at("client_total_ns"), 238u);
    EXPECT_EQ(results.at("client_plan_validate_ns"), 1u);
    EXPECT_EQ(results.at("client_physical_resolve_ns"), 2u);
    EXPECT_EQ(results.at("client_bound_spans_ns"), 5u);
    EXPECT_EQ(results.at("client_build_ns"), 11u);
    EXPECT_EQ(results.at("client_admit_ns"), 22u);
    EXPECT_EQ(results.at("client_capacity_ns"), 33u);
    EXPECT_EQ(results.at("client_proxy_rpc_ns"), 40u);
    EXPECT_EQ(results.at("client_proxy_map_ns"), 50u);
    EXPECT_EQ(results.at("client_direct_lookup_ns"), 4u);
    EXPECT_EQ(results.at("client_direct_alloc_ns"), 5u);
    EXPECT_EQ(results.at("client_direct_execute_ns"), 6u);
    EXPECT_EQ(results.at("client_finish_ns"), 67u);
    EXPECT_EQ(results.at("read_ns"), 123u);
}

TEST_F(NativeReadSessionTest, OrderedControlFencesOutOfOrderResidentReads)
{
    EXPECT_EQ(ReadConcurrency(1), 1u);
    EXPECT_EQ(ReadConcurrency(3), 3u);
    EXPECT_EQ(ReadConcurrency(7), 7u);
    EXPECT_EQ(ReadConcurrency(0), 1u);
    EXPECT_EQ(ReadConcurrency(16), 1u);
    EXPECT_EQ(ReadConcurrency(8), 8u);
    ASSERT_TRUE(session.AdvanceProxy(5, Op::PREPARE, false));
    ASSERT_TRUE(session.AdvanceProxy(8, Op::READ, true));
    EXPECT_TRUE(session.AdvanceProxy(6, Op::READ, true));
    EXPECT_FALSE(session.AdvanceProxy(7, Op::READ, false));
    EXPECT_EQ(session.inbound.sequence, 8u);
    EXPECT_FALSE(session.AdvanceProxy(5, Op::READ, true));
    ASSERT_TRUE(session.AdvanceProxy(9, Op::TRIM, false));
    ASSERT_TRUE(session.AdvanceProxy(11, Op::READ, true));
    EXPECT_FALSE(session.AdvanceProxy(7, Op::READ, true));
    ASSERT_TRUE(session.AdvanceProxy(12, Op::CLEAR_PROXY, false));
    session.ClearBindings();
    ASSERT_TRUE(session.AdvanceProxy(14, Op::READ, false));
    ASSERT_TRUE(session.AdvanceProxy(16, Op::READ, true));
    EXPECT_FALSE(session.AdvanceProxy(11, Op::READ, true));
    EXPECT_FALSE(session.AdvanceProxy(13, Op::READ, true));
    ASSERT_TRUE(session.AdvanceProxy(17, Op::CLOSE, false));
    EXPECT_FALSE(session.AdvanceProxy(15, Op::READ, true));
    EXPECT_FALSE(session.AdvanceProxy(18, Op::READ, true));
}

bool WaitForBlocked(Session &state, size_t waiters)
{
    const auto end = Clock::now() + std::chrono::seconds(3);
    do {
        {
            std::lock_guard<std::mutex> lock(state.mutex);
            if (state.waiters >= waiters) {
                return true;
            }
        }
        std::this_thread::yield();
    } while (Clock::now() < end);
    return false;
}

TEST_F(NativeReadSessionTest, ProxyReadersOverlapAndTrimDrainsBeforeRebinding)
{
    session.mode = "worker";
    session.proxyKeys.emplace("x");
    std::vector<std::string> keys{ "x" };
    std::promise<void> firstReady, secondReady, release;
    auto end = release.get_future().share();
    auto read = [&](std::promise<void> &ready) {
        SessionAccess guard(session, &keys, 2);
        EXPECT_TRUE(guard.Concurrent());
        SessionAccess::Io io(&guard);
        ready.set_value();
        EXPECT_EQ(end.wait_for(std::chrono::seconds(5)), std::future_status::ready);
    };
    auto first = std::async(std::launch::async, read, std::ref(firstReady));
    auto second = std::async(std::launch::async, read, std::ref(secondReady));
    EXPECT_EQ(firstReady.get_future().wait_for(std::chrono::seconds(3)), std::future_status::ready);
    EXPECT_EQ(secondReady.get_future().wait_for(std::chrono::seconds(3)), std::future_status::ready);
    auto queued = std::async(std::launch::async, [&] {
        SessionAccess guard(session, &keys, 2);
        return !guard.Concurrent() && !session.Has("x");
    });
    EXPECT_TRUE(WaitForBlocked(session, 1));
    auto trim = std::async(std::launch::async, [&] {
        SessionAccess exclusive(session);
        EXPECT_EQ(session.inflight, 0u);
        session.proxyKeys.erase("x");
    });
    EXPECT_TRUE(WaitForBlocked(session, 2));
    release.set_value();
    first.get();
    second.get();
    trim.get();
    EXPECT_TRUE(queued.get());
    EXPECT_EQ(session.peakInflight, 2u);
    EXPECT_EQ(session.inflight, 0u);
    EXPECT_EQ(session.hotBatches, 2u);
    EXPECT_GE(session.queueWaits, 1u);
    EXPECT_GT(session.queueWaitNs, 0u);
}

TEST_F(NativeReadSessionTest, PublishReservesSequenceWhilePinnedReaderUsesImmutableHistory)
{
    session.id = "direct";
    session.mode = "client";
    const native_rows::ParentNames hot{ std::make_shared<native_rows::ParentName>("x") };
    const native_rows::ParentNames absent{ std::make_shared<native_rows::ParentName>("new") };
    std::future<void> blocked;
    {
        SessionAccess control(session);
        const auto sequence = session.NextSequence();
        {
            SessionAccess::PublishIo publish(control);
            auto reader = std::async(std::launch::async, [&] {
                PhysicalLookup lookup(hot);
                SessionAccess access(session, nullptr, 2, &lookup);
                EXPECT_TRUE(access.Concurrent());
                EXPECT_TRUE(session.publishing);
                EXPECT_EQ(lookup.bound.size(), 1u);
            });
            reader.get();
            blocked = std::async(std::launch::async, [&] {
                PhysicalLookup lookup(absent);
                SessionAccess access(session, nullptr, 2, &lookup);
                EXPECT_FALSE(access.Concurrent());
                EXPECT_FALSE(session.publishing);
                session.NextSequence();
            });
            EXPECT_TRUE(WaitForBlocked(session, 1));
        }
        EXPECT_EQ(session.sequence, sequence);
        EXPECT_FALSE(session.publishing);
    }
    blocked.get();
    EXPECT_EQ(session.inflight, 0u);
}

TEST_F(NativeReadSessionTest, PublishFailureRejoinsBeforeGrantRetirement)
{
    session.id = "direct";
    session.mode = "client";
    const native_rows::ParentNames hot{ std::make_shared<native_rows::ParentName>("x") };
    SessionAccess control(session);
    std::promise<void> active;
    std::future<void> reader;
    try {
        SessionAccess::PublishIo publish(control);
        reader = std::async(std::launch::async, [&] {
            PhysicalLookup lookup(hot);
            SessionAccess access(session, nullptr, 2, &lookup);
            SessionAccess::Io io(&access);
            active.set_value();
            EXPECT_TRUE(WaitForBlocked(session, 1));
        });
        active.get_future().wait();
        throw std::runtime_error("publish failed");
    } catch (const std::runtime_error &) {
        EXPECT_EQ(session.inflight, 0u);
        EXPECT_FALSE(session.publishing);
        EXPECT_EQ(session.draining, 0u);
    }
    reader.get();
}

TEST_F(NativeReadSessionTest, PhysicalReadersPinBindingsAndRecheckAfterQueuedInvalidation)
{
    session.id = "direct";
    session.mode = "client";
    const native_rows::ParentNames hot{ std::make_shared<native_rows::ParentName>("x") };
    std::promise<void> entered[2], done;
    auto release = done.get_future().share();
    auto read = [&](size_t lane) {
        PhysicalLookup lookup(hot);
        SessionAccess guard(session, nullptr, 2, &lookup);
        EXPECT_TRUE(guard.Concurrent());
        ASSERT_EQ(lookup.bound.size(), 1u);
        SessionAccess::Io io(&guard);
        entered[lane].set_value();
        EXPECT_EQ(release.wait_for(std::chrono::seconds(5)), std::future_status::ready);
        EXPECT_EQ(lookup.bound.front()->version(), 17u);
    };
    auto first = std::async(std::launch::async, read, 0);
    auto second = std::async(std::launch::async, read, 1);
    for (auto &ready : entered) {
        EXPECT_EQ(ready.get_future().wait_for(std::chrono::seconds(3)), std::future_status::ready);
    }
    auto waiting = std::async(std::launch::async, [&] {
        PhysicalLookup lookup(hot);
        SessionAccess guard(session, nullptr, 2, &lookup);
        return !guard.Concurrent() && lookup.bound.empty();
    });
    EXPECT_TRUE(WaitForBlocked(session, 1));
    auto drop = std::async(std::launch::async, [&] {
        SessionAccess exclusive(session);
        EXPECT_EQ(session.inflight, 0u);
        session.Invalidate({ "x" });
    });
    EXPECT_TRUE(WaitForBlocked(session, 2));
    done.set_value();
    first.get();
    second.get();
    drop.get();
    EXPECT_TRUE(waiting.get());
    EXPECT_EQ(session.peakInflight, 2u);
    EXPECT_EQ(session.hotBatches, 2u);
    EXPECT_EQ(session.inflight, 0u);
}

TEST_F(NativeReadSessionTest, PhysicalAdmissionNeverTreatsAnEmptyKeyVectorAsAPin)
{
    session.id = "direct";
    session.mode = "client";
    const std::vector<std::string> empty;
    const native_rows::ParentNames hot{ std::make_shared<native_rows::ParentName>("x") };
    const native_rows::ParentNames mixed{ hot.front(), std::make_shared<native_rows::ParentName>("absent") };
    {
        PhysicalLookup lookup(mixed);
        SessionAccess guard(session, &empty, 4, &lookup);
        EXPECT_FALSE(guard.Concurrent());
        EXPECT_TRUE(lookup.bound.empty());
    }
    {
        PhysicalLookup lookup(hot);
        SessionAccess guard(session, &empty, 1, &lookup);
        EXPECT_FALSE(guard.Concurrent());
        ASSERT_EQ(lookup.bound.size(), 1u);
        EXPECT_EQ(lookup.bound.front(), &session.bindings.at("x"));
    }
    session.closed = true;
    PhysicalLookup lookup(hot);
    SessionAccess guard(session, &empty, 4, &lookup);
    EXPECT_FALSE(guard.Concurrent());
    EXPECT_TRUE(lookup.bound.empty());
}

TEST_F(NativeReadSessionTest, SimultaneousUndrainedReadsRetainBothDestinations)
{
    std::vector<std::string> keys{ "x" };
    std::promise<void> started, second;
    auto posted = second.get_future().share();
    auto issue = [&](bool slow) {
        NativeReadReplyPb reply;
        auto target = std::make_shared<int>(slow ? 1 : 2);
        auto submit = [&](const auto &spans, NativeReadStats &stats) {
            EXPECT_EQ(spans[0].remote.seg_data_offset(), 256);
            if (slow) {
                started.set_value();
                EXPECT_EQ(posted.wait_for(std::chrono::seconds(3)), std::future_status::ready);
            }
            stats.drained = false;
            return Status(K_RUNTIME_ERROR, "lost completion");
        };
        SessionAccess guard(session, &keys, 2);
        auto rc = Execute(session, rows, [](const Part &p) -> const std::string & { return p.key; },
                          [](const Part &p) { return p.offset; }, [](const Part &p) { return p.length; },
                          584, target, reply, submit, &guard);
        EXPECT_TRUE(rc.IsError());
        EXPECT_EQ(reply.bytes(), 0u);
        if (!slow) {
            second.set_value();
        }
    };
    auto first = std::async(std::launch::async, issue, true);
    EXPECT_EQ(started.get_future().wait_for(std::chrono::seconds(3)), std::future_status::ready);
    issue(false);
    first.get();
    ASSERT_TRUE(session.quarantine);
    ASSERT_EQ(session.additionalCount, 1u);
    EXPECT_EQ(*static_cast<int *>(session.quarantine.get()), 2);
    EXPECT_EQ(*static_cast<int *>(session.additionalHolds[0].get()), 1);
    EXPECT_TRUE(Run().IsError());
    EXPECT_EQ(calls, 0);
    session.quarantine.reset();
    session.additionalHolds[0].reset();
}

TEST_F(NativeReadSessionTest, UnknownAndMixedKeysCannotBorrowGrantTable)
{
    std::vector<std::string> bound{ "x" }, mixed{ "x", "y" };
    {
        SessionAccess guard(session, &mixed, 4);
        EXPECT_FALSE(guard.Concurrent());
    }
    {
        SessionAccess guard(session, &bound, 1);
        EXPECT_FALSE(guard.Concurrent());
    }
    {
        SessionAccess guard(session, &bound, 4);
        EXPECT_TRUE(guard.Concurrent());
    }
    session.closed = true;
    SessionAccess guard(session, &bound, 4);
    EXPECT_FALSE(guard.Concurrent());
}

TEST_F(NativeReadSessionTest, BoundToOriginalRegistration)
{
    EXPECT_FALSE(session.MatchRegistration("", "tenant"));
    EXPECT_TRUE(session.MatchRegistration("id", "tenant"));
    EXPECT_TRUE(session.MatchRegistration("id", "tenant"));
    EXPECT_FALSE(session.MatchRegistration("id", "other"));
    EXPECT_FALSE(session.MatchRegistration("next", "tenant"));
    session.Reset();
    EXPECT_TRUE(session.MatchRegistration("next", "tenant"));
}

TEST_F(NativeReadSessionTest, ShortReadAfterShmLockHeader)
{
    GetRspPb::ObjectInfoPb view;
    view.set_shm_id("slot");
    view.set_offset(32);
    view.set_metadata_size(128);
    view.set_data_size(1);
    view.set_mmap_size(161);
    EXPECT_TRUE(ValidShmWindow(view, 1));
    view.set_mmap_size(160);
    EXPECT_FALSE(ValidShmWindow(view, 1));
    view.set_metadata_size(INT64_MAX);
    EXPECT_FALSE(ValidShmWindow(view, 1));
    view.set_metadata_size(-1);
    EXPECT_FALSE(ValidShmWindow(view, 1));
    view.set_metadata_size(0);
    EXPECT_TRUE(ValidShmWindow(view, 1));
    EXPECT_FALSE(ValidShmWindow(view, 2));
}

TEST_F(NativeReadSessionTest, BoundedBindingWindow)
{
    NativeReadReplyPb stats;
    stats.set_binds(5);
    session.mode = "worker";
    session.proxyKeys = { "a", "b", "c", "d", "e" };
    session.Record(stats);
    EXPECT_FALSE(session.Rotate(3, 8));
    EXPECT_TRUE(session.Rotate(4, 8));
    session.Reset();
    EXPECT_FALSE(session.Rotate(4, 8));
    EXPECT_EQ(session.counters.at("peak_keys"), 5);
}

TEST_F(NativeReadSessionTest, ExactReadAndReuse)
{
    ASSERT_TRUE(CheckGrant(session.bindings.at("x")).IsOk());
    ASSERT_TRUE(Run().IsOk());
    ASSERT_TRUE(Run().IsOk());
    EXPECT_EQ(calls, 2);
    EXPECT_EQ(output.bytes(), 584);
    session.Record(output);
    EXPECT_EQ(session.counters.at("intervals"), 2u);
    EXPECT_EQ(session.counters.at("completion_groups"), 1u);
    EXPECT_EQ(session.counters.at("dst_sges"), 2u);
    EXPECT_EQ(session.counters.at("post_ns"), 10u);
    EXPECT_EQ(session.counters.at("wait_ns"), 90u);
    EXPECT_FALSE(session.quarantine);
    session.Reset();
    EXPECT_TRUE(Run().IsError());
    EXPECT_EQ(calls, 2);
}

TEST_F(NativeReadSessionTest, RejectBeforeSubmit)
{
    EXPECT_TRUE(Run(585).IsError());
    EXPECT_TRUE(Run(583).IsError());
    rows.back().offset = 37439;
    EXPECT_TRUE(Run().IsError());
    rows.back().offset = UINT64_MAX;
    EXPECT_TRUE(Run().IsError());
    session.bindings.at("x").clear_instance_id();
    EXPECT_TRUE(CheckGrant(session.bindings.at("x")).IsError());
    EXPECT_EQ(calls, 0);
}

TEST_F(NativeReadSessionTest, UnknownCompletionFencesReentry)
{
    drained = false;
    fail = true;
    complete = 1;
    ASSERT_TRUE(Run().IsError());
    EXPECT_EQ(output.bytes(), 0);
    EXPECT_EQ(session.quarantine.get(), slot.get());
    EXPECT_TRUE(Run().IsError());
    EXPECT_EQ(calls, 1);
    session.quarantine.reset();  // Simulate a device drain.
}

TEST_F(NativeReadSessionTest, DrainedErrorNeverPublishesShortResult)
{
    complete = 1;
    EXPECT_TRUE(Run().IsError());
    EXPECT_EQ(output.bytes(), 0);
    EXPECT_FALSE(session.quarantine);
    complete = 2;
    fail = true;
    EXPECT_TRUE(Run().IsError());
    EXPECT_EQ(output.bytes(), 0);
}

TEST_F(NativeReadSessionTest, GrantGroupsShareAndIncrementallyRetire)
{
    auto &owners = session.grants;
    owners.Add("d1", { "x", "x", "a" });
    owners.Add("d2", { "x", "b" });
    owners.Add("d1", { "a" });
    EXPECT_EQ(owners.Count(), 2u);
    EXPECT_EQ(owners.Keys(), 3u);
    EXPECT_EQ(owners.LastHolders("d1"), std::vector<std::string>{ "a" });
    EXPECT_EQ(owners.LastHolders("d2"), std::vector<std::string>{ "b" });
    // A missing DROP reply leaves the membership intact for retry.
    EXPECT_EQ(owners.LastHolders("d1"), std::vector<std::string>{ "a" });
    owners.Forget("d1");
    owners.Forget("d1");
    EXPECT_FALSE(owners.Held("a"));
    EXPECT_TRUE(owners.Held("x"));
    EXPECT_EQ(owners.LastHolders("d2").size(), 2u);
    owners.Forget("d2");
    EXPECT_EQ(owners.Count(), 0u);
    EXPECT_EQ(owners.Keys(), 0u);
}

TEST_F(NativeReadSessionTest, GrantControlFencesDelayedCompletionAndClose)
{
    GrantFence fence;
    EXPECT_FALSE(fence.Advance(0, Op::BIND));
    ASSERT_TRUE(fence.Advance(1, Op::BIND));
    ASSERT_TRUE(fence.Advance(2, Op::DROP));
    EXPECT_FALSE(fence.Advance(1, Op::BIND));
    EXPECT_FALSE(fence.Advance(2, Op::BIND));
    EXPECT_TRUE(fence.Advance(2, Op::DROP));
    EXPECT_TRUE(fence.Advance(3, Op::BIND));
    EXPECT_TRUE(fence.Advance(4, Op::RELEASE));
    EXPECT_FALSE(fence.Advance(5, Op::BIND));
    EXPECT_TRUE(fence.Advance(6, Op::RELEASE));
    EXPECT_TRUE(session.inbound.Advance(1, Op::PREPARE));
    EXPECT_TRUE(session.inbound.Advance(3, Op::TRIM));
    EXPECT_FALSE(session.inbound.Advance(2, Op::READ));
    EXPECT_TRUE(session.inbound.Advance(4, Op::CLOSE));
    EXPECT_FALSE(session.inbound.Advance(5, Op::READ));
}

TEST_F(NativeReadSessionTest, GrantControlPreservesRegistrationAndCounters)
{
    session.mode = "client";
    session.grants.Add("held", { "x" });
    ASSERT_TRUE(session.Has("x"));
    session.UpdateGauge();
    EXPECT_EQ(session.counters.at("held_keys"), 1u);
    EXPECT_EQ(session.counters.at("grant_sets"), 1u);
    EXPECT_EQ(session.counters.at("resident_keys"), 1u);
    auto seq = session.NextSequence();
    session.Reset();
    EXPECT_GT(session.NextSequence(), seq);
    EXPECT_EQ(session.counters.at("held_keys"), 0u);
    EXPECT_EQ(session.counters.at("grant_sets"), 0u);
    EXPECT_EQ(session.counters.at("resident_keys"), 0u);
    session.mode = "worker";
    session.proxyKeys.insert("z");
    session.UpdateGauge();
    EXPECT_TRUE(session.Has("z"));
    EXPECT_EQ(session.residentKeys, 1u);
}

TEST_F(NativeReadSessionTest, UnacknowledgedDropIsNotReadableAndRetryIsIdempotent)
{
    for (auto mode : { "worker", "client" }) {
        session.Reset();
        session.mode = mode;
        if (session.mode == "worker") {
            session.proxyKeys.insert("k");
        } else {
            session.bindings["k"].set_size(64);
        }
        session.grants.Add("owner", { "k" });
        session.UpdateGauge();
        ASSERT_EQ(session.counters.at("resident_keys"), 1u);
        session.Invalidate({ "k" });
        EXPECT_FALSE(session.Has("k"));
        EXPECT_EQ(session.counters.at("resident_keys"), 0u);
        EXPECT_EQ(session.counters.at("pending_drops"), 1u);
        ASSERT_EQ(session.grants.LastHolders("owner").size(), 1u);
        session.Invalidate({ "k" });
        session.ConfirmDrop({ "k" });
        session.grants.Forget("owner");
        session.UpdateGauge();
        EXPECT_EQ(session.counters.at("held_keys"), 0u);
        EXPECT_EQ(session.counters.at("pending_drops"), 0u);
        EXPECT_EQ(session.counters.at("resident_keys"), 0u);
    }
}

TEST_F(NativeReadSessionTest, BatchGrantRetiresOnlySelectedLastReferences)
{
    auto &grants = session.grants;
    grants.Add("batch", { "a", "b", "c" });
    grants.Add("shared", { "b" });
    const auto drop = grants.LastHolders("batch", { "a", "b", "missing" });
    ASSERT_EQ(drop.size(), 1u);
    EXPECT_EQ(drop.front(), "a");
    grants.Remove("batch", "a");
    grants.Remove("batch", "b");
    EXPECT_EQ(grants.LastHolders("batch"), std::vector<std::string>{ "c" });
    EXPECT_TRUE(grants.Held("b"));
    EXPECT_FALSE(grants.Held("a"));
}

TEST_F(NativeReadSessionTest, SharedMembershipSurvivesGrowthAndDeletes)
{
    auto &sets = session.grants;
    sets.Add("first", { "shared" });
    for (int i = 0; i < 5000; ++i) {
        sets.Add("other", { "shared", std::to_string(i) });
    }
    EXPECT_TRUE(sets.Contains("first", "shared"));
    EXPECT_TRUE(sets.LastHolders("first").empty());
    EXPECT_EQ(sets.Keys(), 5001U);
    sets.Forget("other");
    EXPECT_TRUE(sets.Sole("first"));
    EXPECT_EQ(sets.LastHolders("first"), std::vector<std::string>{ "shared" });
    sets.Forget("first");
    EXPECT_EQ(sets.Keys(), 0U);
}

TEST_F(NativeReadSessionTest, LastGroupClearPreservesTransportAndRejectsStaleWork)
{
    session.id = "session";
    session.mode = "client";
    session.grants.Add("single", { "x" });
    session.UpdateGauge();
    ASSERT_TRUE(session.CanClear("single"));
    EXPECT_FALSE(session.CanClear("missing"));
    session.grants.Add("alias", { "x" });
    EXPECT_FALSE(session.CanClear("single"));
    session.grants.Forget("alias");
    session.bindings["lazy"].set_size(512);
    session.UpdateGauge();
    EXPECT_FALSE(session.CanClear("single"));
    session.bindings.erase("lazy");
    session.UpdateGauge();
    session.pendingDrops.insert("failed");
    EXPECT_FALSE(session.CanClear("single"));
    session.pendingDrops.clear();
    session.quarantine = slot;
    EXPECT_FALSE(session.CanClear("single"));
    session.quarantine.reset();
    ASSERT_TRUE(session.inbound.Advance(9, Op::CLEAR));
    session.closed = true;
    EXPECT_TRUE(Run().IsError());
    EXPECT_EQ(calls, 0);
    ASSERT_TRUE(session.CanClear("single"));
    session.ClearBindings();
    EXPECT_TRUE(session.bindings.empty());
    EXPECT_EQ(session.id, "session");
    EXPECT_EQ(session.grants.Keys(), 0U);
    EXPECT_FALSE(session.inbound.Advance(8, Op::BIND));
    EXPECT_TRUE(session.inbound.Advance(10, Op::BIND));
    EXPECT_FALSE(session.closed);
    EXPECT_TRUE(Run().IsError());
    EXPECT_EQ(calls, 0);
}

TEST_F(NativeReadSessionTest, ProxyClearRetainsPeerFenceAndHandlesMixedLazySet)
{
    session.mode = "worker";
    session.peers["B"] = "peer-session";
    session.grants.Add("held", { "x" });
    session.proxyKeys.insert("lazy");
    session.UpdateGauge();
    EXPECT_FALSE(session.CanClear("held"));
    session.proxyKeys = { "x" };
    EXPECT_TRUE(session.CanClear("held"));
    ASSERT_TRUE(session.inbound.Advance(1, Op::CLEAR_PROXY));
    session.ClearBindings();
    EXPECT_EQ(session.peers.at("B"), "peer-session");
    EXPECT_FALSE(session.Has("x"));
    EXPECT_FALSE(session.inbound.Advance(1, Op::READ));
    EXPECT_TRUE(session.inbound.Advance(2, Op::READ));
}

TEST_F(NativeReadSessionTest, DetachedRegistrationRejectsEvenNewerDirectOrProxyCommands)
{
    GrantFence fence;
    ASSERT_TRUE(fence.Advance(7, Op::BIND));
    fence.detached = true;
    for (auto op : { Op::BIND, Op::RELEASE, Op::DROP, Op::CLEAR, Op::PREPARE, Op::READ, Op::CLEAR_PROXY }) {
        EXPECT_FALSE(fence.Advance(8, op));
    }
    EXPECT_NE(ClientPrefix("abc") + "d", ClientPrefix("ab") + "cd");
    EXPECT_NE(ClientPrefix("ab"), ClientPrefix("abc").substr(0, ClientPrefix("ab").size()));
}

TEST_F(NativeReadSessionTest, PrivateTicketIsBinaryAndBoundToOneRegistration)
{
    const std::string id(UUID_SIZE, '\0');
    const std::string registration("r\0x", 3);
    const auto ticket = RecoveryTicket("immutable", id, registration);
    NativeReadRequestPb request;
    std::string key;
    EXPECT_FALSE(ParseRecovery("", key, request));
    EXPECT_FALSE(ParseRecovery(RecoveryTicket("x", id, ""), key, request));
    EXPECT_FALSE(ParseRecovery(RecoveryTicket("x", id, std::string(257, 'z')), key, request));
    ASSERT_TRUE(ParseRecovery(ticket, key, request));
    EXPECT_EQ(key, "immutable");
    request.set_operation(Op::RECOVER);
    NativeReadRequestPb restored;
    ASSERT_TRUE(restored.ParseFromString(request.SerializeAsString()));
    EXPECT_EQ(restored.session(), id);
    EXPECT_EQ(restored.retired_registration(), registration);
}

TEST_F(NativeReadSessionTest, GrantControlRoundTrip)
{
    for (auto operation : { Op::BIND, Op::PREPARE, Op::TRIM, Op::DROP, Op::RELEASE, Op::CLOSE,
                            Op::CLEAR, Op::CLEAR_PROXY, Op::RECOVER }) {
        NativeReadRequestPb control;
        control.set_operation(operation);
        control.set_session("nonce");
        control.set_sequence(session.NextSequence());
        NativeReadRequestPb inbound;
        ASSERT_TRUE(inbound.ParseFromString(control.SerializeAsString()));
        EXPECT_EQ(inbound.operation(), operation);
        EXPECT_EQ(inbound.sequence(), control.sequence());
        NativeReadReplyPb reply;
        reply.set_sequence(control.sequence());
        NativeReadReplyPb ack;
        ASSERT_TRUE(ack.ParseFromString(reply.SerializeAsString()));
        EXPECT_EQ(ack.sequence(), inbound.sequence());
        EXPECT_EQ(ack.bytes(), 0u);
        EXPECT_EQ(ack.wrs(), 0u);
    }
}

TEST_F(NativeReadSessionTest, GrantedSpansValidateBeforePostingAndResetAtPeerBoundary)
{
    GrantedSpans spans(2);
    const auto &grant = session.bindings.at("x");
    auto submit = [this](const auto &rows, NativeReadStats &stats) {
        ++calls;
        EXPECT_EQ(rows.size(), 1U);
        EXPECT_EQ(&rows[0].remote, &session.bindings.at("x").urma_info());
        stats.bytes = rows[0].length;
        stats.completed = stats.wrs = 1;
        return Status::OK();
    };
    EXPECT_TRUE(spans.Append(grant, 37439, 2).IsError());
    ASSERT_TRUE(spans.Append(grant, 0, 584).IsOk());
    EXPECT_TRUE(spans.Read(session, 583, slot, output, submit, nullptr).IsError());
    EXPECT_EQ(calls, 0);
    ASSERT_TRUE(spans.Read(session, 584, slot, output, submit, nullptr).IsOk());
    spans.Reset();
    ASSERT_TRUE(spans.Append(grant, 37432, 8).IsOk());
    ASSERT_TRUE(spans.Read(session, 8, slot, output, submit, nullptr).IsOk());
    EXPECT_EQ(calls, 2);
    EXPECT_EQ(output.intervals(), 1U);
    EXPECT_EQ(output.bytes(), 8U);
}

TEST_F(NativeReadSessionTest, PlaneWireNeedsExplicitAcknowledgement)
{
    GetReqPb req;
    req.mutable_native_read()->set_operation(Op::READ);
    req.mutable_native_read()->set_c4_planes(true);
    GetReqPb decoded;
    ASSERT_TRUE(decoded.ParseFromString(req.SerializeAsString()));
    EXPECT_TRUE(decoded.native_read().c4_planes());
    GetRspPb rsp;
    EXPECT_FALSE(rsp.native_read().c4_planes());
    auto *summary = rsp.mutable_native_read();
    summary->set_c4_planes(true);
    summary->set_trace_proxy_window_ns(1234);
    GetRspPb reply;
    ASSERT_TRUE(reply.ParseFromString(rsp.SerializeAsString()));
    EXPECT_TRUE(reply.native_read().c4_planes());
    EXPECT_EQ(reply.native_read().trace_proxy_window_ns(), 1234U);
}

TEST_F(NativeReadSessionTest, NativeControlRoundTrip)
{
    GetReqPb req;
    req.mutable_native_read()->set_operation(Op::BIND);
    req.mutable_native_read()->set_session(std::string(16, 'x'));
    GetReqPb received;
    ASSERT_TRUE(received.ParseFromString(req.SerializeAsString()));
    EXPECT_EQ(received.native_read().operation(), Op::BIND);
    EXPECT_EQ(received.native_read().session(), std::string(16, 'x'));
    GetRspPb rsp;
    *rsp.mutable_native_read()->add_grants() = session.bindings.at("x");
    GetRspPb parsed;
    ASSERT_TRUE(parsed.ParseFromString(rsp.SerializeAsString()));
    ASSERT_EQ(parsed.native_read().grants_size(), 1);
    EXPECT_EQ(parsed.native_read().grants(0).version(), 17);
}
}  // namespace
}  // namespace native_read
}  // namespace object_cache
}  // namespace datasystem
