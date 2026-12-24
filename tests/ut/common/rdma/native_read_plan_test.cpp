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
#include <thread>
#include "datasystem/common/rdma/native_read_plan.h"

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
            out.keys[j] = list[j].destination;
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
            EXPECT_GE(out.keys[j - 1], 2048u);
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

TEST(NativeReadPlan, WaitOnceForConcurrentCompletions)
{
    CompletionGroup<AsyncSignal> group(CHAIN);
    auto poll = [&](size_t first) {
        for (size_t i = first; i < CHAIN; i += 2) {
            group.Complete(i, false);
        }
    };
    std::thread even(poll, 0);
    std::thread odd(poll, 1);
    EXPECT_TRUE(group.Success(CHAIN, 5000));
    even.join();
    odd.join();
    EXPECT_TRUE(group.Success(CHAIN, 0));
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
            out.keys[0] = p->destination;
            return Result{};
        };
        auto wait = [&](size_t, const Submitted &out, uint64_t &completed) {
            EXPECT_EQ(out.keys[0], 500 + waits++);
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
}  // namespace
}  // namespace datasystem::urma_read
