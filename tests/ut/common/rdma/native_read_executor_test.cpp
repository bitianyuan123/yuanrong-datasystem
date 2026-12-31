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
#include <stdexcept>
#include <string>
#include "datasystem/common/object_cache/native_row_pipeline.h"
#include "datasystem/common/rdma/native_read_executor.h"

namespace datasystem::urma_read {
#ifdef __linux__
namespace {
std::string TwoCpus(std::array<int, 2> &cpus)
{
    cpu_set_t mask;
    if (sched_getaffinity(0, sizeof(mask), &mask)) {
        return {};
    }
    size_t n = 0;
    for (int i = 0; i < CPU_SETSIZE; ++i) {
        if (CPU_ISSET(i, &mask)) {
            cpus[n++] = i;
            if (n == cpus.size()) {
                return std::to_string(cpus[0]) + "," + std::to_string(cpus[1]);
            }
        }
    }
    return {};
}

TEST(NativeReadExecutor, RejectsInvalidOrSharedPollCpus)
{
    std::array<int, 2> cpus{};
    auto mask = TwoCpus(cpus);
    EXPECT_FALSE(PipelineWorkers(nullptr, 2, nullptr, nullptr).Valid());
    EXPECT_FALSE(PipelineWorkers("0,0", 2, nullptr, nullptr).Valid());
    EXPECT_FALSE(PipelineWorkers("a,b", 2, nullptr, nullptr).Valid());
    EXPECT_FALSE(PipelineWorkers(mask.c_str(), 2, "1001", nullptr).Valid());
    EXPECT_FALSE(PipelineWorkers(mask.c_str(), 2, "32", mask.c_str()).Valid());
}

TEST(NativeReadExecutor, ReusesPinnedRanksAndJoinsBeforeRethrowing)
{
    std::array<int, 2> cpus{};
    auto mask = TwoCpus(cpus);
    if (mask.empty()) {
        GTEST_SKIP();
    }
    for (const auto *spin : { "0", "32" }) {
        PipelineWorkers workers(mask.c_str(), 2, spin, nullptr);
        ASSERT_TRUE(workers.Valid());
        std::array<size_t, 2> seen{};
        std::array<int, 2> cores{};
        auto job = [&](size_t i) {
            ++seen[i];
            cores[i] = sched_getcpu();
        };
        auto fail = [&](size_t rank) {
            if (!rank) {
                throw std::runtime_error("cancel rank");
            }
            job(rank);
        };
        EXPECT_FALSE(workers.TryRun(1, job));
        EXPECT_THROW(workers.TryRun(2, fail), std::runtime_error);
        EXPECT_EQ(seen[1], 1u);
        for (size_t n = 1; n <= 512; ++n) {
            ASSERT_TRUE(workers.TryRun(2, job));
            EXPECT_EQ(seen[0], n);
            EXPECT_EQ(seen[1], n + 1);
            EXPECT_EQ(cores, cpus);
        }
    }
}

TEST(NativeReadExecutor, RetryOnControllerAfterNarrowFirstUseWithoutChangingAffinity)
{
    std::array<int, 2> cpus{};
    auto mask = TwoCpus(cpus);
    if (mask.empty()) {
        GTEST_SKIP();
    }
    cpu_set_t before, after;
    ASSERT_EQ(sched_getaffinity(0, sizeof(before), &before), 0);
    IssuerPool pool;
    auto get = [&] { return pool.Get(mask.c_str(), 2, "0", nullptr, 1); };
    native_rows::ReadLane reader(cpus[0]);
    EXPECT_EQ(reader.Post(get).get(), nullptr);
    auto *team = get();
    ASSERT_NE(team, nullptr);
    std::array<int, 2> seen{};
    EXPECT_TRUE(reader.Post([&] {
        auto run = [&](size_t i) { seen[i] = sched_getcpu(); };
        cpu_set_t child;
        return get() == team && team->TryRun(2, run) && !sched_getaffinity(0, sizeof(child), &child)
               && CPU_COUNT(&child) == 1 && CPU_ISSET(cpus[0], &child);
    }).get());
    EXPECT_EQ(seen, cpus);
    EXPECT_THROW(reader.Post([&] { native_rows::ReadLane denied(cpus[1]); }).get(), std::invalid_argument);
    ASSERT_EQ(sched_getaffinity(0, sizeof(after), &after), 0);
    EXPECT_TRUE(CPU_EQUAL(&before, &after));
}

TEST(NativeReadExecutor, BalancedLaneSkipsBusyReaderAndPreservesRetirementOrder)
{
    native_rows::ReadLanes lanes({ -1, -1 }, true, true);
    auto first = lanes.Next();
    std::promise<void> resume, started;
    auto pause = resume.get_future();
    auto read = first->Post([&] {
        started.set_value();
        pause.wait();
        return pthread_self();
    });
    started.get_future().wait();
    auto returned = first->Post([] { return pthread_self(); }, true);
    auto second = lanes.Next();
    EXPECT_NE(first, second);
    EXPECT_EQ(second, lanes.Next());
    EXPECT_EQ(second->Post([] { return 42; }).get(), 42);
    EXPECT_EQ(returned.wait_for(std::chrono::seconds(0)), std::future_status::timeout);
    resume.set_value();
    EXPECT_TRUE(pthread_equal(read.get(), returned.get()));
    const auto stats = lanes.Stats();
    EXPECT_EQ(stats.at("read_index_lane_jobs"), 3U);
    EXPECT_EQ(stats.at("read_index_lane_retire_jobs"), 1U);
    EXPECT_GT(stats.at("read_index_lane_retire_queue_ns"), 0U);
    EXPECT_LE(stats.at("read_index_lane_wakes"), 2U);
    EXPECT_GE(stats.at("read_index_lane_high_watermark"), 1U);
}

TEST(NativeReadExecutor, ManyProducersKeepBoundedLaneLiveAfterFailures)
{
    native_rows::ReadLane lane(-1, true);
    std::array<std::future<size_t>, 4> clients;
    for (auto &client : clients) {
        client = std::async(std::launch::async, [&lane] {
            std::vector<std::future<int>> jobs;
            for (int i = 0; i < 256; ++i) {
                jobs.emplace_back(lane.Post([i] {
                    if (i % 64 == 0) {
                        throw std::logic_error("injected");
                    }
                    return i;
                }));
            }
            size_t ok = 0;
            for (auto &job : jobs) {
                try {
                    ok += job.get() != 0;
                } catch (const std::logic_error &) {
                }
            }
            return ok;
        });
    }
    for (auto &client : clients) {
        EXPECT_EQ(client.get(), 252U);
    }
    EXPECT_EQ(lane.Stats().jobs, 1024U);
    EXPECT_LE(lane.Stats().highWatermark, 8U);
}

TEST(NativeReadExecutor, BoundedIdleSpinStillParksAndDrains)
{
    EXPECT_THROW(native_rows::ReadLane(-1, true, false, 101), std::invalid_argument);
    native_rows::ReadLane lane(-1, true, true, 4);
    for (int i = 0; i < 256; ++i) {
        ASSERT_EQ(lane.Post([i] { return i; }, i % 2).get(), i);
        if (i % 16 == 0) {
            std::this_thread::sleep_for(std::chrono::microseconds(100));
        }
    }
    const auto stats = lane.Stats();
    EXPECT_EQ(stats.jobs, 256U);
    EXPECT_EQ(stats.retireJobs, 128U);
    EXPECT_GT(stats.spins, 0U);
    EXPECT_GE(stats.spins, stats.spinHits);
}

TEST(NativeReadExecutor, FuturePublicationAndLaneShutdown)
{
    for (bool notify : { false, true }) {
        for (bool ticket : { false, true }) {
            native_rows::LaneFuture<int> last;
            {
                native_rows::ReadLane lane(-1, true, false, 0, notify, ticket);
                std::promise<void> release;
                auto latch = release.get_future().share();
                auto blocked = lane.PostTicket([latch] {
                    latch.wait();
                    return std::make_unique<int>(42);
                });
                EXPECT_FALSE(blocked.Ready());
                release.set_value();
                blocked.wait();
                EXPECT_TRUE(blocked.Ready());
                EXPECT_EQ(*blocked.get(), 42);
                EXPECT_FALSE(blocked.valid());
                EXPECT_THROW(blocked.get(), std::future_error);
                auto failure = lane.PostTicket([]() -> int { throw std::logic_error("cancel"); }, true);
                EXPECT_THROW(failure.get(), std::logic_error);
                EXPECT_FALSE(failure.valid());
                for (int i = 0; i < 128; ++i) {
                    (void)lane.PostTicket([i] { return i; });
                }
                last = lane.PostTicket([] { return 999; }, true);
                const auto counters = lane.Stats();
                EXPECT_EQ(counters.jobs, 131u);
                EXPECT_EQ(counters.doorbellJobs, notify ? counters.jobs : 0u);
                EXPECT_EQ(counters.directJobs, ticket ? counters.jobs : 0u);
            }
            EXPECT_TRUE(last.Ready());
            EXPECT_EQ(last.get(), 999);
        }
    }
}

TEST(NativeReadExecutor, ManyTicketPublishersAndConsumers)
{
    native_rows::ReadLane lane(-1, true, true, 2, true, true);
    std::array<std::future<size_t>, 4> clients;
    for (auto &client : clients) {
        client = std::async(std::launch::async, [&lane] {
            std::vector<native_rows::LaneFuture<size_t>> jobs;
            for (size_t i = 0; i < 512; ++i) {
                jobs.emplace_back(lane.PostTicket([i] {
                    if (i % 64 == 0) {
                        throw std::runtime_error("error");
                    }
                    return i;
                }, i % 2 == 0));
            }
            size_t ok = 0;
            for (size_t i = 0; i < jobs.size(); ++i) {
                try {
                    ok += jobs[i].get() == i;
                } catch (const std::runtime_error &) {
                    ok += (i % 64 == 0);
                }
            }
            return ok;
        });
    }
    for (auto &client : clients) {
        EXPECT_EQ(client.get(), 512u);
    }
    EXPECT_EQ(lane.Stats().directJobs, 2048u);
    EXPECT_EQ(lane.Stats().retireJobs, 1024u);
    EXPECT_LE(lane.Stats().highWatermark, 8u);
}

TEST(NativeReadExecutor, IdleTimingsCountSyscallsNotPostedPermits)
{
    PollControl poll;
    poll.config.stats = 1;
    poll.config.spin = 2;
    poll.config.idleUs = 256;
    const timespec delay{ 0, 1000 };
    poll.doorbell.Kick();
    poll.Rest(delay, true);
    EXPECT_EQ(poll.stats.futexWaits, 0u);
    EXPECT_EQ(poll.stats.idleRests, 1u);
    EXPECT_EQ(poll.stats.kicks, 1u);
    poll.Rest(delay);
    EXPECT_EQ(poll.stats.futexWaits, 1u);
    EXPECT_EQ(poll.stats.idleTimeouts, 0u);
    EXPECT_EQ(poll.stats.idleRests, 1u);
    poll.Rest(delay, true);
    EXPECT_EQ(poll.stats.futexWaits, 2u);
    EXPECT_EQ(poll.stats.idleRests, 2u);
    EXPECT_LE(poll.stats.idleTimeouts, 1u);
    EXPECT_GE(poll.stats.restNs, poll.stats.idleNs);
}

TEST(NativeReadExecutor, TwoTeamsCanOverlapAndReuseAvailableRanks)
{
    cpu_set_t mask;
    ASSERT_EQ(sched_getaffinity(0, sizeof(mask), &mask), 0);
    if (CPU_COUNT(&mask) < 4) {
        GTEST_SKIP();
    }
    std::array<int, 4> cpu{};
    std::string list;
    for (int i = 0, n = 0; i < CPU_SETSIZE && n < 4; ++i) {
        if (CPU_ISSET(i, &mask)) {
            list += (n ? "," : "") + std::to_string(i);
            cpu[n++] = i;
        }
    }
    PipelineWorkers pool(list.c_str(), 2, "0", nullptr, 2);
    ASSERT_TRUE(pool.Valid());
    std::promise<void> release, entered;
    auto latch = release.get_future().share();
    auto slow = [&](size_t rank) {
        if (!rank) {
            entered.set_value();
        }
        latch.wait();
    };
    auto first = std::async(std::launch::async, [&] { return pool.TryRun(2, slow); });
    entered.get_future().wait();
    std::array<int, 2> seen{};
    auto run = [&](size_t rank) { seen[rank] = sched_getcpu(); };
    EXPECT_TRUE(pool.TryRun(2, run));
    EXPECT_EQ(seen[0], cpu[2]);
    EXPECT_EQ(seen[1], cpu[3]);
    release.set_value();
    EXPECT_TRUE(first.get());
    for (int n = 0; n < 128; ++n) {
        ASSERT_TRUE(pool.TryRun(2, run));
        EXPECT_EQ(seen[1], seen[0] == cpu[0] ? cpu[1] : cpu[3]);
    }
}

TEST(NativeReadExecutor, ConcurrentCallCanFallbackWithoutQueuing)
{
    std::array<int, 2> cpus{};
    auto mask = TwoCpus(cpus);
    if (mask.empty()) {
        GTEST_SKIP();
    }
    PipelineWorkers workers(mask.c_str(), 2, "0", nullptr);
    ASSERT_TRUE(workers.Valid());
    std::promise<void> release;
    auto latch = release.get_future().share();
    std::promise<void> entered;
    auto signal = entered.get_future();
    auto slow = [&](size_t rank) {
        if (rank == 0) {
            entered.set_value();
        }
        latch.wait();
    };
    auto batch = std::async(std::launch::async, [&] { return workers.TryRun(2, slow); });
    auto other = [](size_t) { FAIL() << "unexpected rank"; };
    signal.wait();
    EXPECT_FALSE(workers.TryRun(2, other));
    release.set_value();
    EXPECT_TRUE(batch.get());
}
}  // namespace
#endif
}  // namespace datasystem::urma_read
