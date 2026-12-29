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
