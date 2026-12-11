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

#include "harness.h"

#include <atomic>
#include <chrono>
#include <thread>
#include <unistd.h>
#include <vector>

#include "hisparse_onload/queue.h"

namespace {
using datasystem::hisparse_onload::CompletionEvent;
using datasystem::hisparse_onload::CompletionQueue;
using datasystem::hisparse_onload::ProfileCounter;
using datasystem::hisparse_onload::Profiler;
using datasystem::hisparse_onload::StatusCode;

constexpr int64_t WAIT_FOREVER = -1;
constexpr int64_t ONE_MILLISECOND = 1000 * 1000;
constexpr int64_t SLEEP_MS = 5;

CompletionEvent Event(uint64_t op, int32_t kind)
{
    CompletionEvent event;
    event.opId = op;
    event.kind = kind;
    event.status = 0;
    return event;
}
}  // namespace

TEST(CompletionQueue, KeepsProducersInOrderAndReportsBackpressure)
{
    CompletionQueue queue(8);
    EXPECT_TRUE(queue.TryPublish(Event(1, 0)).IsOk());
    for (uint64_t i = 2; i <= 8; ++i) {
        EXPECT_TRUE(queue.TryPublish(Event(i, 0)).IsOk());
    }
    EXPECT_TRUE(queue.TryPublish(Event(9, 0)).Is(StatusCode::K_NO_CAPACITY));
    CompletionEvent out[3];
    EXPECT_EQ(queue.Poll(out, 3), 3);
    EXPECT_EQ(out[0].opId, 1);
    EXPECT_EQ(out[2].opId, 3);
    EXPECT_TRUE(queue.TryPublish(Event(9, 0)).IsOk());
    EXPECT_EQ(queue.Poll(out, 3), 3);
    EXPECT_EQ(out[2].opId, 6);
    EXPECT_EQ(queue.Poll(out, 3), 3);
    EXPECT_EQ(out[2].opId, 9);
    EXPECT_EQ(queue.Poll(out, 3), 0);
    EXPECT_EQ(queue.Pending(), 0);
}

TEST(CompletionQueue, ManyProducersNeverLoseAnEvent)
{
    constexpr int PRODUCERS = 4;
    constexpr int PER_PRODUCER = 20000;
    CompletionQueue queue(1024);
    std::atomic<bool> start{ false };
    std::atomic<int64_t> published{ 0 };
    std::vector<std::thread> producers;
    for (int producer = 0; producer < PRODUCERS; ++producer) {
        producers.emplace_back([&, producer]() {
            while (!start.load()) {
                std::this_thread::yield();
            }
            for (int i = 0; i < PER_PRODUCER; ++i) {
                while (queue.TryPublish(Event(static_cast<uint64_t>(i), producer)).Is(StatusCode::K_NO_CAPACITY)) {
                    std::this_thread::yield();
                }
                ++published;
            }
        });
    }
    std::vector<uint64_t> lastSeen(PRODUCERS, 0);
    int64_t received = 0;
    start = true;
    while (received < PRODUCERS * PER_PRODUCER) {
        CompletionEvent out[64];
        const int64_t count = queue.Wait(out, 64, WAIT_FOREVER);
        ASSERT_TRUE(count > 0);
        for (int64_t i = 0; i < count; ++i) {
            const uint64_t expected = lastSeen[out[i].kind];
            EXPECT_EQ(out[i].opId, expected);
            lastSeen[out[i].kind] = expected + 1;
        }
        received += count;
    }
    for (std::thread &producer : producers) {
        producer.join();
    }
    EXPECT_EQ(published.load(), PRODUCERS * PER_PRODUCER);
}

TEST(CompletionQueue, WaitReturnsOnWakeAndOnTimeout)
{
    CompletionQueue queue(8);
    const auto start = std::chrono::steady_clock::now();
    CompletionEvent out[1];
    EXPECT_EQ(queue.Wait(out, 1, ONE_MILLISECOND), 0);
    const auto waited = std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - start);
    EXPECT_TRUE(waited.count() >= 1);
    std::thread publisher([&]() {
        std::this_thread::sleep_for(std::chrono::milliseconds(SLEEP_MS));
        EXPECT_TRUE(queue.TryPublish(Event(42, 7)).IsOk());
    });
    EXPECT_EQ(queue.Wait(out, 1, WAIT_FOREVER), 1);
    EXPECT_EQ(out[0].opId, 42);
    publisher.join();
}

TEST(CompletionQueue, PinsThePollingThread)
{
    const int cpus = static_cast<int>(sysconf(_SC_NPROCESSORS_ONLN));
    EXPECT_TRUE(CompletionQueue::PinCurrentThread({ 0 }).IsOk());
    EXPECT_TRUE(CompletionQueue::PinCurrentThread({ 0, cpus - 1 }).IsOk());
    EXPECT_TRUE(CompletionQueue::PinCurrentThread({}).Is(StatusCode::K_INVALID_ARGUMENT));
}

TEST(Profiler, IsSilentUntilEnabled)
{
    Profiler::SetEnabled(false);
    EXPECT_EQ(Profiler::Report(), "");
    {
        datasystem::hisparse_onload::ProfileScope scope(ProfileCounter::K_GATHER);
    }
    EXPECT_EQ(Profiler::Report(), "");
    Profiler::SetEnabled(true);
    {
        datasystem::hisparse_onload::ProfileScope scope(ProfileCounter::K_GATHER);
        std::this_thread::sleep_for(std::chrono::milliseconds(SLEEP_MS));
    }
    const std::string report = Profiler::Report();
    EXPECT_TRUE(report.find("gather calls=1") != std::string::npos);
    EXPECT_TRUE(report.find("avg_ns=") != std::string::npos);
    Profiler::SetEnabled(false);
}
