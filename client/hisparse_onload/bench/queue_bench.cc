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

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstring>
#include <thread>
#include <vector>

#include "hisparse_onload/queue.h"

namespace {
using datasystem::hisparse_onload::CompletionEvent;
using datasystem::hisparse_onload::CompletionQueue;
using datasystem::hisparse_onload::MonotonicNs;

constexpr int64_t NANOSECONDS_PER_MICROSECOND = 1000;
constexpr int64_t THROUGHPUT_EVENTS = 2000000;
constexpr int64_t WAKEUP_SAMPLES = 2000;
constexpr int64_t WAKEUP_INTERVAL_US = 200;
constexpr int64_t SHARING_INCREMENTS = 20000000;
constexpr int64_t CACHE_LINE = 128;

struct alignas(CACHE_LINE) PaddedCounter {
    std::atomic<uint64_t> value{ 0 };
    uint64_t padding[15] = { 0 };
};

struct SharedCounters {
    std::atomic<uint64_t> first{ 0 };
    std::atomic<uint64_t> second{ 0 };
};

int64_t Percentile(std::vector<uint64_t> samples, double fraction)
{
    std::sort(samples.begin(), samples.end());
    return static_cast<int64_t>(samples[static_cast<size_t>(fraction * static_cast<double>(samples.size() - 1))]);
}

int64_t RunThroughput(int64_t batchSize)
{
    CompletionQueue queue(4096);
    CompletionEvent buffer[256];
    const auto start = std::chrono::steady_clock::now();
    for (int64_t sent = 0; sent < THROUGHPUT_EVENTS;) {
        for (int64_t i = 0; i < batchSize; ++i) {
            while (queue.TryPublish(CompletionEvent{}).IsError()) {
                HISPARSE_ONLOAD_CPU_RELAX();
            }
        }
        int64_t got = 0;
        while (got < batchSize) {
            got += queue.Poll(buffer, batchSize - got);
        }
        sent += batchSize;
    }
    const auto elapsed = std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::steady_clock::now() - start);
    return elapsed.count() / THROUGHPUT_EVENTS;
}

void RunWakeupLatency()
{
    CompletionQueue queue(64);
    CompletionEvent out[1];
    std::vector<uint64_t> samples;
    samples.reserve(WAKEUP_SAMPLES);
    std::thread producer([&]() {
        for (int64_t i = 0; i < WAKEUP_SAMPLES; ++i) {
            std::this_thread::sleep_for(std::chrono::microseconds(WAKEUP_INTERVAL_US));
            CompletionEvent event;
            event.value = static_cast<int64_t>(MonotonicNs());
            while (queue.TryPublish(event).IsError()) {
                std::this_thread::yield();
            }
        }
    });
    for (int64_t i = 0; i < WAKEUP_SAMPLES; ++i) {
        if (queue.Wait(out, 1, -1) == 1) {
            samples.push_back(static_cast<uint64_t>(MonotonicNs()) - static_cast<uint64_t>(out[0].value));
        }
    }
    producer.join();
    std::printf("wakeup latency (parked consumer): p50 %ld us, p99 %ld us, max %ld us\n",
                Percentile(samples, 0.50) / NANOSECONDS_PER_MICROSECOND,
                Percentile(samples, 0.99) / NANOSECONDS_PER_MICROSECOND,
                Percentile(samples, 1.0) / NANOSECONDS_PER_MICROSECOND);
}

int64_t RunSharing(bool padded)
{
    std::vector<unsigned char> storage(sizeof(PaddedCounter) * 2 + CACHE_LINE, 0);
    std::atomic<uint64_t> *first = nullptr;
    std::atomic<uint64_t> *second = nullptr;
    if (padded) {
        first = &reinterpret_cast<PaddedCounter *>(storage.data())->value;
        second = &reinterpret_cast<PaddedCounter *>(storage.data() + sizeof(PaddedCounter))->value;
    } else {
        SharedCounters *shared = reinterpret_cast<SharedCounters *>(storage.data());
        first = &shared->first;
        second = &shared->second;
    }
    const auto start = std::chrono::steady_clock::now();
    std::thread other([&]() {
        for (int64_t i = 0; i < SHARING_INCREMENTS; ++i) {
            second->fetch_add(1, std::memory_order_relaxed);
        }
    });
    for (int64_t i = 0; i < SHARING_INCREMENTS; ++i) {
        first->fetch_add(1, std::memory_order_relaxed);
    }
    other.join();
    const auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - start);
    return elapsed.count();
}
}  // namespace

int main()
{
    std::printf("events per second, batch 1: %.1f M\n", 1000.0 / static_cast<double>(RunThroughput(1)));
    std::printf("events per second, batch 32: %.1f M\n", 32000.0 / static_cast<double>(RunThroughput(32)));
    RunWakeupLatency();
    const int64_t shared = RunSharing(false);
    const int64_t padded = RunSharing(true);
    std::printf("two threads, %ld M increments each: shared cache line %ld ms, padded %ld ms\n", SHARING_INCREMENTS / 1000000,
                shared, padded);
    return 0;
}
