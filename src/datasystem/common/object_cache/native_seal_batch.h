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

#ifndef DATASYSTEM_NATIVE_SEAL_BATCH_H
#define DATASYSTEM_NATIVE_SEAL_BATCH_H

#include <algorithm>
#include <chrono>
#include <cstdlib>
#include <ctime>
#include <exception>
#include <map>
#include <string>

#include "datasystem/common/object_cache/native_row_pipeline.h"

namespace datasystem::native_rows {
class SealWriters final {
public:
    SealWriters(const std::vector<int> &cpus, size_t chunk) : chunk_(chunk)
    {
        constexpr size_t maxWriters = 16;
        constexpr size_t maxChunk = 256;
        if (cpus.empty() || cpus.size() > maxWriters || !chunk || chunk > maxChunk) {
            throw std::invalid_argument("Expected 1..16 writers and 1..256 keys per chunk");
        }
        for (int cpu : cpus) {
            lanes_.emplace_back(std::make_unique<ReadLane>(cpu));
            lanes_.back()->Post([] { (void)pthread_setname_np(pthread_self(), "ds-seal-writer"); }).get();
        }
    }

    SealWriters(const SealWriters &) = delete;
    SealWriters &operator=(const SealWriters &) = delete;
    ~SealWriters() = default;

    template <typename Writer>
    void Run(size_t keys, const Writer &write)
    {
        const auto count = std::min(lanes_.size(), (keys + chunk_ - 1) / chunk_);
        const auto first = next_.fetch_add(count, std::memory_order_relaxed);
        std::vector<std::future<void>> jobs;
        jobs.reserve(count);
        std::atomic<size_t> cursor{ 0 };
        std::exception_ptr failure;
        const auto start = Now();
        try {
            for (size_t i = 0; i < count; ++i) {
                auto &lane = lanes_[(first + i) % lanes_.size()];
                const auto posted = profile_ ? Now() : 0;
                jobs.emplace_back(lane->Post([&, posted] {
                    if (profile_) {
                        queueNs_.fetch_add(Now() - posted, std::memory_order_relaxed);
                    }
                    Issue(keys, cursor, write);
                }));
            }
        } catch (...) {
            failure = std::current_exception();
        }
        if (profile_) {
            submitNs_.fetch_add(Now() - start, std::memory_order_relaxed);
        }
        // Every job borrows the caller's exported buffers, including on a partial submission.
        for (auto &job : jobs) {
            try {
                job.get();
            } catch (...) {
                if (!failure) {
                    failure = std::current_exception();
                }
            }
        }
        wallNs_.fetch_add(Now() - start, std::memory_order_relaxed);
        batches_.fetch_add(1, std::memory_order_relaxed);
        if (failure) {
            std::rethrow_exception(failure);
        }
    }

    std::map<std::string, uint64_t> Stats() const
    {
        return { { "seal_native_writers", lanes_.size() }, { "seal_native_chunk", chunk_ },
                 { "seal_native_batches", batches_.load() }, { "seal_native_keys", keys_.load() },
                 { "seal_native_active", active_.load() }, { "seal_native_peak", peak_.load() },
                 { "seal_native_wall_ns", wallNs_.load() }, { "seal_native_worker_ns", workerNs_.load() },
                 { "seal_native_profile", profile_ }, { "seal_native_submit_ns", submitNs_.load() },
                 { "seal_native_queue_ns", queueNs_.load() }, { "seal_native_worker_cpu_ns", cpuNs_.load() } };
    }

private:
    static uint64_t Now()
    {
        using namespace std::chrono;
        return duration_cast<nanoseconds>(steady_clock::now().time_since_epoch()).count();
    }

    static uint64_t CpuNow()
    {
        timespec ts{};
        (void)clock_gettime(CLOCK_THREAD_CPUTIME_ID, &ts);
        return static_cast<uint64_t>(ts.tv_sec) * 1000000000ULL + ts.tv_nsec;
    }

    template <typename Writer>
    void Issue(size_t keys, std::atomic<size_t> &cursor, const Writer &write)
    {
        auto index = cursor.fetch_add(chunk_, std::memory_order_relaxed);
        if (index >= keys) {
            return;
        }
        const auto start = Now();
        const auto cpu = profile_ ? CpuNow() : 0;
        const auto busy = active_.fetch_add(1, std::memory_order_relaxed) + 1;
        auto peak = peak_.load(std::memory_order_relaxed);
        while (peak < busy && !peak_.compare_exchange_weak(peak, busy, std::memory_order_relaxed)) {
        }
        size_t done = 0;
        try {
            do {
                const auto end = std::min(index + chunk_, keys);
                for (; index < end; ++index) {
                    write(index);
                    ++done;
                }
                index = cursor.fetch_add(chunk_, std::memory_order_relaxed);
            } while (index < keys);
        } catch (...) {
            active_.fetch_sub(1, std::memory_order_relaxed);
            throw;
        }
        active_.fetch_sub(1, std::memory_order_relaxed);
        if (profile_) {
            cpuNs_.fetch_add(CpuNow() - cpu, std::memory_order_relaxed);
        }
        workerNs_.fetch_add(Now() - start, std::memory_order_relaxed);
        keys_.fetch_add(done, std::memory_order_relaxed);
    }

    std::vector<std::unique_ptr<ReadLane>> lanes_;
    const size_t chunk_;
    const bool profile_ = [] {
        const auto *flag = std::getenv("DS_NATIVE_SEAL_PROFILE");
        return flag && std::string(flag) == "1";
    }();
    std::atomic<size_t> next_{ 0 }, active_{ 0 }, peak_{ 0 };
    std::atomic<uint64_t> submitNs_{ 0 }, queueNs_{ 0 }, cpuNs_{ 0 };
    std::atomic<uint64_t> keys_{ 0 }, batches_{ 0 }, wallNs_{ 0 }, workerNs_{ 0 };
};
}  // namespace datasystem::native_rows
#endif
