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

#ifndef DATASYSTEM_NATIVE_ROW_PIPELINE_H
#define DATASYSTEM_NATIVE_ROW_PIPELINE_H

#include <pthread.h>
#include <sched.h>
#include <algorithm>
#include <array>
#include <atomic>
#include <charconv>
#include <chrono>
#include <condition_variable>
#include <cstdlib>
#include <cstdint>
#include <future>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>
#include <unordered_map>
#include <type_traits>
#include <utility>
#include <ctime>
#include <vector>

namespace datasystem::native_rows {
struct LaneStats {
    uint64_t jobs = 0;
    uint64_t retireJobs = 0;
    uint64_t wakes = 0;
    uint64_t spins = 0;
    uint64_t spinHits = 0;
    uint64_t backpressure = 0;
    uint64_t highWatermark = 0;
    uint64_t queueNs = 0;
    uint64_t retireQueueNs = 0;
};

// A lane never calls Python. It drains queued work before destruction, including owner-side retirement.
class alignas(64) ReadLane final {
public:
    explicit ReadLane(int cpu, bool profile = false, bool balance = false, uint32_t spinUs = 0)
        : profile_(profile), balance_(balance), spinUs_(spinUs)
    {
        cpu_set_t allowed;
        if (spinUs > MAX_SPIN_US || cpu < -1 || cpu >= CPU_SETSIZE
            || (cpu >= 0 && (sched_getaffinity(0, sizeof(allowed), &allowed) || !CPU_ISSET(cpu, &allowed)))) {
            throw std::invalid_argument("Invalid native reader CPU");
        }
        thread_ = std::thread([this] { Work(); });
        if (cpu >= 0) {
            cpu_set_t mask;
            CPU_ZERO(&mask);
            CPU_SET(cpu, &mask);
            if (pthread_setaffinity_np(thread_.native_handle(), sizeof(mask), &mask)) {
                Stop();
                throw std::runtime_error("Cannot pin native reader");
            }
        }
    }

    ReadLane(const ReadLane &) = delete;
    ReadLane &operator=(const ReadLane &) = delete;
    ~ReadLane() { Stop(); }

    static constexpr uint32_t MAX_SPIN_US = 100;

    size_t Load() const { return load_.load(std::memory_order_relaxed); }

    LaneStats Stats()
    {
        std::lock_guard<std::mutex> guard(mutex_);
        return counters_;
    }

    template <typename F>
    auto Post(F &&fn, bool retire = false)
    {
        using Result = std::invoke_result_t<F>;
        auto work = std::make_unique<Job<Result>>(std::forward<F>(fn));
        auto ready = work->task.get_future();
        bool wake;
        {
            std::unique_lock<std::mutex> guard(mutex_);
            if (size_ == DEPTH) {
                counters_.backpressure += profile_;
                ++blocked_;
                space_.wait(guard, [this] { return size_ < DEPTH || closing_; });
                --blocked_;
            }
            if (closing_) {
                throw std::runtime_error("Native reader closed");
            }
            wake = sleeping_;
            sleeping_ = false;
            if (profile_) {
                work->queued = Now();
                work->retire = retire;
                ++counters_.jobs;
                counters_.retireJobs += retire;
                counters_.wakes += wake;
                counters_.highWatermark = std::max<uint64_t>(counters_.highWatermark, size_ + 1);
            }
            jobs_[(head_ + size_) % DEPTH] = std::move(work);
            ++size_;
            if (spinUs_) {
                hasWork_.store(true, std::memory_order_relaxed);
            }
            if (balance_) {
                load_.store(size_ + busy_, std::memory_order_relaxed);
            }
        }
        if (wake) {
            pending_.notify_one();
        }
        return ready;
    }

private:
    static uint64_t Now()
    {
        using namespace std::chrono;
        return duration_cast<nanoseconds>(steady_clock::now().time_since_epoch()).count();
    }

    struct WorkItem {
        uint64_t queued = 0;
        bool retire = false;
        virtual ~WorkItem() = default;
        virtual void Run() = 0;
    };

    template <typename T>
    struct Job final : WorkItem {
        template <typename F>
        explicit Job(F &&fn) : task(std::forward<F>(fn)) {}
        void Run() override { task(); }
        std::packaged_task<T()> task;
    };

    // A hint only. The predicate is always rechecked under mutex_ before parking.
    void AwaitBurst(std::unique_lock<std::mutex> &guard)
    {
        hasWork_.store(false, std::memory_order_relaxed);
        guard.unlock();
        const auto end = Now() + spinUs_ * 1000ULL;
        do {
            for (unsigned i = 0; i < 16 && !hasWork_.load(std::memory_order_relaxed); ++i) {
#if defined(__aarch64__)
                asm volatile("yield" ::: "memory");
#elif defined(__x86_64__)
                __builtin_ia32_pause();
#endif
            }
        } while (!hasWork_.load(std::memory_order_relaxed) && Now() < end);
        guard.lock();
        if (profile_) {
            ++counters_.spins;
            counters_.spinHits += size_ != 0;
        }
    }

    static constexpr size_t DEPTH = 8;
    void Work()
    {
        (void)pthread_setname_np(pthread_self(), "ds-row-reader");
        bool warm = false;
        for (;;) {
            std::unique_ptr<WorkItem> work;
            bool notify;
            {
                std::unique_lock<std::mutex> guard(mutex_);
                if (!size_ && !closing_) {
                    if (balance_) {
                        busy_ = false;
                        load_.store(0, std::memory_order_relaxed);
                    }
                    if (warm && spinUs_) {
                        AwaitBurst(guard);
                    }
                    if (!size_ && !closing_) {
                        sleeping_ = true;
                        pending_.wait(guard, [this] { return size_ || closing_; });
                    }
                }
                if (!size_) {
                    return;
                }
                notify = blocked_ != 0;
                work = std::move(jobs_[head_]);
                head_ = (head_ + 1) % DEPTH;
                if (profile_) {
                    auto &queued = work->retire ? counters_.retireQueueNs : counters_.queueNs;
                    queued += Now() - work->queued;
                }
                if (balance_) {
                    busy_ = true;
                    load_.store(size_, std::memory_order_relaxed);
                }
                --size_;
            }
            if (notify) {
                space_.notify_one();
            }
            work->Run();
            warm = true;
        }
    }

    void Stop()
    {
        {
            std::lock_guard<std::mutex> guard(mutex_);
            closing_ = true;
        }
        pending_.notify_one();
        space_.notify_all();
        thread_.join();
    }

    std::array<std::unique_ptr<WorkItem>, DEPTH> jobs_;
    std::mutex mutex_;
    std::condition_variable pending_;
    std::condition_variable space_;
    size_t head_ = 0;
    size_t size_ = 0;
    const bool profile_;
    const bool balance_;
    const uint32_t spinUs_;
    bool sleeping_ = false;
    bool busy_ = false;
    size_t blocked_ = 0;
    LaneStats counters_;
    alignas(64) std::atomic<size_t> load_{ 0 };
    std::atomic<bool> hasWork_{ false };
    bool closing_ = false;
    std::thread thread_;
};

class ReadLanes final {
public:
    explicit ReadLanes(const std::vector<int> &cpus, bool profile = Enabled("DS_NATIVE_READ_LANE_STATS"),
                       bool balance = Enabled("DS_NATIVE_READ_LANE_BALANCE"))
        : balance_(balance && cpus.size() > 1)
    {
        constexpr size_t maxLanes = 8;
        if (cpus.empty() || cpus.size() > maxLanes) {
            throw std::invalid_argument("Expected 1..8 native readers");
        }
        uint32_t spinUs = 0;
        if (const auto *v = std::getenv("DS_NATIVE_READ_LANE_SPIN_US")) {
            const auto end = v + std::char_traits<char>::length(v);
            const auto rc = std::from_chars(v, end, spinUs);
            if (rc.ec != std::errc{} || rc.ptr != end || spinUs > ReadLane::MAX_SPIN_US) {
                throw std::invalid_argument("Expected reader spin budget of 0..100 us");
            }
        }
        for (auto cpu : cpus) {
            lanes_.emplace_back(std::make_shared<ReadLane>(cpu, profile, balance_, spinUs));
        }
    }

    std::shared_ptr<ReadLane> Next()
    {
        if (lanes_.size() == 1) {
            return lanes_.front();
        }
        const auto first = next_.fetch_add(1, std::memory_order_relaxed) % lanes_.size();
        auto target = first;
        if (balance_) {
            auto best = lanes_[first]->Load();
            for (size_t i = 1; best && i < lanes_.size(); ++i) {
                const auto candidate = (first + i) % lanes_.size();
                const auto pending = lanes_[candidate]->Load();
                if (pending < best) {
                    target = candidate;
                    best = pending;
                }
            }
        }
        return lanes_[target];
    }

    std::unordered_map<std::string, uint64_t> Stats() const
    {
        LaneStats all;
        for (auto &lane : lanes_) {
            const auto s = lane->Stats();
            all.jobs += s.jobs;
            all.retireJobs += s.retireJobs;
            all.wakes += s.wakes;
            all.spins += s.spins;
            all.spinHits += s.spinHits;
            all.backpressure += s.backpressure;
            all.highWatermark = std::max(all.highWatermark, s.highWatermark);
            all.queueNs += s.queueNs;
            all.retireQueueNs += s.retireQueueNs;
        }
        return { { "read_index_lane_jobs", all.jobs }, { "read_index_lane_retire_jobs", all.retireJobs },
                 { "read_index_lane_spins", all.spins }, { "read_index_lane_spin_hits", all.spinHits },
                 { "read_index_lane_wakes", all.wakes }, { "read_index_lane_backpressure", all.backpressure },
                 { "read_index_lane_high_watermark", all.highWatermark }, { "read_index_lane_queue_ns", all.queueNs },
                 { "read_index_lane_retire_queue_ns", all.retireQueueNs } };
    }

private:
    static bool Enabled(const char *name)
    {
        const auto *v = std::getenv(name);
        if (v && std::string_view(v) != "0" && std::string_view(v) != "1") {
            throw std::invalid_argument(std::string("Expected 0 or 1 for ") + name);
        }
        return v && *v == '1';
    }

    const bool balance_;
    std::vector<std::shared_ptr<ReadLane>> lanes_;
    std::atomic<size_t> next_{ 0 };
};
}  // namespace datasystem::native_rows
#endif
