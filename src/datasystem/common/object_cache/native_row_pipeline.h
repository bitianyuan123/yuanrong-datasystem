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
#include <array>
#include <atomic>
#include <condition_variable>
#include <future>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <thread>
#include <type_traits>
#include <utility>
#include <ctime>
#include <vector>

namespace datasystem::native_rows {
// A lane never calls Python. It drains queued work before destruction, including owner-side retirement.
class alignas(64) ReadLane final {
public:
    explicit ReadLane(int cpu)
    {
        if (cpu < -1 || cpu >= CPU_SETSIZE) {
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

    template <typename F>
    auto Post(F &&fn)
    {
        using Result = std::invoke_result_t<F>;
        auto work = std::make_unique<Job<Result>>(std::forward<F>(fn));
        auto ready = work->task.get_future();
        {
            std::unique_lock<std::mutex> guard(mutex_);
            space_.wait(guard, [this] { return size_ < DEPTH || closing_; });
            if (closing_) {
                throw std::runtime_error("Native reader closed");
            }
            jobs_[(head_ + size_) % DEPTH] = std::move(work);
            ++size_;
        }
        pending_.notify_one();
        return ready;
    }

private:
    struct WorkItem {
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

    static constexpr size_t DEPTH = 8;
    void Work()
    {
        (void)pthread_setname_np(pthread_self(), "ds-row-reader");
        for (;;) {
            std::unique_ptr<WorkItem> work;
            bool full;
            {
                std::unique_lock<std::mutex> guard(mutex_);
                pending_.wait(guard, [this] { return size_ || closing_; });
                if (!size_) {
                    return;
                }
                full = size_ == DEPTH;
                work = std::move(jobs_[head_]);
                head_ = (head_ + 1) % DEPTH;
                --size_;
            }
            if (full) {
                space_.notify_all();
            }
            work->Run();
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
    bool closing_ = false;
    std::thread thread_;
};

class ReadLanes final {
public:
    explicit ReadLanes(const std::vector<int> &cpus)
    {
        constexpr size_t maxLanes = 8;
        if (cpus.empty() || cpus.size() > maxLanes) {
            throw std::invalid_argument("Expected 1..8 native readers");
        }
        for (auto cpu : cpus) {
            lanes_.emplace_back(std::make_shared<ReadLane>(cpu));
        }
    }

    std::shared_ptr<ReadLane> Next()
    {
        return lanes_[next_.fetch_add(1, std::memory_order_relaxed) % lanes_.size()];
    }

private:
    std::vector<std::shared_ptr<ReadLane>> lanes_;
    std::atomic<size_t> next_{ 0 };
};
}  // namespace datasystem::native_rows
#endif
