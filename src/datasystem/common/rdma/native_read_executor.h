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

#ifndef DATASYSTEM_COMMON_RDMA_NATIVE_READ_EXECUTOR_H
#define DATASYSTEM_COMMON_RDMA_NATIVE_READ_EXECUTOR_H

#include <array>
#include <atomic>
#include <exception>
#include <memory>
#include <string>
#include <mutex>
#include <utility>
#include "datasystem/common/rdma/native_poll.h"
#ifdef __linux__
#include <pthread.h>
#endif

namespace datasystem::urma_read {
// Each team runs one complete window and drains every rank before releasing the caller's storage.
class PipelineWorkers {
public:
    static constexpr size_t MAX_RANKS = 8;
    static constexpr uint32_t MAX_TEAMS = 8;
    static constexpr size_t MAX_THREADS = 32;

    static uint32_t TeamCount(const char *setting)
    {
        uint32_t teams = 1;
        return Option(setting, MAX_TEAMS, teams) ? teams : 0;
    }

    struct Totals {
        uint64_t dedicated;
        uint64_t busy;
        uint64_t ineligible;
        uint64_t Calls() const { return dedicated + busy + ineligible; }
    };

    Totals Record(bool eligible, bool dedicated)
    {
        auto &counter = dedicated ? dedicated_ : eligible ? busy_ : ineligible_;
        counter.fetch_add(1, std::memory_order_relaxed);
        return { dedicated_.load(std::memory_order_relaxed), busy_.load(std::memory_order_relaxed),
                 ineligible_.load(std::memory_order_relaxed) };
    }

    PipelineWorkers(const char *cpus, size_t count, const char *spinUs, const char *pollCpus,
                    uint32_t teams = 1)
    {
#ifdef __linux__
        if (!cpus || count < 2 || count > MAX_RANKS || !teams || teams > MAX_TEAMS
            || teams * count > MAX_THREADS || !Option(spinUs, 1000, spinUs_)) {
            return;
        }
        if (teams > 1) {
            std::array<std::string, MAX_TEAMS> lists;
            for (size_t i = 0; i < teams * count; ++i) {
                PollOptions cpu;
                if (!cpu.ChooseCpu(cpus, i, teams * count)) {
                    return;
                }
                auto &list = lists[i / count];
                if (!list.empty()) {
                    list.push_back(',');
                }
                list += std::to_string(cpu.cpu);
            }
            decltype(pool_) ready;
            for (size_t i = 0; i < teams; ++i) {
                ready[i] = std::make_unique<PipelineWorkers>(lists[i].c_str(), count, spinUs, pollCpus);
                if (!ready[i]->Valid()) {
                    return;
                }
            }
            pool_ = std::move(ready);
            teamCount_ = teams;
            pid_ = getpid();
            return;
        }
        const std::string_view poll = pollCpus ? pollCpus : "";
        size_t numPoll = !poll.empty();
        for (const char c : poll) {
            numPoll += c == ',';
        }
        if (numPoll > CompletionLayout::MAX_POLLERS) {
            return;
        }
        for (size_t i = 0; i < count; ++i) {
            auto &slot = slots_[i];
            if (!slot.affinity.ChooseCpu(cpus, i, count)) {
                return;
            }
            for (size_t j = 0; j < numPoll; ++j) {
                PollOptions other;
                if (!other.ChooseCpu(poll, j, numPoll, false) || other.cpu == slot.affinity.cpu) {
                    return;
                }
            }
            slot.spinUs = spinUs_;
            slot.rank = i;
        }
        while (started_ < count) {
            auto &slot = slots_[started_];
            if (pthread_create(&slot.thread, nullptr, Serve, &slot) != 0) {
                Stop();
                return;
            }
            ++started_;
            Wait(slot, false, slot.done);
            if (!slot.pinned) {
                Stop();
                return;
            }
        }
        pid_ = getpid();
#else
        (void)cpus;
        (void)count;
        (void)spinUs;
        (void)pollCpus;
        (void)teams;
#endif
    }

    PipelineWorkers(const PipelineWorkers &) = delete;
    PipelineWorkers &operator=(const PipelineWorkers &) = delete;

    ~PipelineWorkers()
    {
#ifdef __linux__
        if (Valid()) {
            Stop();
        }
#endif
    }

    bool Valid() const
    {
#ifdef __linux__
        return pid_ && pid_ == getpid();
#else
        return false;
#endif
    }

    template <class Work>
    bool TryRun(size_t count, Work &work)
    {
        if (teamCount_) {
            if (!Valid()) {
                return false;
            }
            for (size_t i = 0; i < teamCount_; ++i) {
                if (pool_[i]->TryRun(count, work)) {
                    return true;
                }
            }
            return false;
        }
        if (count != started_ || !Valid()) {
            return false;
        }
        std::unique_lock<std::mutex> lock(owner_, std::try_to_lock);
        if (!lock.owns_lock()) {
            return false;
        }
        for (size_t i = 0; i < count; ++i) {
            auto &slot = slots_[i];
            slot.job = &work;
            slot.invoke = [](void *ptr, size_t rank) { (*static_cast<Work *>(ptr))(rank); };
            Publish(slot);
        }
        std::exception_ptr error;
        for (size_t i = 0; i < count; ++i) {
            auto &slot = slots_[i];
            Wait(slot, false, slot.done);
            if (slot.error) {
                error = std::exchange(slot.error, nullptr);
            }
            slot.job = nullptr;
        }
        if (error) {
            std::rethrow_exception(error);
        }
        return true;
    }

private:
    struct alignas(128) Slot {
        std::atomic<bool> running{ true };
        void *job = nullptr;
        void (*invoke)(void *, size_t) = nullptr;
        bool stop = false;
        bool pinned = false;
        size_t rank = 0;
        uint32_t spinUs = 0;
        PollOptions affinity;
        std::exception_ptr error;
#ifdef __linux__
        pthread_t thread{};
#endif
        PollDoorbell start, done;
    };

    static void Publish(Slot &slot)
    {
        slot.running.store(true, std::memory_order_release);
        slot.start.Kick();
    }

    static void Wait(Slot &slot, bool active, PollDoorbell &bell)
    {
        if (slot.running.load(std::memory_order_acquire) == active) {
            return;
        }
        using Clock = std::chrono::steady_clock;
        const auto end = Clock::now() + std::chrono::microseconds(slot.spinUs);
        while (slot.running.load(std::memory_order_acquire) != active) {
            if (!slot.spinUs || Clock::now() >= end) {
                bell.Park({ 1, 0 });
            }
        }
    }

#ifdef __linux__
    void Stop()
    {
        while (started_) {
            auto &slot = slots_[--started_];
            slot.stop = true;
            Publish(slot);
            pthread_join(slot.thread, nullptr);
        }
    }

    static void *Serve(void *context)
    {
        auto &slot = *static_cast<Slot *>(context);
        pthread_setname_np(pthread_self(), "DSReadPipeline");
        slot.pinned = slot.affinity.Pin();
        for (;;) {
            slot.running.store(false, std::memory_order_release);
            slot.done.Kick();
            Wait(slot, true, slot.start);
            if (slot.stop) {
                return nullptr;
            }
            try {
                slot.invoke(slot.job, slot.rank);
            } catch (...) {
                slot.error = std::current_exception();
            }
        }
    }

    pid_t pid_ = 0;
#endif
    std::array<std::unique_ptr<PipelineWorkers>, MAX_TEAMS> pool_{};
    uint32_t teamCount_ = 0;
    std::atomic<uint64_t> dedicated_{0};
    std::atomic<uint64_t> busy_{0};
    std::atomic<uint64_t> ineligible_{0};
    uint32_t spinUs_ = 32;
    std::mutex owner_;
    size_t started_ = 0;
    std::array<Slot, MAX_RANKS> slots_;
};

// A failed validation on a restricted caller must not poison subsequent control-thread admission.
class IssuerPool final {
public:
    PipelineWorkers *Get(const char *cpus, size_t ranks, const char *spinUs, const char *poll, uint32_t teams)
    {
        if (!ready_.load(std::memory_order_acquire)) {
            std::lock_guard<std::mutex> lock(mutex_);
            if (!ready_.load(std::memory_order_relaxed)) {
                auto pool = std::make_unique<PipelineWorkers>(cpus, ranks, spinUs, poll, teams);
                if (!pool->Valid()) {
                    return nullptr;
                }
                workers_ = std::move(pool);
                ready_.store(true, std::memory_order_release);
            }
        }
        return workers_->Valid() ? workers_.get() : nullptr;
    }

private:
    std::mutex mutex_;
    std::unique_ptr<PipelineWorkers> workers_;
    std::atomic<bool> ready_{ false };
};
}  // namespace datasystem::urma_read
#endif
