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
        uint32_t handshake = 0;
        uint32_t join = 0;
        if (!Option(std::getenv("DS_NATIVE_READ_TEAM_HANDSHAKE"), 1, handshake)
            || !Option(std::getenv("DS_NATIVE_READ_TEAM_JOIN"), 1, join)
            || !cpus || count < 2 || count > MAX_RANKS || !teams || teams > MAX_TEAMS
            || teams * count > MAX_THREADS || !Option(spinUs, 1000, spinUs_)) {
            return;
        }
        joinEnabled_ = join;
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
            preferPrevious_ = handshake != 0;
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
            slot.handshake = handshake;
            slot.group = joinEnabled_ ? &completion_ : nullptr;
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

    bool Joined() const
    {
        return joinEnabled_;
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
            // Only a starting rank. No reservation or pointer survives this call.
            static thread_local uint32_t preferred = 0;
            uint32_t next = preferPrevious_ && preferred < teamCount_ ? preferred : 0;
            for (size_t i = 0; i < teamCount_; ++i) {
                if (pool_[next]->TryRun(count, work)) {
                    if (preferPrevious_) {
                        preferred = next;
                    }
                    return true;
                }
                if (++next == teamCount_) {
                    next = 0;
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
        if (joinEnabled_) {
            completion_.remaining.store(static_cast<uint32_t>(count), std::memory_order_relaxed);
        }
        for (size_t i = 0; i < count; ++i) {
            auto &slot = slots_[i];
            slot.job = &work;
            slot.invoke = [](void *ptr, size_t rank) { (*static_cast<Work *>(ptr))(rank); };
            Publish(slot);
        }
        if (joinEnabled_) {
            auto ready = [&] { return completion_.remaining.load(std::memory_order_acquire) == 0; };
            Spin(ready, spinUs_);
            while (!ready()) {
                completion_.done.Park({ 1, 0 });
            }
        }
        std::exception_ptr error;
        for (size_t i = 0; i < count; ++i) {
            auto &slot = slots_[i];
            if (!joinEnabled_) {
                Wait(slot, false, slot.done);
            }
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
    struct alignas(128) TeamCompletion {
        std::atomic<uint32_t> remaining{ 0 };
        PollDoorbell done;

        void Arrive()
        {
            // The RMW chain publishes every rank's result, even when one of the jobs throws.
            if (remaining.fetch_sub(1, std::memory_order_acq_rel) == 1) {
                done.Kick();
            }
        }
    };

    struct alignas(128) Slot {
        TeamCompletion *group = nullptr;
        std::atomic<uint32_t> running{ 1 };
        bool handshake = false;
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
        Signal(slot, true, slot.start);
    }

    // Exactly one caller and one rank alternate as publishers while owner_ is held.
    static constexpr uint32_t PARKED = 2;
    static void Signal(Slot &slot, bool active, PollDoorbell &bell)
    {
#ifdef __linux__
        if (slot.handshake) {
            if (slot.running.exchange(active, std::memory_order_release) & PARKED) {
                syscall(SYS_futex, &slot.running, FUTEX_WAKE_PRIVATE, 1, nullptr, nullptr, 0);
            }
            return;
        }
#endif
        slot.running.store(active, std::memory_order_release);
        bell.Kick();
    }

    template <class Ready>
    static void Spin(Ready ready, uint32_t spinUs)
    {
        using Clock = std::chrono::steady_clock;
        if (spinUs && !ready()) {
            const auto end = Clock::now() + std::chrono::microseconds(spinUs);
            do {
                for (unsigned i = 0; i < 16; ++i) {
                    if (ready()) {
                        return;
                    }
#if defined(__aarch64__)
                    asm volatile("yield" ::: "memory");
#elif defined(__x86_64__)
                    __builtin_ia32_pause();
#endif
                }
            } while (Clock::now() < end);
        }
    }

    static void Wait(Slot &slot, bool active, PollDoorbell &bell)
    {
        auto ready = [&] { return (slot.running.load(std::memory_order_acquire) & 1U) == active; };
        Spin(ready, slot.spinUs);
        while (!ready()) {
#ifdef __linux__
            if (slot.handshake) {
                uint32_t old = !active;
                const auto parked = old | PARKED;
                if (slot.running.compare_exchange_strong(old, parked, std::memory_order_acq_rel) || old == parked) {
                    const timespec delay{ 1, 0 };
                    syscall(SYS_futex, &slot.running, FUTEX_WAIT_PRIVATE, parked, &delay, nullptr, 0);
                }
                continue;
            }
#endif
            bell.Park({ 1, 0 });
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
        Signal(slot, false, slot.done);
        for (;;) {
            Wait(slot, true, slot.start);
            if (slot.stop) {
                return nullptr;
            }
            try {
                slot.invoke(slot.job, slot.rank);
            } catch (...) {
                slot.error = std::current_exception();
            }
            if (slot.group) {
                slot.running.store(0, std::memory_order_release);
                slot.group->Arrive();
            } else {
                Signal(slot, false, slot.done);
            }
        }
    }

    pid_t pid_ = 0;
#endif
    std::array<std::unique_ptr<PipelineWorkers>, MAX_TEAMS> pool_{};
    uint32_t teamCount_ = 0;
    bool preferPrevious_ = false;
    bool joinEnabled_ = false;
    TeamCompletion completion_;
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
