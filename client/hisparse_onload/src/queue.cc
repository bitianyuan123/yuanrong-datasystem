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

#include "hisparse_onload/queue.h"

#include <chrono>
#include <ctime>
#include <linux/futex.h>
#include <pthread.h>
#include <sched.h>
#include <sys/syscall.h>
#include <unistd.h>

namespace datasystem {
namespace hisparse_onload {
namespace {
constexpr int64_t MINIMUM_CAPACITY = 2;
constexpr int64_t WAIT_FOREVER = -1;
constexpr int32_t SPIN_BEFORE_PARK = 2000;
constexpr int64_t NANOSECONDS_PER_SECOND = 1000LL * 1000 * 1000;

void WakeOne(std::atomic<uint32_t> *epoch)
{
    epoch->fetch_add(1, std::memory_order_release);
    syscall(SYS_futex, reinterpret_cast<uint32_t *>(epoch), FUTEX_WAKE_PRIVATE, 1, nullptr, nullptr, 0);
}
}  // namespace

uint64_t MonotonicNs()
{
    timespec now{};
    clock_gettime(CLOCK_MONOTONIC, &now);
    return static_cast<uint64_t>(now.tv_sec) * NANOSECONDS_PER_SECOND + static_cast<uint64_t>(now.tv_nsec);
}

CompletionQueue::CompletionQueue(int64_t capacity) : capacity_(MINIMUM_CAPACITY)
{
    while (capacity_ < capacity) {
        capacity_ <<= 1;
    }
    mask_ = static_cast<uint64_t>(capacity_ - 1);
    cells_.reset(new Cell[capacity_]);
    for (int64_t i = 0; i < capacity_; ++i) {
        cells_[i].sequence.store(static_cast<uint64_t>(i), std::memory_order_relaxed);
    }
}

Status CompletionQueue::TryPublish(const CompletionEvent &event)
{
    int64_t position = enqueue_.load(std::memory_order_relaxed);
    for (;;) {
        Cell &cell = cells_[position & mask_];
        const int64_t sequence = static_cast<int64_t>(cell.sequence.load(std::memory_order_acquire));
        if (sequence == position) {
            if (enqueue_.compare_exchange_weak(position, position + 1, std::memory_order_relaxed)) {
                cell.event = event;
                cell.sequence.store(static_cast<uint64_t>(position + 1), std::memory_order_release);
                break;
            }
            continue;
        }
        if (sequence < position) {
            return Status(StatusCode::K_NO_CAPACITY);
        }
        position = enqueue_.load(std::memory_order_relaxed);
    }
    if (waiters_.load(std::memory_order_acquire) > 0) {
        WakeOne(&wakeEpoch_);
    }
    return Status::OK();
}

int64_t CompletionQueue::PollBatch(CompletionEvent *out, int64_t max)
{
    int64_t position = dequeue_.load(std::memory_order_relaxed);
    int64_t count = 0;
    while (count < max) {
        Cell &cell = cells_[position & mask_];
        const int64_t sequence = static_cast<int64_t>(cell.sequence.load(std::memory_order_acquire));
        if (sequence != position + 1) {
            break;
        }
        if (dequeue_.compare_exchange_weak(position, position + 1, std::memory_order_relaxed)) {
            out[count++] = cell.event;
            cell.sequence.store(static_cast<uint64_t>(position + mask_ + 1), std::memory_order_release);
            ++position;
        }
    }
    return count;
}

int64_t CompletionQueue::Poll(CompletionEvent *out, int64_t max)
{
    if (out == nullptr || max <= 0) {
        return 0;
    }
    return PollBatch(out, max);
}

int64_t CompletionQueue::Wait(CompletionEvent *out, int64_t max, int64_t timeoutNs)
{
    if (out == nullptr || max <= 0) {
        return 0;
    }
    int64_t count = PollBatch(out, max);
    if (count > 0) {
        return count;
    }
    waiters_.fetch_add(1, std::memory_order_release);
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::nanoseconds(timeoutNs);
    for (int32_t spin = 0; count == 0; ++spin) {
        count = PollBatch(out, max);
        if (count > 0) {
            break;
        }
        const uint32_t observed = wakeEpoch_.load(std::memory_order_acquire);
        count = PollBatch(out, max);
        if (count > 0) {
            break;
        }
        if (spin < SPIN_BEFORE_PARK) {
            HISPARSE_ONLOAD_CPU_RELAX();
            continue;
        }
        timespec remaining{ 0, 0 };
        timespec *timeout = nullptr;
        if (timeoutNs != WAIT_FOREVER) {
            const auto now = std::chrono::steady_clock::now();
            if (now >= deadline) {
                break;
            }
            const int64_t left = std::chrono::duration_cast<std::chrono::nanoseconds>(deadline - now).count();
            remaining.tv_sec = static_cast<time_t>(left / NANOSECONDS_PER_SECOND);
            remaining.tv_nsec = static_cast<long>(left % NANOSECONDS_PER_SECOND);
            timeout = &remaining;
        }
        syscall(SYS_futex, reinterpret_cast<uint32_t *>(&wakeEpoch_), FUTEX_WAIT_PRIVATE, observed, timeout, nullptr,
                0);
    }
    waiters_.fetch_sub(1, std::memory_order_release);
    return count;
}

int64_t CompletionQueue::Pending() const
{
    return enqueue_.load(std::memory_order_acquire) - dequeue_.load(std::memory_order_acquire);
}

Status CompletionQueue::PinCurrentThread(const std::vector<int> &cpus)
{
    if (cpus.empty()) {
        return Status(StatusCode::K_INVALID_ARGUMENT);
    }
    cpu_set_t set;
    CPU_ZERO(&set);
    for (const int cpu : cpus) {
        CPU_SET(cpu, &set);
    }
    if (pthread_setaffinity_np(pthread_self(), sizeof(set), &set) != 0) {
        return Status(StatusCode::K_NOT_SUPPORTED);
    }
    return Status::OK();
}

ProfileSlot Profiler::slots_[static_cast<int32_t>(ProfileCounter::K_COUNTER_COUNT)];
std::atomic<bool> Profiler::enabled_{ false };

bool Profiler::Enabled()
{
    return enabled_.load(std::memory_order_relaxed);
}

void Profiler::SetEnabled(bool enabled)
{
    enabled_.store(enabled, std::memory_order_release);
}

void Profiler::Record(ProfileCounter counter, uint64_t nanoseconds)
{
    ProfileSlot &slot = slots_[static_cast<int32_t>(counter)];
    slot.calls.fetch_add(1, std::memory_order_relaxed);
    slot.totalNs.fetch_add(nanoseconds, std::memory_order_relaxed);
}

std::string Profiler::Report()
{
    static const char *NAMES[] = { "resolve", "prefetch", "acquire", "bind", "gather", "write", "commit", "publish",
                                   "wait" };
    std::string report;
    for (int32_t i = 0; i < static_cast<int32_t>(ProfileCounter::K_COUNTER_COUNT); ++i) {
        const uint64_t calls = slots_[i].calls.load(std::memory_order_relaxed);
        if (calls == 0) {
            continue;
        }
        const uint64_t total = slots_[i].totalNs.load(std::memory_order_relaxed);
        report += NAMES[i];
        report += " calls=" + std::to_string(calls) + " avg_ns=" + std::to_string(total / calls) + " total_us="
                  + std::to_string(total / 1000) + "\n";
    }
    return report;
}

ProfileScope::ProfileScope(ProfileCounter counter) : counter_(counter)
{
    active_ = Profiler::Enabled();
    if (active_) {
        start_ = MonotonicNs();
    }
}

ProfileScope::~ProfileScope()
{
    if (active_) {
        Profiler::Record(counter_, MonotonicNs() - start_);
    }
}
}  // namespace hisparse_onload
}  // namespace datasystem
