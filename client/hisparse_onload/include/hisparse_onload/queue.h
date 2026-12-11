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

/**
 * Description: Hand-off of completions from transfer workers to the polling step thread, plus profiling switches.
 *
 * Performance rules on Armv9:
 * - Producers never block and never take a lock; a full ring reports K_NO_CAPACITY so the caller applies backpressure.
 * - The consumer spins for a bounded time (with the Arm `yield` hint) and only then parks on a futex. Producers issue a
 *   wake syscall only when a waiter is parked, so a consumer that keeps polling costs no syscalls.
 * - Ring cells and producer/consumer cursors are 128 bytes apart: one cache line each, and no adjacent-line pairing.
 * - Atomics use acquire/release pairs; nothing relies on sequentially consistent ordering.
 */
#ifndef DATASYSTEM_CLIENT_HISPARSE_ONLOAD_INCLUDE_HISPARSE_ONLOAD_QUEUE_H
#define DATASYSTEM_CLIENT_HISPARSE_ONLOAD_INCLUDE_HISPARSE_ONLOAD_QUEUE_H

#include <atomic>
#include <cstdint>
#include <memory>
#include <string>
#include <vector>

#include "hisparse_onload/status.h"

#if defined(__aarch64__)
#define HISPARSE_ONLOAD_CPU_RELAX() asm volatile("yield")
#elif defined(__x86_64__) || defined(__i386__)
#define HISPARSE_ONLOAD_CPU_RELAX() __builtin_ia32_pause()
#else
#define HISPARSE_ONLOAD_CPU_RELAX() do { } while (false)
#endif

namespace datasystem {
namespace hisparse_onload {
constexpr uint64_t CACHE_LINE_BYTES = 128;

struct CompletionEvent {
    uint64_t opId = 0;
    int64_t value = 0;
    int32_t status = 0;
    int32_t kind = 0;
};

class CompletionQueue {
public:
    explicit CompletionQueue(int64_t capacity);

    Status TryPublish(const CompletionEvent &event);

    // Copies at most `max` events without blocking and returns how many were copied.
    int64_t Poll(CompletionEvent *out, int64_t max);

    // Polls, then spins, then parks until an event arrives or `timeoutNs` (negative: forever) elapses.
    int64_t Wait(CompletionEvent *out, int64_t max, int64_t timeoutNs);

    int64_t Pending() const;

    static Status PinCurrentThread(const std::vector<int> &cpus);

private:
    struct alignas(CACHE_LINE_BYTES) Cell {
        std::atomic<uint64_t> sequence;
        CompletionEvent event;
    };

    int64_t PollBatch(CompletionEvent *out, int64_t max);

    std::unique_ptr<Cell[]> cells_;
    int64_t capacity_;
    uint64_t mask_;
    alignas(CACHE_LINE_BYTES) std::atomic<int64_t> enqueue_{ 0 };
    alignas(CACHE_LINE_BYTES) std::atomic<int64_t> dequeue_{ 0 };
    alignas(CACHE_LINE_BYTES) std::atomic<uint32_t> wakeEpoch_{ 0 };
    alignas(CACHE_LINE_BYTES) std::atomic<int32_t> waiters_{ 0 };
};

enum class ProfileCounter : int32_t {
    K_RESOLVE = 0,
    K_PREFETCH = 1,
    K_ACQUIRE = 2,
    K_BIND = 3,
    K_GATHER = 4,
    K_WRITE = 5,
    K_COMMIT = 6,
    K_PUBLISH = 7,
    K_WAIT = 8,
    K_COUNTER_COUNT = 9,
};

struct alignas(CACHE_LINE_BYTES) ProfileSlot {
    std::atomic<uint64_t> calls{ 0 };
    std::atomic<uint64_t> totalNs{ 0 };
    uint64_t padding[14] = { 0 };
};

/**
 * @brief Compiled out unless HISPARSE_ONLOAD_PROF is defined; otherwise gated by one relaxed atomic load.
 */
class Profiler {
public:
    static bool Enabled();
    static void SetEnabled(bool enabled);
    static void Record(ProfileCounter counter, uint64_t nanoseconds);
    static std::string Report();

private:
    static ProfileSlot slots_[static_cast<int32_t>(ProfileCounter::K_COUNTER_COUNT)];
    static std::atomic<bool> enabled_;
};

class ProfileScope {
public:
    explicit ProfileScope(ProfileCounter counter);
    ~ProfileScope();

private:
    bool active_ = false;
    ProfileCounter counter_;
    uint64_t start_ = 0;
};

uint64_t MonotonicNs();

#if defined(HISPARSE_ONLOAD_PROF)
#define HISPARSE_PROFILE_SCOPE(counter) datasystem::hisparse_onload::ProfileScope profileScope__(counter)
#else
#define HISPARSE_PROFILE_SCOPE(counter) (void) 0
#endif
}  // namespace hisparse_onload
}  // namespace datasystem

#endif  // DATASYSTEM_CLIENT_HISPARSE_ONLOAD_INCLUDE_HISPARSE_ONLOAD_QUEUE_H
