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

#ifndef DATASYSTEM_COMMON_RDMA_NATIVE_POLL_H
#define DATASYSTEM_COMMON_RDMA_NATIVE_POLL_H
#include <array>
#include <atomic>
#include <cerrno>
#include <charconv>
#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <ctime>
#include <string_view>
#ifdef __linux__
#include <linux/futex.h>
#include <sched.h>
#include <sys/syscall.h>
#include <unistd.h>
#endif

namespace datasystem::urma_read {
inline bool Option(const char *value, uint32_t limit, uint32_t &out)
{
    if (!value) {
        return true;
    }
    auto end = value + std::char_traits<char>::length(value);
    uint32_t n = 0;
    const auto rc = std::from_chars(value, end, n);
    if (rc.ec != std::errc{} || rc.ptr != end || n > limit) {
        return false;
    }
    out = n;
    return true;
}

struct CompletionLayout {
    static constexpr uint32_t MAX_SHARDS = 8;
    static constexpr uint32_t MAX_POLLERS = 4 * MAX_SHARDS;
    uint32_t shards = 1;

    bool Configure(const char *value, bool bond, bool event, size_t lanes)
    {
        shards = 1;
        return Option(value, MAX_SHARDS, shards) && shards
               && (shards == 1 || (!bond && !event && shards <= lanes));
    }

    size_t Shard(size_t lane) const
    {
        return lane % shards;
    }
};

struct PollOptions {
    static constexpr uint32_t MAX_BATCH = 64;
    uint32_t spin = 0;
    uint32_t spinUs = 32;
    uint32_t idleUs = 0;
    uint32_t batch = 0;
    uint32_t stats = 0;
    uint32_t strict = 0;
    uint32_t balance = 0;
    uint32_t minPorts = 0;
    uint32_t ordered = 0;
    uint32_t orderBits = 0;
    uint32_t runs = 0;
    int cpu = -1;

    bool Configure(bool bond, bool event, size_t rail, size_t rails, size_t shard = 0)
    {
        *this = {};
        uint32_t tail = 0;
        if (!Option(std::getenv("DS_NATIVE_READ_CHAIN_CQE"), 0, tail)
            || !Option(std::getenv("DS_URMA_POLL_SPIN"), 2, spin)
            || !Option(std::getenv("DS_URMA_POLL_SPIN_US"), 1000, spinUs) || !spinUs
            || !Option(std::getenv("DS_URMA_POLL_IDLE_US"), 1000, idleUs) || (idleUs && spin != 2)
            || !Option(std::getenv("DS_URMA_POLL_BATCH"), bond ? 16 : MAX_BATCH, batch)
            || !Option(std::getenv("DS_URMA_POLL_STATS"), 1, stats)
            || !Option(std::getenv("DS_URMA_STRICT_DEVICE"), 1, strict)
            || !Option(std::getenv("DS_URMA_REQUIRE_BALANCE"), 1, balance)
            || !Option(std::getenv("DS_URMA_MIN_ACTIVE_PORTS"), 20, minPorts)
            || !Option(std::getenv("DS_NATIVE_READ_ORDERED"), 1, ordered)
            || !Option(std::getenv("DS_NATIVE_READ_CQE_RUNS"), 1, runs)
            || (spin && event) || (event && batch) || (minPorts && !balance)
            || (balance && !bond) || (ordered && bond) || (std::getenv("DS_URMA_BALANCE_LEVEL") && !balance)) {
            return false;
        }
        const auto *option = std::getenv("DS_NATIVE_READ_ORDER_BITS");
        orderBits = ordered ? 7 : 0;
        if (option && (!ordered || !Option(option, 7, orderBits))) {
            return false;
        }
        const auto *cpus = std::getenv("DS_URMA_POLL_CPUS");
        CompletionLayout layout;
        return layout.Configure(std::getenv("DS_NATIVE_READ_JFC_SHARDS"), bond, event, CompletionLayout::MAX_SHARDS)
               && !(layout.shards > 1 && spin == 1) && shard < layout.shards && rail < rails
               && rails <= CompletionLayout::MAX_POLLERS / layout.shards
               && (!cpus || ChooseCpu(cpus, shard * rails + rail, rails * layout.shards));
    }

    static bool Strict()
    {
        return Enabled("DS_URMA_STRICT_DEVICE") || Enabled("DS_URMA_REQUIRE_BALANCE");
    }

    static bool Enabled(const char *name)
    {
        auto *v = std::getenv(name);
        return v && std::string_view(v) == "1";
    }

    bool ChooseCpu(std::string_view cpus, size_t rail, size_t rails, bool checkAffinity = true)
    {
#ifdef __linux__
        cpu_set_t allowed;
        if ((checkAffinity && sched_getaffinity(0, sizeof(allowed), &allowed)) || rail >= rails) {
            return false;
        }
        cpu_set_t used;
        CPU_ZERO(&used);
        for (size_t i = 0; i < rails; ++i) {
            auto end = cpus.find(',');
            if ((end == cpus.npos) != (i + 1 == rails)) {
                return false;
            }
            auto token = cpus.substr(0, end);
            if (token.empty()) {
                return false;
            }
            uint32_t n;
            auto last = token.data() + token.size();
            auto rc = std::from_chars(token.data(), last, n);
            if (rc.ec != std::errc{} || rc.ptr != last || n >= CPU_SETSIZE
                || (checkAffinity && !CPU_ISSET(n, &allowed)) || CPU_ISSET(n, &used)) {
                return false;
            }
            CPU_SET(n, &used);
            if (i == rail) {
                cpu = static_cast<int>(n);
            }
            if (end != cpus.npos) {
                cpus.remove_prefix(end + 1);
            }
        }
        return true;
#else
        return false;
#endif
    }

    bool Pin() const
    {
        if (cpu < 0) {
            return true;
        }
#ifdef __linux__
        cpu_set_t target;
        CPU_ZERO(&target);
        CPU_SET(cpu, &target);
        return !sched_setaffinity(0, sizeof(target), &target);
#else
        return false;
#endif
    }
};

class PollDoorbell {
public:
    void Kick()
    {
        if (word_.exchange(POSTED, std::memory_order_release) == PARKED) {
#ifdef __linux__
            syscall(SYS_futex, &word_, FUTEX_WAKE_PRIVATE, 1, nullptr, nullptr, 0);
#endif
        }
    }

    // The compare before sleeping and the kernel's value check cover both sides of a racing post.
    bool Park(const timespec &delay, int *outcome = nullptr)
    {
        if (outcome) {
            *outcome = -1;
        }
        uint32_t expected = IDLE;
        if (!word_.compare_exchange_strong(expected, PARKED, std::memory_order_acq_rel)) {
            word_.exchange(IDLE, std::memory_order_acq_rel);
            return true;
        }
#ifdef __linux__
        static_assert(std::atomic<uint32_t>::is_always_lock_free && sizeof(word_) == sizeof(uint32_t));
        const long rc = syscall(SYS_futex, &word_, FUTEX_WAIT_PRIVATE, PARKED, &delay, nullptr, 0);
        if (outcome) {
            *outcome = rc < 0 ? errno : 0;
        }
#else
        nanosleep(&delay, nullptr);
#endif
        return word_.exchange(IDLE, std::memory_order_acq_rel) == POSTED;
    }

private:
    enum : uint32_t { IDLE, POSTED, PARKED };
    alignas(64) std::atomic<uint32_t> word_{ IDLE };
};

struct PollStats {
    uint64_t calls = 0;
    uint64_t cqes = 0;
    uint64_t full = 0;
    uint64_t empty = 0;
    uint64_t spins = 0;
    uint64_t rests = 0;
    uint64_t kicks = 0;
    uint64_t restNs = 0;
    uint64_t idleRests = 0;
    uint64_t idleNs = 0;
    uint64_t futexWaits = 0;
    uint64_t futexTimeouts = 0;
    uint64_t futexAgain = 0;
    uint64_t idleTimeouts = 0;
    uint64_t errors = 0;
    uint64_t runCqes = 0;
    uint64_t foldCqes = 0;
    uint64_t foldLocks = 0;
    uint64_t foldPublishes = 0;
    uint64_t activePollNs = 0;
    uint64_t dispatchNs = 0;
};

class PollControl {
    using Clock = std::chrono::steady_clock;
public:
    PollOptions config;
    PollDoorbell doorbell;
    size_t index = 0;
    alignas(64) PollStats stats;

    void Observe(int count, uint32_t batch)
    {
        if (count > 0 && config.spin == 2) {
            budgetEnd_ = Clock::now() + std::chrono::microseconds(config.spinUs);
        }
        if (config.stats) {
            ++stats.calls;
            stats.cqes += count > 0 ? count : 0;
            stats.empty += count == 0;
            stats.full += count > 0 && static_cast<uint32_t>(count) == batch;
            stats.errors += count < 0;
        }
    }

    bool Spin(bool pending)
    {
        const bool busy = (config.spin == 1 && pending) || (config.spin == 2 && Clock::now() < budgetEnd_);
        if (config.stats) {
            stats.spins += busy;
        }
        return busy;
    }

    void Rest(const timespec &delay, bool idle = false)
    {
        auto begin = config.stats ? Clock::now() : Clock::time_point{};
        bool posted = false;
        if (config.spin == 2) {
            const timespec idleDelay{ 0, static_cast<long>(config.idleUs) * 1000 };
            int outcome = -1;
            posted = doorbell.Park(idle && config.idleUs ? idleDelay : delay, config.stats ? &outcome : nullptr);
            if (config.stats && outcome >= 0) {
                ++stats.futexWaits;
                stats.futexTimeouts += outcome == ETIMEDOUT;
                stats.futexAgain += outcome == EAGAIN;
                stats.idleTimeouts += idle && outcome == ETIMEDOUT;
            }
            if (posted) {
                budgetEnd_ = Clock::now() + std::chrono::microseconds(config.spinUs);
            }
        } else {
            nanosleep(&delay, nullptr);
        }
        if (config.stats) {
            ++stats.rests;
            stats.kicks += posted;
            const auto ns = std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now() - begin).count();
            stats.restNs += ns;
            if (idle) {
                ++stats.idleRests;
                stats.idleNs += ns;
            }
        }
    }

private:
    Clock::time_point budgetEnd_{};
};
}  // namespace datasystem::urma_read
#endif
