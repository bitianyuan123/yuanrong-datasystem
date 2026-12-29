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

#ifndef DATASYSTEM_TRANSPORT_NUMA_H
#define DATASYSTEM_TRANSPORT_NUMA_H

#include <algorithm>
#include <array>
#include <cerrno>
#include <charconv>
#include <chrono>
#include <climits>
#include <cstdint>
#include <sstream>
#include <string_view>
#include <sys/mman.h>
#include <sys/syscall.h>
#include <unistd.h>
#ifdef __linux__
#include <linux/mempolicy.h>
#endif

namespace datasystem::memory {
struct TransportNumaSample {
    size_t samples = 0;
    size_t onTarget = 0;
    size_t unknown = 0;
    int minNode = -1;
    int maxNode = -1;
    int queryError = 0;

    void Observe(int node, int target)
    {
        ++samples;
        if (node < 0) {
            ++unknown;
            if (!queryError) {
                queryError = -node;
            }
            return;
        }
        minNode = minNode < 0 ? node : std::min(node, minNode);
        maxNode = std::max(node, maxNode);
        onTarget += node == target;
    }

    int Result(int target) const
    {
        if (queryError || !samples || unknown) {
            return queryError ? queryError : ENODATA;
        }
        return target >= 0 && onTarget != samples ? EXDEV : 0;
    }
};

struct TransportNuma {
    static constexpr size_t MAX_SAMPLES = 256;
    static constexpr size_t NODE_BITS = 256;
    int target = -1;

    bool Enabled() const
    {
        return target >= 0;
    }

    bool Parse(const char *setting)
    {
        target = -1;
        if (!setting) {
            return true;
        }
        const std::string_view text(setting);
        unsigned int node = 0;
        auto parsed = std::from_chars(text.data(), text.data() + text.size(), node);
        if (parsed.ec != std::errc() || parsed.ptr != text.data() + text.size() || node >= UINT8_MAX) {
            return false;
        }
        target = static_cast<int>(node);
        return true;
    }

    int BindAndPopulate(void *base, size_t size, size_t pageBytes)
    {
        if (!Enabled()) {
            return 0;
        }
#if defined(SYS_mbind) && defined(MADV_POPULATE_WRITE) && defined(SYS_move_pages)
        if (target >= UINT8_MAX || !Aligned(base, size, pageBytes)) {
            return EINVAL;
        }
        constexpr size_t bits = CHAR_BIT * sizeof(unsigned long);
        std::array<unsigned long, NODE_BITS / bits> mask{};
        mask[target / bits] = 1UL << (target % bits);
        const auto start = Clock::now();
        // Linux get_nodes() decrements maxnode before consuming the bitmap.
        if (syscall(SYS_mbind, base, size, MPOL_BIND | MPOL_F_STATIC_NODES, mask.data(), NODE_BITS + 1, 0) != 0) {
            return errno;
        }
        const auto bound = Clock::now();
        if (madvise(base, size, MADV_POPULATE_WRITE) != 0) {
            return errno;
        }
        const auto populated = Clock::now();
        const auto rc = Sample(base, size, pageBytes).Result(target);
        verified_ = Clock::now();
        bindNs_ = Nanoseconds(bound - start);
        populateNs_ = Nanoseconds(populated - bound);
        verifyNs_ = Nanoseconds(verified_ - populated);
        return rc;
#else
        (void)base;
        (void)size;
        (void)pageBytes;
        return ENOTSUP;
#endif
    }

    TransportNumaSample Sample(void *base, size_t size, size_t pageBytes) const
    {
        TransportNumaSample sample;
        if (!Aligned(base, size, pageBytes)) {
            sample.queryError = EINVAL;
            return sample;
        }
#ifdef SYS_move_pages
        const size_t stride = pageBytes ? pageBytes : static_cast<size_t>(getpagesize());
        const size_t pages = size / stride;
        const size_t count = std::min(pages, MAX_SAMPLES);
        std::array<void *, MAX_SAMPLES> addresses;
        std::array<int, MAX_SAMPLES> nodes;
        for (size_t i = 0; i < count; ++i) {
            const size_t index = count == 1 ? 0 : i * (pages - 1) / (count - 1);
            addresses[i] = static_cast<uint8_t *>(base) + index * stride;
        }
        if (syscall(SYS_move_pages, 0, count, addresses.data(), nullptr, nodes.data(), 0) != 0) {
            sample.queryError = errno;
            sample.samples = sample.unknown = count;
            return sample;
        }
        for (size_t i = 0; i < count; ++i) {
            sample.Observe(nodes[i], target);
        }
#else
        sample.queryError = ENOTSUP;
#endif
        return sample;
    }

    std::string Describe(const char *role, void *base, size_t size, size_t pageBytes, bool registered) const
    {
        const auto sample = Sample(base, size, pageBytes);
        const int rc = sample.Result(target);
        const uintptr_t addr = reinterpret_cast<uintptr_t>(base);
        std::ostringstream out;
        out << "[URMA_NUMA_AUDIT] role=" << role << " bytes=" << size << " registered_bytes=" << (registered ? size : 0)
            << " page_bytes=" << pageBytes << " aligned_1g=" << (addr % (1ULL << 30) == 0)
            << " aligned_512m=" << (addr % (1ULL << 29) == 0) << " target=" << target << " samples=" << sample.samples
            << " on_target=" << sample.onTarget << " unknown=" << sample.unknown << " min_node=" << sample.minNode
            << " max_node=" << sample.maxNode
            << " status=" << (!rc ? "ok" : (sample.queryError ? "unavailable" : "mismatch"))
            << " query_errno=" << sample.queryError;
        return out.str();
    }

    std::string RegistrationTiming(const char *role, size_t size) const
    {
        const auto elapsed = Nanoseconds(Clock::now() - verified_);
        std::ostringstream out;
        out << "[URMA_POOL_INIT] role=" << role << " bytes=" << size << " bind_ns=" << bindNs_
            << " prefault_ns=" << populateNs_ << " verify_ns=" << verifyNs_ << " register_ns=" << elapsed;
        return out.str();
    }

private:
    using Clock = std::chrono::steady_clock;
    Clock::time_point verified_;
    int64_t bindNs_ = 0;
    int64_t populateNs_ = 0;
    int64_t verifyNs_ = 0;

    static int64_t Nanoseconds(Clock::duration interval)
    {
        return std::chrono::duration_cast<std::chrono::nanoseconds>(interval).count();
    }

    static bool Aligned(void *base, size_t size, size_t pageBytes)
    {
        const size_t systemPage = getpagesize();
        const size_t unit = pageBytes ? pageBytes : systemPage;
        return base && base != MAP_FAILED && size && unit % systemPage == 0 && size % unit == 0
               && reinterpret_cast<uintptr_t>(base) % unit == 0;
    }
};
}  // namespace datasystem::memory
#endif
