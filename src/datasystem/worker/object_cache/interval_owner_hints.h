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

#ifndef DATASYSTEM_WORKER_OBJECT_CACHE_INTERVAL_OWNER_HINTS_H
#define DATASYSTEM_WORKER_OBJECT_CACHE_INTERVAL_OWNER_HINTS_H

#include <algorithm>
#include <array>
#include <charconv>
#include <chrono>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <string>
#include <string_view>
#include <vector>

namespace datasystem {
namespace object_cache {

inline uint64_t IndexedMemorySize(std::string_view key)
{
    constexpr size_t digestSize = 64;
    constexpr size_t maxKey = 512;
    if (key.size() > maxKey) {
        return 0;
    }
    auto pos = key.rfind('$');
    if (pos != key.npos) {
        key.remove_prefix(pos + 1);
    }
    auto consume = [&key](std::string_view text) {
        if (key.substr(0, text.size()) != text) {
            return false;
        }
        key.remove_prefix(text.size());
        return true;
    };
    auto digest = [&key]() {
        if (key.size() < digestSize || !std::all_of(key.begin(), key.begin() + digestSize, [](char c) {
                return (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f');
            })) {
            return false;
        }
        key.remove_prefix(digestSize);
        return true;
    };
    if (!consume("hs1.") || !digest() || !(consume(".m.data2.") || consume(".m.data3.") || consume(".m.data4."))
        || !digest()
        || !consume(".") || key.empty() || key.front() == '0') {
        return 0;
    }
    uint64_t recorded = 0;
    auto value = std::from_chars(key.data(), key.data() + key.size(), recorded);
    if (value.ec != std::errc{}) {
        return 0;
    }
    key.remove_prefix(value.ptr - key.data());
    return consume(".") && digest() && key.empty() ? recorded : 0;
}

inline bool IsIndexedMemoryObject(std::string_view key, uint64_t size)
{
    return size && IndexedMemorySize(key) == size;
}

inline bool IsIndexedData3(std::string_view key, uint64_t size)
{
    key.remove_prefix(key.rfind('$') + 1);
    return IsIndexedMemoryObject(key, size) && key.find(".m.data3.") != key.npos;
}

inline bool IsIndexedData4(std::string_view key, uint64_t size)
{
    key.remove_prefix(key.rfind('$') + 1);
    return IsIndexedMemoryObject(key, size) && key.find(".m.data4.") != key.npos;
}

inline bool MatchesData3Digest(std::string_view key, uint64_t size, const unsigned char *bytes, size_t length)
{
    constexpr size_t digestBytes = 32;
    constexpr std::string_view hex = "0123456789abcdef";
    if (!bytes || length != digestBytes || !IsIndexedData3(key, size)) {
        return false;
    }
    auto suffix = key.substr(key.size() - 2 * digestBytes);
    for (size_t i = 0; i < digestBytes; ++i) {
        if (suffix[2 * i] != hex[bytes[i] >> 4] || suffix[2 * i + 1] != hex[bytes[i] & 0xf]) {
            return false;
        }
    }
    return true;
}

template <typename Info>
class IntervalOwnerHints {
public:
    using Clock = std::chrono::steady_clock;
    using Time = Clock::time_point;
    using Value = std::shared_ptr<const Info>;

    IntervalOwnerHints(size_t entries, uint32_t ttlMs, size_t ways = MAX_WAYS)
        : slots_(std::min(entries, MAX_ENTRIES)), ttl_(std::min(ttlMs, MAX_TTL_MS)),
          ways_(std::clamp(ways, size_t{ 1 }, MAX_WAYS)), sets_((slots_.size() + ways_ - 1) / ways_)
    {
    }

    size_t Ways() const
    {
        return std::min(ways_, slots_.size());
    }

    Value Find(const std::string &key, uint64_t offset, uint64_t size, Time now = Clock::now())
    {
        if (slots_.empty() || size == 0) {
            return {};
        }
        const auto set = Locate(key);
        std::lock_guard<std::mutex> lock(locks_[set.index % STRIPES].mutex);
        for (auto i = set.begin; i < set.end; ++i) {
            auto &slot = slots_[i];
            if (!slot.Matches(set.hash, key)) {
                continue;
            }
            if (now >= slot.expires) {
                slot.info.reset();
                return {};
            }
            auto bytes = slot.info->meta().data_size();
            return size < bytes && offset <= bytes - size ? slot.info : Value{};
        }
        return {};
    }

    void Remember(const Info &info, Time now = Clock::now())
    {
        Remember(info, {}, now);
    }

    void Remember(const Value &info, Time now = Clock::now())
    {
        if (info) {
            Remember(*info, info, now);
        }
    }

    void Invalidate(const std::string &key, const Value &expected = {})
    {
        if (slots_.empty()) {
            return;
        }
        const auto set = Locate(key);
        std::lock_guard<std::mutex> lock(locks_[set.index % STRIPES].mutex);
        for (auto i = set.begin; i < set.end; ++i) {
            auto &slot = slots_[i];
            if (slot.Matches(set.hash, key) && (!expected || slot.info == expected)) {
                slot.info.reset();
                return;
            }
        }
    }

private:
    void Remember(const Info &info, const Value &shared, Time now)
    {
        const auto &meta = info.meta();
        if (slots_.empty() || !meta.version() || meta.ttl_second() || meta.is_recovered()
            || info.payload_indexs_size() || info.address().empty() || info.address() != meta.primary_address()
            || info.ByteSizeLong() > MAX_RECORD || !IsIndexedMemoryObject(meta.object_key(), meta.data_size())) {
            return;
        }
        auto copy = shared ? shared : std::make_shared<const Info>(info);
        const auto set = Locate(meta.object_key());
        std::lock_guard<std::mutex> lock(locks_[set.index % STRIPES].mutex);
        auto *victim = &slots_[set.begin];
        for (auto i = set.begin; i < set.end; ++i) {
            auto &slot = slots_[i];
            if (slot.Matches(set.hash, meta.object_key())) {
                victim = &slot;
                break;
            }
            if (!slot.info || (victim->info && slot.expires < victim->expires)) {
                victim = &slot;
            }
        }
        *victim = { std::move(copy), now + ttl_, set.hash };
    }

    static constexpr size_t MAX_WAYS = 4;
    static constexpr size_t MAX_ENTRIES = 1 << 20;
    static constexpr size_t MAX_RECORD = 1024;
    static constexpr uint32_t MAX_TTL_MS = 60000;
    static constexpr size_t STRIPES = 64;
    struct alignas(64) Stripe {
        std::mutex mutex;
    };
    struct Slot {
        Value info;
        Time expires;
        size_t hash = 0;

        bool Matches(size_t value, const std::string &key) const
        {
            return info && hash == value && info->meta().object_key() == key;
        }
    };
    struct Set {
        size_t hash;
        size_t index;
        size_t begin;
        size_t end;
    };

    Set Locate(const std::string &key) const
    {
        const auto hash = std::hash<std::string>{}(key);
        const auto index = hash % sets_;
        const auto begin = index * ways_;
        return { hash, index, begin, std::min(begin + ways_, slots_.size()) };
    }

    std::array<Stripe, STRIPES> locks_;
    std::vector<Slot> slots_;
    std::chrono::milliseconds ttl_;
    const size_t ways_;
    const size_t sets_;
};

}  // namespace object_cache
}  // namespace datasystem
#endif
