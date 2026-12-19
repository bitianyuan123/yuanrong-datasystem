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
    if (!consume("hs1.") || !digest() || !(consume(".m.data2.") || consume(".m.data3.")) || !digest()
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

template <typename Info>
class IntervalOwnerHints {
public:
    using Clock = std::chrono::steady_clock;
    using Time = Clock::time_point;
    using Value = std::shared_ptr<const Info>;

    IntervalOwnerHints(size_t entries, uint32_t ttlMs)
        : slots_(std::min(entries, MAX_ENTRIES)), ttl_(std::min(ttlMs, MAX_TTL_MS))
    {
    }

    Value Find(const std::string &key, uint64_t offset, uint64_t size, Time now = Clock::now())
    {
        if (slots_.empty() || size == 0) {
            return {};
        }
        auto i = Index(key);
        std::lock_guard<std::mutex> lock(locks_[i % STRIPES].mutex);
        auto &slot = slots_[i];
        if (!slot.info || slot.info->meta().object_key() != key) {
            return {};
        }
        if (now >= slot.expires) {
            slot.info.reset();
            return {};
        }
        auto bytes = slot.info->meta().data_size();
        return size < bytes && offset <= bytes - size ? slot.info : Value{};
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
        auto i = Index(key);
        std::lock_guard<std::mutex> lock(locks_[i % STRIPES].mutex);
        auto &slot = slots_[i];
        if (slot.info && (!expected || slot.info == expected) && slot.info->meta().object_key() == key) {
            slot.info.reset();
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
        auto i = Index(meta.object_key());
        std::lock_guard<std::mutex> lock(locks_[i % STRIPES].mutex);
        slots_[i] = { std::move(copy), now + ttl_ };
    }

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
    };

    size_t Index(const std::string &key) const
    {
        return std::hash<std::string>{}(key) % slots_.size();
    }

    std::array<Stripe, STRIPES> locks_;
    std::vector<Slot> slots_;
    std::chrono::milliseconds ttl_;
};

}  // namespace object_cache
}  // namespace datasystem
#endif
