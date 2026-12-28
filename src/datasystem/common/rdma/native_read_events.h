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

#ifndef DATASYSTEM_COMMON_RDMA_NATIVE_READ_EVENTS_H
#define DATASYSTEM_COMMON_RDMA_NATIVE_READ_EVENTS_H

#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <mutex>
#include <optional>
#include <utility>
#include <vector>

namespace datasystem {
namespace urma_read {
// Only native READs with a null EventWaiter may use aliasing pointers. They never call shared_from_this().
template <typename Event>
using EventBlock = std::vector<std::optional<Event>>;

template <typename Event>
class DirectEvents {
public:
    static constexpr size_t CAPACITY = 4096;
    static constexpr size_t STRIPE = 64;

    struct Range {
        uint64_t base;
        uint64_t operator[](size_t i) const { return base + i; }
    };

    bool TryInsert(const uint64_t *keys, size_t count, const std::shared_ptr<EventBlock<Event>> &block)
    {
        return IsRange(keys, count) && TryInsertKeys(keys, count, block);
    }

    bool TryInsertRange(uint64_t first, size_t count, const std::shared_ptr<EventBlock<Event>> &block)
    {
        return count && count <= STRIPE && TryInsertKeys(Range{ first }, count, block);
    }

private:
    template <typename Keys>
    bool TryInsertKeys(Keys keys, size_t count, const std::shared_ptr<EventBlock<Event>> &block)
    {
        if (!block || block->size() != count) {
            return false;
        }
        return WithLocks(keys, count, [&] {
            for (size_t i = 0; i < count; ++i) {
                auto &item = (*block)[i];
                if (slots_[Slot(keys[i])] || !item || item->GetRequestId() != keys[i]) {
                    return false;
                }
            }
            for (size_t i = 0; i < count; ++i) {
                slots_[Slot(keys[i])] = std::shared_ptr<Event>(block, &*(*block)[i]);
            }
            count_.fetch_add(count, std::memory_order_relaxed);
            return true;
        });
    }

public:
    bool Find(uint64_t key, std::shared_ptr<Event> &out)
    {
        const auto index = Slot(key);
        std::lock_guard<std::mutex> lock(locks_[index / STRIPE].mutex);
        const auto &item = slots_[index];
        if (!item || item->GetRequestId() != key) {
            return false;
        }
        out = item;
        return true;
    }

    bool Erase(const uint64_t *keys, size_t count)
    {
        return IsRange(keys, count) && EraseKeys(keys, count);
    }

    bool EraseRange(uint64_t first, size_t count)
    {
        return count && count <= STRIPE && EraseKeys(Range{ first }, count);
    }

    size_t Size() const
    {
        return count_.load(std::memory_order_relaxed);
    }

private:
    template <typename Keys>
    bool EraseKeys(Keys keys, size_t count)
    {
        // Hold the block through unlock. The poller may also still own an alias.
        std::shared_ptr<Event> hold;
        return WithLocks(keys, count, [&] {
            for (size_t i = 0; i < count; ++i) {
                const auto &item = slots_[Slot(keys[i])];
                if (!item || item->GetRequestId() != keys[i]) {
                    return false;
                }
            }
            hold = std::move(slots_[Slot(keys[0])]);
            for (size_t i = 1; i < count; ++i) {
                slots_[Slot(keys[i])].reset();
            }
            count_.fetch_sub(count, std::memory_order_relaxed);
            return true;
        });
    }

    static size_t Slot(uint64_t key)
    {
        return key % CAPACITY;
    }

    static bool IsRange(const uint64_t *keys, size_t count)
    {
        if (!keys || !count || count > STRIPE) {
            return false;
        }
        for (size_t i = 1; i < count; ++i) {
            if (Slot(keys[i]) != Slot(keys[0] + i)) {
                return false;
            }
        }
        return true;
    }

    template <typename Keys, typename Fn>
    bool WithLocks(Keys keys, size_t count, Fn fn)
    {
        auto &first = locks_[Slot(keys[0]) / STRIPE].mutex;
        auto &last = locks_[Slot(keys[count - 1]) / STRIPE].mutex;
        if (&first == &last) {
            std::lock_guard<std::mutex> guard(first);
            return fn();
        }
        std::scoped_lock guard(first, last);
        return fn();
    }

    struct alignas(64) StripeLock {
        std::mutex mutex;
    };
    std::array<StripeLock, CAPACITY / STRIPE> locks_;
    std::array<std::shared_ptr<Event>, CAPACITY> slots_;
    std::atomic<size_t> count_{ 0 };
};
}  // namespace urma_read
}  // namespace datasystem
#endif
