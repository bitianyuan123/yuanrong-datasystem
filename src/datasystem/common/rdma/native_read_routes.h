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

#ifndef DATASYSTEM_COMMON_RDMA_NATIVE_READ_ROUTES_H
#define DATASYSTEM_COMMON_RDMA_NATIVE_READ_ROUTES_H

#include <algorithm>
#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <mutex>
#include <optional>

namespace datasystem {
namespace urma_read {
constexpr size_t ROUTE_WIDTH = 32;
constexpr size_t MAX_CHAIN = 128;
constexpr size_t MAX_CHAIN_PARTS = MAX_CHAIN / ROUTE_WIDTH;
static_assert(MAX_CHAIN_PARTS * ROUTE_WIDTH == MAX_CHAIN);
constexpr uint64_t ROUTE_OFFSET = ROUTE_WIDTH - 1;

// Every producer, including ordinary non-READ WRs, reserves from the same monotonic ID source.
inline uint64_t ReserveRouteIds(std::atomic<uint64_t> &sequence, size_t count, uint64_t mask = UINT64_MAX,
                                bool aligned = true)
{
    const uint64_t padding = aligned ? ROUTE_OFFSET : 0;
    uint64_t next = sequence.load(std::memory_order_relaxed);
    uint64_t base;
    do {
        base = (next + padding) & ~padding;
        // A provider generation must contain the entire range, including the tail.
        if ((base & mask) > mask - (count - 1)) {
            base = (base | mask) + 1;
        }
    } while (!sequence.compare_exchange_weak(next, base + count, std::memory_order_relaxed));
    return base & mask;
}

template <typename Event, typename Owner, typename Group, typename Trace>
class ReadRoutes {
public:
    static constexpr size_t CAPACITY = 512;
    enum class Registration { REGISTERED, BUSY, INVALID };

    struct Item {
        uint32_t bytes = 0;
        uint32_t chip = UINT32_MAX;
        uint16_t port = UINT16_MAX;
    };

    template <typename Length>
    Registration Insert(uint64_t base, size_t count, const std::shared_ptr<Owner> &owner,
                        const std::shared_ptr<Group> &group, const std::shared_ptr<Trace> &trace, uint64_t createdUs,
                        Length length)
    {
        if ((base & ROUTE_OFFSET) || count < 2 || count > MAX_CHAIN || !group || !owner) {
            return Registration::INVALID;
        }
        if (count <= ROUTE_WIDTH) {
            return InsertPart(base, count, 0, owner, group, trace, createdUs, length);
        }
        for (size_t offset = 0; offset < count; offset += ROUTE_WIDTH) {
            auto status = InsertPart(base + offset, std::min(ROUTE_WIDTH, count - offset), offset, owner, group,
                                     trace, createdUs, length);
            if (status != Registration::REGISTERED) {
                if (offset) {
                    EraseChain(base, offset);
                }
                return status;
            }
        }
        return Registration::REGISTERED;
    }

    bool Contains(uint64_t id)
    {
        auto &slot = Lookup(id);
        std::lock_guard<std::mutex> guard(slot.mutex);
        return slot.Matches(id);
    }

    std::optional<bool> ObservePort(uint64_t id, uint16_t port, uint32_t chip)
    {
        auto &slot = Lookup(id);
        std::lock_guard<std::mutex> guard(slot.mutex);
        if (!slot.Matches(id)) {
            return std::nullopt;
        }
        auto index = id & ROUTE_OFFSET;
        auto bit = uint32_t{ 1 } << index;
        if (slot.seen & bit) {
            return false;
        }
        slot.seen |= bit;
        slot.items[index].port = port;
        slot.items[index].chip = chip;
        if (auto *event = slot.Individual(index)) {
            event->SetLocalPortId(port);
            event->SetLocalPortChipId(chip);
        }
        return true;
    }

    template <typename Timing>
    bool Dispatch(uint64_t id, bool failed, const Timing &timing)
    {
        auto &slot = Lookup(id);
        std::lock_guard<std::mutex> guard(slot.mutex);
        auto index = id & ROUTE_OFFSET;
        if (!slot.Matches(id)) {
            return false;
        }
        auto bit = uint32_t{ 1 } << index;
        if (slot.dispatched & bit) {
            return true;
        }
        slot.dispatched |= bit;
        if (failed || slot.Individual(index)) {
            return false;
        }
        slot.completed |= bit;
        if (slot.trace) {
            slot.trace->Complete(slot.offset + index, timing);
        }
        slot.group->Complete(slot.offset + index, false);
        return true;
    }

    // Verify every returned ID before publishing any bit. A tail alone never completes a prefix.
    template <typename Timing, typename Set>
    bool DispatchRun(const uint64_t *keys, size_t count, const Timing &timing, Set &legacy)
    {
        if (count < 8 || keys[count - 1] - keys[0] != count - 1) {
            return false;
        }
        for (size_t i = 1; i < count; ++i) {
            if (keys[i] != keys[0] + i) {
                return false;
            }
        }
        for (size_t i = 0; i < count;) {
            const auto base = keys[i] & ~ROUTE_OFFSET;
            const auto offset = keys[i] & ROUTE_OFFSET;
            const auto n = std::min<size_t>(ROUTE_WIDTH - offset, count - i);
            const uint32_t mask = Mask(n) << offset;
            auto pending = mask & ~Publish(base, mask, timing);
            while (pending) {
                legacy.insert(base + __builtin_ctz(pending));
                pending &= pending - 1;
            }
            i += n;
        }
        return true;
    }

    template <typename Timing, typename Set>
    void DispatchBatch(const uint64_t *keys, size_t count, const Timing &timing, Set &legacy, bool hasFailures)
    {
        if (hasFailures) {
            legacy.insert(keys, keys + count);
            return;
        }
        // The JFC may interleave unordered CQEs from multiple chains. Keep one mask per route.
        if (count >= 8 && (keys[0] & ~ROUTE_OFFSET) != (keys[count - 1] & ~ROUTE_OFFSET)) {
            std::array<uint64_t, 8> bases{};
            std::array<uint32_t, 8> masks{};
            auto publish = [&](size_t i) {
                auto pending = masks[i] & ~Publish(bases[i], masks[i], timing);
                while (pending) {
                    legacy.insert(bases[i] + __builtin_ctz(pending));
                    pending &= pending - 1;
                }
            };
            for (size_t i = 0; i < count; ++i) {
                auto base = keys[i] & ~ROUTE_OFFSET;
                auto bucket = (base / ROUTE_WIDTH) % masks.size();
                if (masks[bucket] && bases[bucket] != base) {
                    publish(bucket);
                    masks[bucket] = 0;
                }
                bases[bucket] = base;
                masks[bucket] |= uint32_t{ 1 } << (keys[i] & ROUTE_OFFSET);
            }
            for (size_t i = 0; i < masks.size(); ++i) {
                if (masks[i]) {
                    publish(i);
                }
            }
            return;
        }
        for (size_t begin = 0; begin < count;) {
            const uint64_t base = keys[begin] & ~ROUTE_OFFSET;
            uint32_t mask = 0;
            auto end = begin;
            do {
                mask |= uint32_t{ 1 } << (keys[end] & ROUTE_OFFSET);
                ++end;
            } while (end < count && (keys[end] & ~ROUTE_OFFSET) == base);
            const uint32_t unhandled = mask & ~Publish(base, mask, timing);
            if (unhandled) {
                for (auto i = begin; i < end; ++i) {
                    if (unhandled & (uint32_t{ 1 } << (keys[i] & ROUTE_OFFSET))) {
                        legacy.insert(keys[i]);
                    }
                }
            }
            begin = end;
        }
    }

    // The same lock serializes lazy promotion with CQ dispatch. An earlier CQE must leave the waiter ready.
    template <typename Factory>
    bool Materialize(uint64_t id, std::shared_ptr<Event> &out, Factory make)
    {
        auto &slot = Lookup(id);
        std::lock_guard<std::mutex> guard(slot.mutex);
        if (!slot.Matches(id)) {
            return false;
        }
        if (!slot.events) {
            slot.events = std::make_unique<Events>();
        }
        auto index = id & ROUTE_OFFSET;
        auto &event = (*slot.events)[index];
        if (!event) {
            event = make(slot.owner.lock(), slot.items[index], slot.createdUs);
            event->AttachReadGroup(slot.group, slot.offset + index);
            if (slot.trace) {
                event->AttachReadTrace(slot.trace, slot.offset + index);
            }
            if (slot.completed & (uint32_t{ 1 } << index)) {
                event->NotifyAll();
            }
        }
        out = event;
        return true;
    }

    // Called only for a drained chain or a registration rolled back before posting.
    bool EraseChain(uint64_t base, size_t count)
    {
        if ((base & ROUTE_OFFSET) || !count || count > MAX_CHAIN) {
            return false;
        }
        if (count <= ROUTE_WIDTH) {
            return Erase(base, count, 0);
        }
        for (size_t offset = 0; offset < count; offset += ROUTE_WIDTH) {
            if (!Erase(base + offset, std::min(ROUTE_WIDTH, count - offset), offset)) {
                return false;
            }
        }
        return true;
    }

    bool Erase(uint64_t id, size_t count = 1, size_t offset = MAX_CHAIN)
    {
        auto index = id & ROUTE_OFFSET;
        if (!count || count > ROUTE_WIDTH - index) {
            return false;
        }
        auto &slot = Lookup(id);
        std::lock_guard<std::mutex> guard(slot.mutex);
        const auto mask = Mask(count) << index;
        if (!slot.Matches(id) || (slot.live & mask) != mask || (offset != MAX_CHAIN && slot.offset != offset)) {
            return false;
        }
        slot.live &= ~mask;
        if (!slot.live) {
            slot.events.reset();
            slot.trace.reset();
            slot.group.reset();
            slot.owner.reset();
        } else if (slot.events) {
            for (size_t i = index; i < index + count; ++i) {
                (*slot.events)[i].reset();
            }
        }
        size_.fetch_sub(count, std::memory_order_relaxed);
        return true;
    }

    size_t Size() const
    {
        return size_.load(std::memory_order_relaxed);
    }

private:
    using Events = std::array<std::shared_ptr<Event>, ROUTE_WIDTH>;
    struct alignas(64) Slot {
        std::mutex mutex;
        uint64_t base = 0;
        uint64_t createdUs = 0;
        uint32_t offset = 0;
        uint32_t live = 0;
        uint32_t completed = 0;
        uint32_t dispatched = 0;
        uint32_t seen = 0;
        std::shared_ptr<Group> group;
        std::shared_ptr<Trace> trace;
        std::weak_ptr<Owner> owner;
        std::unique_ptr<Events> events;
        std::array<Item, ROUTE_WIDTH> items;

        bool Matches(uint64_t id) const
        {
            return base == (id & ~ROUTE_OFFSET) && (live & (uint32_t{ 1 } << (id & ROUTE_OFFSET)));
        }
        Event *Individual(size_t index)
        {
            return events ? (*events)[index].get() : nullptr;
        }
    };

    template <typename Length>
    Registration InsertPart(uint64_t base, size_t count, size_t offset, const std::shared_ptr<Owner> &owner,
                            const std::shared_ptr<Group> &group, const std::shared_ptr<Trace> &trace, uint64_t createdUs,
                            Length &length)
    {
        auto &slot = Lookup(base);
        std::lock_guard<std::mutex> guard(slot.mutex);
        if (slot.live) {
            return slot.base == base ? Registration::INVALID : Registration::BUSY;
        }
        slot.base = base;
        slot.offset = static_cast<uint32_t>(offset);
        slot.owner = owner;
        slot.group = group;
        slot.trace = trace;
        slot.createdUs = createdUs;
        slot.completed = 0;
        slot.dispatched = 0;
        slot.seen = 0;
        for (size_t i = 0; i < count; ++i) {
            slot.items[i] = Item{ length(offset + i), UINT32_MAX, UINT16_MAX };
        }
        slot.live = Mask(count);
        size_.fetch_add(count, std::memory_order_relaxed);
        return Registration::REGISTERED;
    }

    template <typename Timing>
    uint32_t Publish(uint64_t base, uint32_t mask, const Timing &timing)
    {
        auto &slot = Lookup(base);
        std::lock_guard<std::mutex> guard(slot.mutex);
        if (slot.base != base || !slot.live) {
            return 0;
        }
        mask &= slot.live;
        if (slot.events) {
            for (size_t i = 0; i < ROUTE_WIDTH; ++i) {
                if (slot.Individual(i)) {
                    mask &= ~(uint32_t{ 1 } << i);
                }
            }
        }
        auto fresh = mask & ~slot.dispatched;
        if (fresh) {
            slot.dispatched |= fresh;
            slot.completed |= fresh;
            if (slot.trace) {
                slot.trace->CompleteMask(fresh, timing, slot.offset);
            }
            slot.group->CompleteMask(fresh, slot.offset);
        }
        return mask;
    }

    static uint32_t Mask(size_t count)
    {
        return static_cast<uint32_t>((uint64_t{ 1 } << count) - 1);
    }

    Slot &Lookup(uint64_t id)
    {
        return slots_[(id / ROUTE_WIDTH) % CAPACITY];
    }

    std::array<Slot, CAPACITY> slots_;
    std::atomic<size_t> size_{ 0 };
};
}  // namespace urma_read
}  // namespace datasystem
#endif
